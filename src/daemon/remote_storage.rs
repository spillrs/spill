use serde::Deserialize;
use spill::engine::storage::{
    object::{Credentials, GuardMode, ObjectStorage},
    remote::{RemoteDestination, RemotePersistence},
};
use std::{env, fs, io, path::PathBuf, sync::Arc};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
    guard: GuardMode,
    #[serde(default)]
    path_style: bool,
    ca_bundle: Option<PathBuf>,
    assembly_bytes: Option<u32>,
    read_window: Option<usize>,
    read_cache_bytes: Option<usize>,
}

impl Config {
    pub fn validate(&self) -> io::Result<()> {
        let endpoint: url::Url = self
            .endpoint
            .parse()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid S3 endpoint"))?;
        if endpoint.scheme() != "https"
            || !endpoint.has_host()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.path() != "/"
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "remote_storage.endpoint must be an HTTPS origin",
            ));
        }
        if self.region.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "remote_storage.region must not be empty",
            ));
        }
        spill::protocol::s3::build_request_target(
            &endpoint,
            &self.bucket,
            "probe",
            self.path_style,
            None,
        )?;
        if self.ca_bundle.as_ref().is_some_and(|p| !p.is_absolute()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "remote_storage.ca_bundle must be an absolute path",
            ));
        }
        if self
            .assembly_bytes
            .is_some_and(|bytes| bytes < 2 || bytes as usize > tokio::sync::Semaphore::MAX_PERMITS)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid remote_storage.assembly_bytes",
            ));
        }
        if self
            .read_window
            .is_some_and(|window| !(1..=32).contains(&window))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "remote_storage.read_window must be between 1 and 32",
            ));
        }
        if self
            .read_cache_bytes
            .is_some_and(|bytes| !(512 * 1024..=1024 * 1024 * 1024).contains(&bytes))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "remote_storage.read_cache_bytes must be between 512 KiB and 1 GiB",
            ));
        }
        Ok(())
    }

    pub fn open(&self) -> io::Result<ObjectStorage> {
        self.validate()?;
        let endpoint = self
            .endpoint
            .parse()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid S3 endpoint"))?;
        open_client(
            endpoint,
            self.region.clone(),
            self.bucket.clone(),
            self.path_style,
            self.ca_bundle.as_deref(),
            self.guard,
            self.assembly_bytes,
            self.read_window,
            self.read_cache_bytes,
        )
    }
}

#[allow(clippy::too_many_arguments)]
pub fn open_client(
    endpoint: url::Url,
    region: String,
    bucket: String,
    path_style: bool,
    ca_bundle: Option<&std::path::Path>,
    guard: GuardMode,
    assembly_bytes: Option<u32>,
    read_window: Option<usize>,
    read_cache_bytes: Option<usize>,
) -> io::Result<ObjectStorage> {
    let required = |key| {
        env::var(key)
            .ok()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("set {key} for remote storage"),
                )
            })
    };
    let credentials = Credentials::new(
        required("AWS_ACCESS_KEY_ID")?,
        required("AWS_SECRET_ACCESS_KEY")?,
        env::var("AWS_SESSION_TOKEN").ok(),
    );
    let client = ObjectStorage::new(
        endpoint,
        region,
        bucket,
        path_style,
        credentials,
        ca_bundle.map(fs::read).transpose()?,
        guard,
    )?;
    let assembly_bytes = assembly_bytes.unwrap_or_else(default_assembly_bytes);
    let read_cache_bytes = read_cache_bytes.unwrap_or_else(default_read_cache_bytes);
    let client = client
        .with_assembly_bytes(assembly_bytes)?
        .with_read_cache_bytes(read_cache_bytes)?;
    tracing::info!(assembly_bytes, read_cache_bytes, "remote_storage_budgets");
    match read_window {
        Some(window) => client.with_read_window(window),
        None => Ok(client),
    }
}

fn default_assembly_bytes() -> u32 {
    const MIB: u32 = 1024 * 1024;
    memory_ceiling().map_or(96 * MIB, |bytes| {
        (bytes / 20).clamp(2, u64::from(512 * MIB)) as u32
    })
}

fn default_read_cache_bytes() -> usize {
    const MIB: u64 = 1024 * 1024;
    memory_ceiling().map_or(64 * MIB as usize, |bytes| {
        (bytes / 20).clamp(64 * MIB, 256 * MIB) as usize
    })
}

#[cfg(target_os = "linux")]
fn memory_ceiling() -> Option<u64> {
    use std::path::Path;

    let host = fs::read_to_string("/proc/meminfo").ok().and_then(|info| {
        let kib = info
            .lines()
            .find_map(|line| line.strip_prefix("MemTotal:"))?
            .split_whitespace()
            .next()?
            .parse::<u64>()
            .ok()?;
        Some(kib * 1024)
    });
    let cgroup = fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|groups| {
            let group = groups.lines().find_map(|line| line.strip_prefix("0::/"))?;
            let group = Path::new(group);
            if !group
                .components()
                .all(|part| matches!(part, std::path::Component::Normal(_)))
            {
                return None;
            }
            let root = Path::new("/sys/fs/cgroup");
            group
                .ancestors()
                .filter_map(|parent| {
                    fs::read_to_string(root.join(parent).join("memory.max"))
                        .ok()?
                        .trim()
                        .parse::<u64>()
                        .ok()
                })
                .min()
        });
    host.into_iter().chain(cgroup).min()
}

#[cfg(target_os = "macos")]
fn memory_ceiling() -> Option<u64> {
    let output = std::process::Command::new("/usr/sbin/sysctl")
        .args(["-n", "hw.memsize"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    std::str::from_utf8(&output.stdout)
        .ok()?
        .trim()
        .parse()
        .ok()
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn memory_ceiling() -> Option<u64> {
    None
}

pub fn destination(
    storage: &ObjectStorage,
    prefix: &str,
    db: &crate::catalog::Catalog,
    row: &crate::catalog::Row,
) -> RemoteDestination {
    let (commit, load, guard) = (db.clone(), db.clone(), db.clone());
    let (id, load_id, guard_id) = (row.id.clone(), row.id.clone(), row.id.clone());
    RemoteDestination {
        storage: storage.clone(),
        prefix: prefix.to_owned(),
        completed_announces: row.checkpoint.completed_announces.clone(),
        persistence: RemotePersistence {
            commit: Some(Arc::new(move |header, records, retain_roots| {
                commit
                    .remote_commit(&id, header, records, retain_roots)
                    .map_err(io::Error::other)
            })),
            load: Some(Arc::new(move || {
                load.remote_load(&load_id).map_err(io::Error::other)
            })),
            piece: Some(Arc::new(move |piece| {
                guard
                    .remote_piece(&guard_id, piece)
                    .map_err(io::Error::other)
            })),
        },
    }
}
