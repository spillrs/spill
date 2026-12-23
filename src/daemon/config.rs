//! Single-user Linux and macOS configuration. Torrent defaults use the engine's settings schema.
use crate::settings::Settings;
use serde::Deserialize;
use spill::engine::profile::Profile;
use std::{
    io,
    net::{Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Listen {
    pub address: SocketAddr,
    pub explicit: bool,
}
impl Listen {
    pub const fn explicit(address: SocketAddr) -> Self {
        Self {
            address,
            explicit: true,
        }
    }
}
impl Default for Listen {
    fn default() -> Self {
        Self {
            address: SocketAddr::from((Ipv6Addr::UNSPECIFIED, 6881)),
            explicit: false,
        }
    }
}
impl<'de> Deserialize<'de> for Listen {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        SocketAddr::deserialize(deserializer).map(Self::explicit)
    }
}

pub(crate) const MAX_DOWNLOADS: usize = 64;
pub(crate) const MAX_ONLINE_SEEDS: usize = 100_000;
// Enough command slots for the largest remote read window, without a download queue.
pub(crate) const SEED_QUEUE_BYTES: usize = 32 * spill::engine::profile::BLOCK_LEN as usize;

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub state_dir: PathBuf,
    pub download_dir: PathBuf,
    #[serde(deserialize_with = "optional_path")]
    pub watch_dir: Option<PathBuf>,
    pub control_socket: PathBuf,
    pub listen: Listen,
    #[serde(deserialize_with = "web_listen")]
    pub web_listen: Option<SocketAddr>,
    pub allow_local_network: bool,
    pub utp: bool,
    pub peer_encryption: spill::engine::session::PeerEncryption,
    pub port_mapping: bool,
    #[serde(deserialize_with = "mapping_gateway")]
    pub port_mapping_gateway: Option<spill::engine::session::port_map::Gateway>,
    pub peers: usize,
    pub upload_slots: usize,
    pub session_peers: Option<usize>,
    pub session_download_limit: u64,
    pub session_upload_limit: u64,
    pub write_queue_bytes: usize,
    pub metadata_memory_bytes: usize,
    pub active_downloads: usize,
    pub active_seeds: usize,
    pub dht_bootstrap: Vec<String>,
    pub defaults: Settings,
    pub logging: crate::logging::Config,
    pub remote_storage: Option<crate::remote_storage::Config>,
}
fn web_listen<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<SocketAddr>, D::Error> {
    let value = String::deserialize(deserializer)?;
    if value.is_empty() {
        return Ok(None);
    }
    value.parse().map(Some).map_err(serde::de::Error::custom)
}
fn optional_path<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<PathBuf>, D::Error> {
    let value = Option::<String>::deserialize(deserializer)?;
    Ok(value.filter(|s| !s.is_empty()).map(PathBuf::from))
}
fn mapping_gateway<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<spill::engine::session::port_map::Gateway>, D::Error> {
    let value = String::deserialize(deserializer)?;
    spill::engine::session::port_map::Gateway::parse(&value)
        .map(Some)
        .map_err(serde::de::Error::custom)
}
pub fn home() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}
#[cfg(target_os = "macos")]
fn state_dir() -> PathBuf {
    home().join("Library/Application Support/spill")
}
#[cfg(not(target_os = "macos"))]
fn state_dir() -> PathBuf {
    home().join(".local/state/spill")
}
#[cfg(not(target_os = "macos"))]
pub const SYSTEM_SOCKET: &str = "/run/spill/control.sock";

#[cfg(target_os = "macos")]
pub fn socket() -> PathBuf {
    state_dir().join("spill.sock")
}
#[cfg(not(target_os = "macos"))]
pub fn socket() -> PathBuf {
    std::env::var_os("XDG_RUNTIME_DIR")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".local/state/spill"))
        .join("spill.sock")
}
#[cfg(target_os = "macos")]
pub fn client_socket() -> PathBuf {
    socket()
}
#[cfg(not(target_os = "macos"))]
pub fn client_socket() -> PathBuf {
    let user = socket();
    match std::fs::symlink_metadata(&user) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        _ => return user,
    }
    let system = PathBuf::from(SYSTEM_SOCKET);
    match std::fs::symlink_metadata(&system) {
        Ok(_) => system,
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => system,
        Err(_) => user,
    }
}
#[cfg(target_os = "macos")]
pub fn default_config_path() -> PathBuf {
    state_dir().join("spill.toml")
}
#[cfg(not(target_os = "macos"))]
pub fn default_config_path() -> PathBuf {
    std::env::var_os("XDG_CONFIG_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".config"))
        .join("spill/spill.toml")
}
pub fn expand_tilde(path: &Path) -> io::Result<PathBuf> {
    let Ok(rest) = path.strip_prefix("~") else {
        return Ok(path.to_path_buf());
    };
    let home = std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot expand '~': HOME must be set to an absolute path",
            )
        })?;
    Ok(if rest.as_os_str().is_empty() {
        home
    } else {
        home.join(rest)
    })
}
impl Default for Config {
    fn default() -> Self {
        Self {
            state_dir: state_dir(),
            download_dir: home().join("Downloads"),
            watch_dir: None,
            control_socket: socket(),
            listen: Listen::default(),
            web_listen: Some("127.0.0.1:8080".parse().unwrap()),
            allow_local_network: false,
            utp: true,
            peer_encryption: spill::engine::session::PeerEncryption::default(),
            port_mapping: true,
            port_mapping_gateway: None,
            peers: Profile::DEFAULT.peers,
            upload_slots: Profile::DEFAULT.upload_slots.expect("default upload slots"),
            session_peers: None,
            session_download_limit: 0,
            session_upload_limit: 0,
            write_queue_bytes: Profile::DEFAULT.write_queue_bytes,
            metadata_memory_bytes: spill::engine::profile::MAX_META,
            active_downloads: 8,
            active_seeds: 256,
            dht_bootstrap: spill::engine::session::dht::default_routers(),
            defaults: Default::default(),
            logging: Default::default(),
            remote_storage: None,
        }
    }
}
impl Config {
    pub fn read(path: Option<&Path>) -> io::Result<Self> {
        match path {
            Some(path) => {
                let bytes = std::fs::read(path)?;
                if bytes.len() > 64 * 1024 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "config exceeds 64 KiB",
                    ));
                }
                let mut config: Self = toml::from_str(
                    std::str::from_utf8(&bytes)
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?,
                )
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
                config.state_dir = expand_tilde(&config.state_dir)?;
                config.download_dir = expand_tilde(&config.download_dir)?;
                if let Some(dir) = &config.watch_dir {
                    config.watch_dir = Some(expand_tilde(dir)?);
                }
                config.control_socket = expand_tilde(&config.control_socket)?;
                Ok(config)
            }
            None => Ok(Self::default()),
        }
    }
    pub fn validate(&self) -> io::Result<()> {
        self.defaults.validate()?;
        self.logging.validate()?;
        if let Some(remote) = &self.remote_storage {
            remote.validate()?;
        }
        spill::engine::session::dht::validate_routers(&self.dht_bootstrap)?;
        self.profile().validate()?;
        if self.metadata_memory_bytes < spill::engine::profile::MIN_METADATA_MEMORY_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "metadata_memory_bytes must be at least 65536",
            ));
        }
        if self
            .session_peers
            .is_some_and(|n| !(1..=262_144).contains(&n))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "session_peers must be between 1 and 262144",
            ));
        }
        if self.active_downloads > MAX_DOWNLOADS
            || self.active_seeds > MAX_ONLINE_SEEDS
            || self.active_downloads + self.active_seeds == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "active_downloads (0..=64) and active_seeds (0..=100000) require a nonzero active cap",
            ));
        }
        for (name, path) in [
            ("state_dir", &self.state_dir),
            ("download_dir", &self.download_dir),
            ("control_socket", &self.control_socket),
        ] {
            if !path.is_absolute() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{name} must be an absolute path (or start with ~/ when HOME is set)"),
                ));
            }
        }
        if let Some(path) = &self.watch_dir
            && !path.is_absolute()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "watch_dir must be an absolute path (or start with ~/ when HOME is set)",
            ));
        }
        Ok(())
    }
    pub fn profile(&self) -> Profile {
        Profile {
            peers: self.peers,
            write_queue_bytes: self.write_queue_bytes,
            upload_slots: (self.upload_slots != 0).then_some(self.upload_slots),
        }
    }
}
