//! Single-user Linux and macOS configuration. Torrent defaults use the engine's settings schema.
use crate::settings::Settings;
use serde::Deserialize;
use spill::engine::profile::Profile;
use std::{
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
};

pub(crate) const MAX_DOWNLOADS: usize = 64;
pub(crate) const MAX_ONLINE_SEEDS: usize = 100_000;
// Enough command slots for the largest remote read window, without a download queue.
pub(crate) const SEED_QUEUE_BYTES: usize = 32 * spill::engine::profile::BLOCK_LEN as usize;

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub state_dir: PathBuf,
    pub download_dir: PathBuf,
    pub control_socket: PathBuf,
    pub listen: SocketAddr,
    pub web_listen: Option<SocketAddr>,
    pub allow_local_network: bool,
    pub utp: bool,
    pub peer_encryption: spill::engine::session::PeerEncryption,
    pub port_mapping: bool,
    #[serde(deserialize_with = "mapping_gateway")]
    pub port_mapping_gateway: Option<spill::engine::session::port_map::Gateway>,
    pub peers: usize,
    pub session_peers: Option<usize>,
    pub session_download_limit: u64,
    pub session_upload_limit: u64,
    pub write_queue_bytes: usize,
    pub active_downloads: usize,
    pub active_seeds: usize,
    pub dht_bootstrap: Vec<String>,
    pub defaults: Settings,
    pub logging: crate::logging::Config,
    pub remote_storage: Option<crate::remote_storage::Config>,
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
#[cfg(target_os = "macos")]
pub fn socket() -> PathBuf {
    state_dir().join("spill.sock")
}
#[cfg(not(target_os = "macos"))]
pub fn socket() -> PathBuf {
    std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".local/state/spill"))
        .join("spill.sock")
}
impl Default for Config {
    fn default() -> Self {
        Self {
            state_dir: state_dir(),
            download_dir: home().join("Downloads"),
            control_socket: socket(),
            listen: "0.0.0.0:6881".parse().unwrap(),
            web_listen: None,
            allow_local_network: false,
            utp: true,
            peer_encryption: spill::engine::session::PeerEncryption::default(),
            port_mapping: true,
            port_mapping_gateway: None,
            peers: Profile::DEFAULT.peers,
            session_peers: None,
            session_download_limit: 0,
            session_upload_limit: 0,
            write_queue_bytes: Profile::DEFAULT.write_queue_bytes,
            active_downloads: 4,
            active_seeds: 16,
            dht_bootstrap: spill::engine::session::dht::default_routers(),
            defaults: Default::default(),
            logging: Default::default(),
            remote_storage: None,
        }
    }
}
impl Config {
    pub fn load(path: Option<&Path>) -> io::Result<Self> {
        let config: Self = match path {
            Some(path) => {
                let bytes = std::fs::read(path)?;
                if bytes.len() > 64 * 1024 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "config exceeds 64 KiB",
                    ));
                }
                toml::from_str(
                    std::str::from_utf8(&bytes)
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?,
                )
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?
            }
            None => Self::default(),
        };
        config.defaults.validate()?;
        config.logging.validate()?;
        if let Some(remote) = &config.remote_storage {
            remote.validate()?;
        }
        spill::engine::session::dht::validate_routers(&config.dht_bootstrap)?;
        config.profile().validate()?;
        if config
            .session_peers
            .is_some_and(|n| !(1..=262_144).contains(&n))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "session_peers must be between 1 and 262144",
            ));
        }
        if config.active_downloads > MAX_DOWNLOADS
            || config.active_seeds > MAX_ONLINE_SEEDS
            || config.active_downloads + config.active_seeds == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "active_downloads (0..=64) and active_seeds (0..=100000) require a nonzero active cap",
            ));
        }
        if config.web_listen.is_some_and(|a| !a.ip().is_loopback()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "web_listen must be a loopback address",
            ));
        }
        for (name, path) in [
            ("state_dir", &config.state_dir),
            ("download_dir", &config.download_dir),
            ("control_socket", &config.control_socket),
        ] {
            if !path.is_absolute() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "{name} must be an absolute path (tilde is not expanded; set HOME or specify {name})"
                    ),
                ));
            }
        }
        Ok(config)
    }
    pub fn profile(&self) -> Profile {
        Profile {
            peers: self.peers,
            write_queue_bytes: self.write_queue_bytes,
        }
    }
}
