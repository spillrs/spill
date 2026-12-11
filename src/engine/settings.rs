//! Transfer behaviour; durable scheduling and seed goals belong to applications.
use crate::engine::{bandwidth, selection::FilePriority};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TorrentSettings {
    /// Bytes/second; zero means unlimited.
    pub download_limit: u64,
    pub upload_limit: u64,
    /// Explicit priorities override a magnet's BEP 53 selection. Empty uses `so`
    /// when present, otherwise every non-padding file at normal priority.
    pub file_priorities: Vec<FilePriority>,
    pub trackers: bool,
    /// Announce to one working tracker per tier on public torrents instead of
    /// stopping at the first working tier. Ignored for private torrents.
    pub announce_all_tiers: bool,
    /// Enable DHT and, when the session permits it, local service discovery.
    pub dht: bool,
    pub pex: bool,
    pub web_seeds: bool,
}
impl Default for TorrentSettings {
    fn default() -> Self {
        Self {
            download_limit: 0,
            upload_limit: 0,
            file_priorities: Vec::new(),
            trackers: true,
            announce_all_tiers: false,
            dht: true,
            pex: true,
            web_seeds: true,
        }
    }
}
impl TorrentSettings {
    pub(in crate::engine) fn bandwidth(&self) -> bandwidth::Limits {
        bandwidth::Limits {
            down: self.download_limit,
            up: self.upload_limit,
        }
    }
}
