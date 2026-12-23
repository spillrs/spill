//! Transfer behaviour; durable scheduling and seed goals belong to applications.
use crate::engine::{bandwidth, selection::FilePriority};
use serde::{Deserialize, Serialize};
use std::io;
use url::Url;

const MAX_TRACKER_URLS: usize = 128;
const MAX_TRACKER_URL_LEN: usize = 2048;

pub(in crate::engine) fn parse_tracker_url(raw: &str) -> Option<Url> {
    Url::parse(raw).ok().filter(|u| {
        matches!(u.scheme(), "http" | "https" | "udp")
            && u.host().is_some()
            && u.username().is_empty()
            && u.password().is_none()
            && u.fragment().is_none()
            && u.port_or_known_default().is_some_and(|p| p != 0)
    })
}

/// Returns whether `raw` is a supported `http`, `https`, or `udp` tracker URL.
pub fn is_valid_tracker_url(raw: &str) -> bool {
    parse_tracker_url(raw).is_some()
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TorrentSettings {
    /// Bytes/second; zero means unlimited.
    pub download_limit: u64,
    pub upload_limit: u64,
    /// Explicit priorities override a magnet's BEP 53 selection. Empty uses `so`
    /// when present, otherwise every non-padding file at normal priority.
    pub file_priorities: Vec<FilePriority>,
    /// Pick missing pieces in ascending index order within each priority tier.
    pub sequential: bool,
    /// Prioritize the first and last pieces of each wanted file within its priority tier.
    pub prioritize_first_last: bool,
    pub trackers: bool,
    /// Explicit BEP 12 tracker tiers overriding the metainfo or magnet's list.
    /// `None` uses the source's built-in trackers; `Some(vec![])` clears them.
    pub tracker_tiers: Option<Vec<Vec<String>>>,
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
            sequential: false,
            prioritize_first_last: false,
            trackers: true,
            tracker_tiers: None,
            announce_all_tiers: false,
            dht: true,
            pex: true,
            web_seeds: true,
        }
    }
}
pub(in crate::engine) fn validate_tracker_tiers(tiers: &[Vec<String>]) -> io::Result<()> {
    let mut count = 0usize;
    for tier in tiers {
        if tier.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "tracker_tiers must not contain empty tiers",
            ));
        }
        for raw in tier {
            count += 1;
            if count > MAX_TRACKER_URLS {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("tracker_tiers exceeds {MAX_TRACKER_URLS} URLs"),
                ));
            }
            if raw.len() > MAX_TRACKER_URL_LEN {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("tracker URL exceeds {MAX_TRACKER_URL_LEN} bytes"),
                ));
            }
            if parse_tracker_url(raw).is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid tracker URL: {raw}"),
                ));
            }
        }
    }
    Ok(())
}

impl TorrentSettings {
    pub fn validate(&self) -> io::Result<()> {
        if let Some(tiers) = &self.tracker_tiers {
            validate_tracker_tiers(tiers)?;
        }
        Ok(())
    }
    pub(in crate::engine) fn bandwidth(&self) -> bandwidth::Limits {
        bandwidth::Limits {
            down: self.download_limit,
            up: self.upload_limit,
        }
    }
}
