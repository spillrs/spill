use serde::{Deserialize, Serialize};
use spill::engine::{selection::FilePriority, settings::TorrentSettings};
use std::io;

/// Ten years in seconds; keeps `Instant` deadlines and `f64` accounting exact across platforms.
pub const MAX_SEED_TIME: u64 = 10 * 365 * 86_400;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub download_limit: u64,
    pub upload_limit: u64,
    pub seed_ratio: f64,
    pub seed_time: u64,
    pub file_priorities: Vec<FilePriority>,
    pub sequential: bool,
    pub prioritize_first_last: bool,
    pub trackers: bool,
    pub tracker_tiers: Option<Vec<Vec<String>>>,
    pub announce_all_tiers: bool,
    pub dht: bool,
    pub pex: bool,
    pub web_seeds: bool,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            download_limit: 0,
            upload_limit: 0,
            seed_ratio: 0.0,
            seed_time: 0,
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
impl Settings {
    pub fn transfer_settings(&self) -> TorrentSettings {
        TorrentSettings {
            download_limit: self.download_limit,
            upload_limit: self.upload_limit,
            file_priorities: self.file_priorities.clone(),
            sequential: self.sequential,
            prioritize_first_last: self.prioritize_first_last,
            trackers: self.trackers,
            tracker_tiers: self.tracker_tiers.clone(),
            announce_all_tiers: self.announce_all_tiers,
            dht: self.dht,
            pex: self.pex,
            web_seeds: self.web_seeds,
        }
    }
    pub fn validate(&self) -> io::Result<()> {
        if !self.seed_ratio.is_finite() || self.seed_ratio < 0.0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "seed_ratio must be finite and nonnegative",
            ));
        }
        if self.seed_time > MAX_SEED_TIME {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("seed_time must be at most {MAX_SEED_TIME} seconds"),
            ));
        }
        self.transfer_settings().validate()?;
        Ok(())
    }
}
