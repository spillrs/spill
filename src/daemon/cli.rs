//! Small CLI and text/JSON presentation; no per-feature command trees.
use crate::{
    config,
    control::{Request, Response},
};
use clap::{
    ColorChoice, Parser, Subcommand,
    builder::styling::{AnsiColor, Effects, Styles},
};
use serde_json::{Map, Value};
use std::{
    fmt,
    io::{self, IsTerminal, Read},
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const VERSION: &str = env!("SPILL_VERSION");

const STYLES: Styles = Styles::styled()
    .header(AnsiColor::Green.on_default().effects(Effects::BOLD))
    .usage(AnsiColor::Green.on_default().effects(Effects::BOLD))
    .literal(AnsiColor::Cyan.on_default().effects(Effects::BOLD))
    .placeholder(AnsiColor::Cyan.on_default())
    .error(AnsiColor::Red.on_default().effects(Effects::BOLD))
    .valid(AnsiColor::Green.on_default())
    .invalid(AnsiColor::Yellow.on_default());

#[derive(Clone, Copy)]
pub(crate) struct Paint(bool);

pub(crate) struct Styled<T>(Option<&'static str>, T);

impl<T: fmt::Display> fmt::Display for Styled<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(code) = self.0 {
            f.write_str(code)?;
            self.1.fmt(f)?;
            f.write_str("\x1b[0m")
        } else {
            self.1.fmt(f)
        }
    }
}

impl Paint {
    pub(crate) fn stdout(choice: ColorChoice) -> Self {
        Self(should_color(choice, io::stdout().is_terminal()))
    }
    pub(crate) fn stderr(choice: ColorChoice) -> Self {
        Self(should_color(choice, io::stderr().is_terminal()))
    }
    pub(crate) fn enabled(self) -> bool {
        self.0
    }
    fn wrap<T>(self, code: &'static str, value: T) -> Styled<T> {
        Styled(self.0.then_some(code), value)
    }
    pub(crate) fn bold<T>(self, value: T) -> Styled<T> {
        self.wrap("\x1b[1m", value)
    }
    pub(crate) fn dim<T>(self, value: T) -> Styled<T> {
        self.wrap("\x1b[2m", value)
    }
    pub(crate) fn red<T>(self, value: T) -> Styled<T> {
        self.wrap("\x1b[31m", value)
    }
    pub(crate) fn bold_red<T>(self, value: T) -> Styled<T> {
        self.wrap("\x1b[1;31m", value)
    }
    pub(crate) fn green<T>(self, value: T) -> Styled<T> {
        self.wrap("\x1b[32m", value)
    }
    pub(crate) fn bold_green<T>(self, value: T) -> Styled<T> {
        self.wrap("\x1b[1;32m", value)
    }
    pub(crate) fn yellow<T>(self, value: T) -> Styled<T> {
        self.wrap("\x1b[33m", value)
    }
    pub(crate) fn bold_yellow<T>(self, value: T) -> Styled<T> {
        self.wrap("\x1b[1;33m", value)
    }
    pub(crate) fn cyan<T>(self, value: T) -> Styled<T> {
        self.wrap("\x1b[36m", value)
    }
    pub(crate) fn bold_cyan<T>(self, value: T) -> Styled<T> {
        self.wrap("\x1b[1;36m", value)
    }
    pub(crate) fn state(self, state: &str) -> Styled<&str> {
        match state {
            "seeding" => self.green(state),
            "downloading" => self.cyan(state),
            "metadata" | "checking" | "recovering" | "starting" => self.yellow(state),
            "retrying" => self.red(state),
            "paused" | "queued" | "stopping" => self.dim(state),
            _ => Styled(None, state),
        }
    }
}

fn should_color(choice: ColorChoice, is_tty: bool) -> bool {
    match choice {
        ColorChoice::Always => true,
        ColorChoice::Never => false,
        ColorChoice::Auto => {
            if std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty()) {
                return false;
            }
            if std::env::var_os("CLICOLOR_FORCE").is_some_and(|v| !v.is_empty() && v != "0") {
                return true;
            }
            if std::env::var_os("CLICOLOR").is_some_and(|v| v == "0") {
                return false;
            }
            is_tty && std::env::var_os("TERM").is_none_or(|v| v != "dumb")
        }
    }
}

pub fn early_color_choice() -> ColorChoice {
    let mut args = std::env::args_os().skip(1);
    let mut choice = ColorChoice::Auto;
    while let Some(arg) = args.next() {
        if arg == "--" {
            break;
        }
        let value = if arg == "--color" {
            args.next()
        } else {
            arg.to_str()
                .and_then(|s| s.strip_prefix("--color="))
                .map(std::ffi::OsString::from)
        };
        if let Some(value) = value {
            match value.to_str() {
                Some("always") => choice = ColorChoice::Always,
                Some("never") => choice = ColorChoice::Never,
                Some("auto") => choice = ColorChoice::Auto,
                _ => {}
            }
        }
    }
    choice
}

#[derive(Parser)]
#[command(
    name = "spill",
    version = VERSION,
    styles = STYLES,
    about = "A modern torrent client built in Rust",
    after_help = "Use `spill --help` for full usage details. Guide: https://spill.rs/docs/",
    after_long_help = "Run `spill serve` in one terminal (or `spill service install` to run in the background), then control it from another terminal or http://127.0.0.1:8080.\n`spill download`, `spill create`, `spill inspect` and `spill verify` work without a daemon. Torrent IDs and full-hash aliases accept unambiguous prefixes.\nUse --json for automation. Guide: https://spill.rs/docs/ | Rust engine: https://docs.rs/spill"
)]
pub struct Cli {
    /// Unix control socket path.
    ///
    /// Client commands default to SPILL_SOCKET or the platform default; `serve` overrides `control_socket`.
    #[arg(
        long,
        global = true,
        env = "SPILL_SOCKET",
        help_heading = "Global options"
    )]
    pub socket: Option<PathBuf>,
    /// Print response data (and errors) as JSON for automation.
    #[arg(long, global = true, help_heading = "Global options")]
    pub json: bool,
    /// Control the use of color in output.
    #[arg(
        long,
        global = true,
        value_enum,
        default_value_t = ColorChoice::Auto,
        value_name = "WHEN",
        help_heading = "Global options"
    )]
    pub color: ColorChoice,
    /// Hide interactive progress output.
    #[arg(long, global = true, help_heading = "Global options")]
    pub no_progress: bool,
    #[command(subcommand)]
    pub command: Command,
}
#[derive(Clone, Debug, Default, clap::Args)]
pub struct ServeArgs {
    /// TOML config path; omit to use built-in defaults.
    #[arg(long, help_heading = "Configuration")]
    pub config: Option<PathBuf>,
    /// Validate configuration and exit without starting the daemon.
    #[arg(long, help_heading = "Configuration")]
    pub check: bool,
    /// Listen address for TCP/uTP peers, DHT, and UDP trackers.
    ///
    /// Example: `[::]:6881`.
    #[arg(long, value_name = "ADDR", help_heading = "Network")]
    pub listen: Option<SocketAddr>,
    /// Listen address for the web interface (default: 127.0.0.1:8080).
    #[arg(
        long,
        value_name = "ADDR",
        conflicts_with = "no_web",
        help_heading = "Network"
    )]
    pub web: Option<SocketAddr>,
    /// Disable the web interface.
    #[arg(long, conflicts_with = "web", help_heading = "Network")]
    pub no_web: bool,
    /// Default directory for downloaded torrents.
    ///
    /// Relative paths resolve from the current directory.
    #[arg(long, value_name = "DIR", help_heading = "Directories")]
    pub download_dir: Option<PathBuf>,
    /// Directory watched for new .torrent files to add automatically.
    #[arg(long, value_name = "DIR", help_heading = "Directories")]
    pub watch_dir: Option<PathBuf>,
    /// Directory for catalog, lock file, and debug log.
    ///
    /// Relative paths resolve from the current directory.
    #[arg(long, value_name = "DIR", help_heading = "Directories")]
    pub state_dir: Option<PathBuf>,
    /// Maximum concurrent active downloads (0-64).
    #[arg(long, value_name = "N", help_heading = "Limits")]
    pub active_downloads: Option<usize>,
    /// Maximum concurrent online seeds (0-100000).
    #[arg(long, value_name = "N", help_heading = "Limits")]
    pub active_seeds: Option<usize>,
}
#[derive(Subcommand)]
pub enum Command {
    /// Run the single-user daemon in the foreground.
    #[command(display_order = 1)]
    Serve(ServeArgs),
    /// Download a torrent or magnet directly without a running daemon.
    #[command(display_order = 2)]
    Download(crate::download::Arguments),
    #[command(flatten)]
    Client(Operation),
    /// Create a .torrent from a file or directory without a daemon.
    #[command(display_order = 21)]
    Create(crate::create::Arguments),
    /// Inspect a .torrent file or magnet link without a daemon.
    #[command(display_order = 22)]
    Inspect(crate::inspect::Arguments),
    /// Check complete local payload against a .torrent offline.
    ///
    /// Verifies every piece without modifying files or networking.
    #[command(display_order = 23)]
    Verify(crate::verify::Arguments),
    /// Extract a complete remote S3 torrent into local files.
    #[command(display_order = 24)]
    Extract(crate::extract::Arguments),
    /// Generate a starter configuration file.
    #[command(display_order = 25)]
    Config(crate::setup::ConfigArgs),
    /// Install, print, or remove the user background service (systemd / launchd).
    #[command(display_order = 26)]
    Service(crate::setup::ServiceArgs),
    /// Restore an exported catalog into an empty state directory.
    ///
    /// Run with the daemon stopped.
    #[command(display_order = 28)]
    RestoreCatalog {
        snapshot: PathBuf,
        #[arg(long)]
        state_dir: PathBuf,
    },
    /// Generate shell completion scripts.
    #[command(display_order = 29)]
    GenerateShellCompletion {
        /// Shell to generate completions for.
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },
}
#[derive(Subcommand)]
pub enum Operation {
    /// Add one or more .torrent files, magnet links, or HTTP(S) URLs.
    ///
    /// Accepts local .torrent paths (or - for stdin), magnet links, or HTTP(S) torrent URLs.
    #[command(display_order = 3)]
    Add {
        #[arg(required = true)]
        sources: Vec<String>,
        /// Output directory (defaults to download_dir).
        ///
        /// Relative paths resolve from the current directory.
        #[arg(long)]
        output: Option<PathBuf>,
        /// Store verified pieces in the configured S3 bucket instead of local files.
        #[arg(long, conflicts_with = "output")]
        remote: bool,
        /// Adopt an existing partial directory in place.
        ///
        /// Verifies matching pieces, repairs mismatches, and downloads missing pieces.
        #[arg(long, conflicts_with = "remote")]
        adopt_partial: bool,
        /// Add paused, without starting discovery or payload I/O.
        #[arg(long)]
        paused: bool,
        /// Initial per-torrent setting as KEY=VALUE (may be repeated).
        ///
        /// Values accept JSON or human rate/duration shorthand (e.g. 2MiB, 24h).
        #[arg(long = "set", value_name = "KEY=VALUE")]
        settings: Vec<String>,
    },
    /// List torrents; --watch refreshes until interrupted.
    #[command(display_order = 4)]
    List {
        /// Refresh every second until interrupted.
        #[arg(long)]
        watch: bool,
    },
    /// Show daemon health and torrents.
    #[command(display_order = 5)]
    Status,
    /// Show one torrent's progress, settings, accounting, peers, and sources.
    #[command(display_order = 6)]
    Get { id: String },
    /// List files and priorities in torrent order.
    #[command(display_order = 7)]
    Files { id: String },
    /// Change per-torrent settings using KEY=VALUE.
    ///
    /// Values accept JSON or human rate/duration units (e.g. 2MiB, 500K, 24h, 7d).
    #[command(
        display_order = 8,
        after_help = "Keys:\n  download_limit=<bytes/s>   Download cap, e.g. 2MiB, 500K, 1048576 (0 = unlimited)\n  upload_limit=<bytes/s>     Upload cap, e.g. 1MiB, 500K, 1048576 (0 = unlimited)\n  seed_ratio=<f64>           Stop seeding at upload/size ratio (0 = off)\n  seed_time=<duration>       Stop seeding after active time, e.g. 24h, 7d, 86400 (0 = off)\n  file_priorities=<arr|obj>  [\"skip\",\"normal\",\"high\"] or {\"0\":\"skip\"}\n  sequential=<bool>          Pick pieces in ascending order within each priority tier\n  prioritize_first_last=<bool> Prioritize first and last pieces of each wanted file\n  trackers=<bool>            Allow tracker announces\n  tracker_tiers=<arr|null>   Override tracker tiers ([[url],...] or [url,...]; null resets)\n  announce_all_tiers=<bool>  Announce to one working tracker per tier (public torrents)\n  dht=<bool>                 Allow DHT and local discovery\n  pex=<bool>                 Allow peer exchange\n  web_seeds=<bool>           Allow HTTP(S) web seeds"
    )]
    Set {
        id: String,
        #[arg(required = true)]
        values: Vec<String>,
    },
    /// Wait until one or more torrents complete.
    ///
    /// Exits non-zero on torrent error or timeout.
    #[command(display_order = 9)]
    Wait {
        #[arg(required = true)]
        ids: Vec<String>,
        /// Abort after this many seconds (1..=31536000) if torrents are not yet complete.
        #[arg(long, value_name = "SECS", value_parser = parse_timeout)]
        timeout: Option<u64>,
    },
    /// Stop one or more torrents (or --all) and keep them paused across restarts.
    #[command(display_order = 10)]
    Pause {
        #[arg(required_unless_present = "all", conflicts_with = "all")]
        ids: Vec<String>,
        /// Apply to every torrent in the daemon.
        #[arg(long)]
        all: bool,
    },
    /// Allow one or more paused torrents (or --all) to run when a slot is available.
    #[command(display_order = 11)]
    Resume {
        #[arg(required_unless_present = "all", conflicts_with = "all")]
        ids: Vec<String>,
        /// Apply to every torrent in the daemon.
        #[arg(long)]
        all: bool,
    },
    /// Remove one or more torrents, keeping downloaded files unless explicitly deleted.
    #[command(display_order = 12)]
    Remove {
        #[arg(required = true)]
        ids: Vec<String>,
        /// Also delete payload files created by spill, never adopted files.
        #[arg(long)]
        delete_payload: bool,
    },
    /// Verify payload on disk, then leave the torrent paused.
    #[command(display_order = 13)]
    Recheck {
        #[arg(required = true)]
        ids: Vec<String>,
    },
    /// Announce again when the tracker permits it.
    #[command(display_order = 14)]
    Reannounce {
        #[arg(required_unless_present = "all", conflicts_with = "all")]
        ids: Vec<String>,
        /// Apply to every torrent in the daemon.
        #[arg(long)]
        all: bool,
    },
    /// Supply direct peer endpoints (IP:PORT) to a running public torrent.
    #[command(display_order = 15)]
    AddPeers {
        id: String,
        #[arg(required = true, value_name = "ADDR")]
        peers: Vec<SocketAddr>,
    },
    /// Export a torrent's stored .torrent metainfo bytes.
    #[command(display_order = 16)]
    Export {
        id: String,
        /// Write raw .torrent bytes to a new file instead of stdout.
        #[arg(short, long)]
        output: Option<PathBuf>,
    },
    /// Show daemon health, listeners, inbound peers, port mapping, and admission state.
    #[command(display_order = 17)]
    Health,
    /// Print the recent daemon debug.log (use -f to follow).
    #[command(display_order = 18)]
    Logs {
        /// Poll for new log output until interrupted.
        #[arg(short, long)]
        follow: bool,
    },
    /// Change daemon-wide payload caps until restart.
    #[command(display_order = 19)]
    SetBandwidth {
        /// Download cap in bytes/s or human units (e.g. 2MiB, 500K); 0 means unlimited.
        #[arg(long, value_parser = parse_rate, required_unless_present = "upload")]
        download: Option<u64>,
        /// Upload cap in bytes/s or human units (e.g. 1MiB, 500K); 0 means unlimited.
        #[arg(long, value_parser = parse_rate, required_unless_present = "download")]
        upload: Option<u64>,
    },
    /// Stop the daemon cleanly and save progress.
    #[command(display_order = 20)]
    Shutdown,
    /// Export a consistent catalog snapshot to a new absolute path.
    #[command(display_order = 27)]
    ExportCatalog { path: PathBuf },
    /// Subscribe to a BEP 46 mutable magnet feed (xs=urn:btpk:...).
    #[command(display_order = 30)]
    Subscribe {
        uri: String,
        /// Output directory for per-version downloads (defaults to download_dir).
        #[arg(long)]
        output: Option<PathBuf>,
        /// Store resolved torrents in the configured S3 bucket instead of local files.
        #[arg(long, conflicts_with = "output")]
        remote: bool,
        /// Retention policy for previous owned versions after an update settles.
        #[arg(long, value_enum, default_value_t = crate::catalog::Retention::Keep)]
        retention: crate::catalog::Retention,
        /// Polling interval in seconds or human duration (minimum 60s, default 30m).
        #[arg(long, value_name = "DURATION", value_parser = parse_poll_interval)]
        poll_interval: Option<u64>,
        /// Save subscription paused without an initial poll.
        #[arg(long)]
        paused: bool,
        /// Initial per-torrent setting as KEY=VALUE (may be repeated).
        #[arg(long = "set", value_name = "KEY=VALUE")]
        settings: Vec<String>,
    },
    /// List BEP 46 mutable magnet subscriptions.
    #[command(display_order = 31)]
    Subscriptions,
    /// Pause automatic polling and reannouncement for a BEP 46 subscription.
    #[command(display_order = 32)]
    PauseSubscription { id: String },
    /// Resume automatic polling and reannouncement for a BEP 46 subscription.
    #[command(display_order = 33)]
    ResumeSubscription { id: String },
    /// Immediately poll the DHT for a BEP 46 subscription (bypasses paused state).
    #[command(display_order = 34)]
    RefreshSubscription { id: String },
    /// Remove a BEP 46 subscription, optionally removing its current owned torrent.
    #[command(display_order = 35)]
    Unsubscribe {
        id: String,
        /// Also remove the subscription's current owned torrent (keeping files).
        #[arg(long)]
        remove_torrent: bool,
        /// Also remove the subscription's current owned torrent and delete its payload.
        #[arg(long)]
        delete_payload: bool,
    },
    /// Publish a public v1 or hybrid torrent as a BEP 46 mutable feed on the DHT.
    #[command(display_order = 36)]
    Publish {
        torrent_id: String,
        /// Update an existing publication (target, unique public key, or prefix).
        #[arg(long, value_name = "ID")]
        update: Option<String>,
        /// Optional hex-encoded BEP 44 salt (at most 64 bytes; incompatible with --update).
        #[arg(long, value_name = "HEX", conflicts_with = "update")]
        salt: Option<String>,
        /// Optional display name stored in the BEP 46 DHT payload.
        #[arg(long)]
        name: Option<String>,
        /// Path to a 32-byte raw Ed25519 seed file (local CLI only).
        #[arg(long, value_name = "PATH")]
        key_file: Option<PathBuf>,
        /// Explicit sequence number (must exceed all known local and remote sequences).
        #[arg(long, value_name = "N")]
        seq: Option<i64>,
        /// Periodic republish interval in seconds or human duration (minimum 60s, default 1h).
        #[arg(long, value_name = "DURATION", value_parser = parse_poll_interval)]
        republish_interval: Option<u64>,
    },
    /// List BEP 46 mutable feed publications.
    #[command(display_order = 37)]
    Publications,
    /// Stop republishing a BEP 46 feed (retaining sequence history and key by default).
    #[command(display_order = 38)]
    Unpublish {
        id: String,
        /// Also delete the stored Ed25519 key file (local CLI only; rejected if shared).
        #[arg(long)]
        delete_key: bool,
    },
}
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Usage(String),
    #[error("daemon unavailable: {0}")]
    Transport(String, Option<&'static str>),
    #[error("{1}")]
    Remote(u8, String),
    #[error("interrupted")]
    Interrupted,
}
impl Error {
    pub fn code(&self) -> u8 {
        match self {
            Self::Usage(_) => 2,
            Self::Transport(..) => 4,
            Self::Remote(c, _) => *c,
            Self::Interrupted => 130,
        }
    }
    pub fn hint(&self) -> Option<&'static str> {
        match self {
            Self::Transport(_, hint) => *hint,
            _ => None,
        }
    }
}
pub async fn query(path: &Path, request: &Request) -> Result<Response, Error> {
    let mut stream = tokio::net::UnixStream::connect(path).await.map_err(|e| {
        let hint = if e.kind() == std::io::ErrorKind::PermissionDenied {
            "Check socket permissions (for the system service, add your user to the `spill` group) or pass `--socket`."
        } else {
            "Start the daemon with `spill serve` or pass `--socket`."
        };
        Error::Transport(format!("{}: {e}", path.display()), Some(hint))
    })?;
    let mut bytes =
        serde_json::to_vec(request).map_err(|e| Error::Transport(e.to_string(), None))?;
    bytes.push(b'\n');
    stream
        .write_all(&bytes)
        .await
        .map_err(|e| Error::Transport(format!("{}: {e}", path.display()), None))?;
    let mut bytes = Vec::new();
    use tokio::io::AsyncReadExt;
    let limit = match request {
        Request::Export { .. } => crate::control::MAX_REQUEST,
        Request::Files { .. } => 2 * spill::engine::profile::MAX_META,
        _ => 64 * 1024 * 1024,
    };
    let mut read = BufReader::new(stream).take(limit as u64);
    let timeout = match request {
        Request::Publish { .. } | Request::RefreshSubscription { .. } => Duration::from_secs(120),
        Request::Remove {
            delete_payload: true,
            ..
        } => Duration::from_secs(600),
        _ => Duration::from_secs(60),
    };
    tokio::time::timeout(timeout, read.read_until(b'\n', &mut bytes))
        .await
        .map_err(|_| {
            Error::Transport(
                format!("{}: timed out waiting for reply", path.display()),
                None,
            )
        })?
        .map_err(|e| Error::Transport(format!("{}: {e}", path.display()), None))?;
    if bytes.is_empty() {
        return Err(Error::Transport(
            format!("{}: empty response from daemon", path.display()),
            None,
        ));
    }
    serde_json::from_slice(&bytes)
        .map_err(|e| Error::Transport(format!("{}: invalid response: {e}", path.display()), None))
}
fn parse_timeout(raw: &str) -> Result<u64, String> {
    let secs: u64 = raw
        .parse()
        .map_err(|_| format!("invalid timeout '{raw}' (expected integer seconds 1..=31536000)"))?;
    if !(1..=31_536_000).contains(&secs) {
        return Err(format!(
            "timeout must be between 1 and 31536000 seconds, got {secs}"
        ));
    }
    Ok(secs)
}

fn parse_rate(raw: &str) -> Result<u64, String> {
    let trimmed = raw.trim();
    let trimmed = trimmed
        .strip_suffix("/sec")
        .or_else(|| trimmed.strip_suffix("/SEC"))
        .or_else(|| trimmed.strip_suffix("/s"))
        .or_else(|| trimmed.strip_suffix("/S"))
        .unwrap_or(trimmed);
    if let Ok(value) = trimmed.parse::<u64>() {
        return Ok(value);
    }
    let split = trimmed
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .ok_or_else(|| format!("invalid rate '{raw}'"))?;
    let (number, unit) = trimmed.split_at(split);
    let value: f64 = number
        .parse()
        .map_err(|_| format!("invalid rate '{raw}'"))?;
    if !value.is_finite() || value < 0.0 {
        return Err(format!("invalid rate '{raw}'"));
    }
    let scale: f64 = match unit.trim().to_ascii_lowercase().as_str() {
        "b" => 1.0,
        "k" | "kb" | "kib" => 1024.0,
        "m" | "mb" | "mib" => 1024.0 * 1024.0,
        "g" | "gb" | "gib" => 1024.0 * 1024.0 * 1024.0,
        _ => {
            return Err(format!(
                "invalid rate unit in '{raw}' (use B, K/KiB, M/MiB, G/GiB)"
            ));
        }
    };
    let bytes = (value * scale).round();
    if !bytes.is_finite() || bytes > u64::MAX as f64 {
        return Err(format!("rate out of range: '{raw}'"));
    }
    Ok(bytes as u64)
}

fn parse_duration_secs(raw: &str) -> Result<u64, String> {
    let trimmed = raw.trim();
    if let Ok(value) = trimmed.parse::<u64>() {
        return Ok(value);
    }
    let split = trimmed
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .ok_or_else(|| format!("invalid duration '{raw}'"))?;
    let (number, unit) = trimmed.split_at(split);
    let value: f64 = number
        .parse()
        .map_err(|_| format!("invalid duration '{raw}'"))?;
    if !value.is_finite() || value < 0.0 {
        return Err(format!("invalid duration '{raw}'"));
    }
    let scale: f64 = match unit.trim().to_ascii_lowercase().as_str() {
        "s" | "sec" | "secs" => 1.0,
        "m" | "min" | "mins" => 60.0,
        "h" | "hr" | "hrs" => 3600.0,
        "d" | "day" | "days" => 86_400.0,
        _ => return Err(format!("invalid duration unit in '{raw}' (use s, m, h, d)")),
    };
    let seconds = (value * scale).round();
    if !seconds.is_finite() || seconds > u64::MAX as f64 {
        return Err(format!("duration out of range: '{raw}'"));
    }
    Ok(seconds as u64)
}

fn parse_poll_interval(raw: &str) -> Result<u64, String> {
    let secs = parse_duration_secs(raw)?;
    if secs < 60 {
        return Err(format!(
            "poll interval must be at least 60 seconds, got {secs}s"
        ));
    }
    Ok(secs)
}

fn parse_values(settings: Vec<String>) -> Result<Map<String, Value>, Error> {
    let mut parsed = Map::new();
    for setting in settings {
        let (key, raw) = setting
            .split_once('=')
            .ok_or_else(|| Error::Usage(format!("expected KEY=VALUE, got '{setting}'")))?;
        let value = match serde_json::from_str::<Value>(raw) {
            Ok(Value::String(text)) if matches!(key, "download_limit" | "upload_limit") => {
                Value::from(parse_rate(&text).map_err(Error::Usage)?)
            }
            Ok(Value::String(text)) if key == "seed_time" => {
                Value::from(parse_duration_secs(&text).map_err(Error::Usage)?)
            }
            Ok(value) => value,
            Err(_) if matches!(key, "download_limit" | "upload_limit") => {
                Value::from(parse_rate(raw).map_err(Error::Usage)?)
            }
            Err(_) if key == "seed_time" => {
                Value::from(parse_duration_secs(raw).map_err(Error::Usage)?)
            }
            Err(e) => return Err(Error::Usage(format!("invalid JSON value for {key}: {e}"))),
        };
        if parsed.insert(key.into(), value).is_some() {
            return Err(Error::Usage(format!("duplicate key {key}")));
        }
    }
    Ok(parsed)
}
fn clean(value: &str) -> String {
    value
        .chars()
        .map(|c| if c.is_control() { '\u{FFFD}' } else { c })
        .collect()
}
pub(crate) fn human_bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = n as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{n} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}
fn human_rate(rate: f64) -> String {
    if rate <= 0.0 {
        "-".into()
    } else {
        format!("{}/s", human_bytes(rate.round() as u64))
    }
}
pub(crate) fn human_duration(seconds: u64) -> String {
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3600 {
        format!("{}m {}s", seconds / 60, seconds % 60)
    } else if seconds < 86_400 {
        format!("{}h {}m", seconds / 3600, (seconds % 3600) / 60)
    } else {
        format!("{}d {}h", seconds / 86_400, (seconds % 86_400) / 3600)
    }
}
pub(crate) fn human_elapsed(elapsed: Duration) -> String {
    if elapsed < Duration::from_secs(1) {
        format!("{}ms", elapsed.as_millis())
    } else if elapsed < Duration::from_secs(60) {
        format!("{:.1}s", elapsed.as_secs_f64())
    } else {
        human_duration(elapsed.as_secs())
    }
}
fn list_text(rows: &[Value], paint: Paint) {
    println!(
        "{}  {}  {}  {}  {}  {}  {}  {}",
        paint.bold_green(format!("{:<12}", "ID")),
        paint.bold_green(format!("{:<11}", "STATE")),
        paint.bold_green(format!("{:>25}", "PROGRESS")),
        paint.bold_green(format!("{:>10}", "DOWN")),
        paint.bold_green(format!("{:>10}", "UP")),
        paint.bold_green(format!("{:>5}", "PEERS")),
        paint.bold_green(format!("{:>8}", "ETA")),
        paint.bold_green("NAME"),
    );
    if rows.is_empty() && io::stdout().is_terminal() {
        println!(
            "{}",
            paint.dim("(no torrents — run 'spill add <file-or-magnet>' or open the web UI)")
        );
        return;
    }
    for row in rows {
        let id = row["id"].as_str().unwrap_or("");
        let short = &id[..id.len().min(12)];
        let state = row["state"].as_str().unwrap_or("?");
        let completed = row["completed"] == true;
        let (progress, remaining) = if row["total_bytes"].is_null() {
            ("-".to_owned(), 0)
        } else {
            let wanted = row["wanted_bytes"]
                .as_u64()
                .unwrap_or_else(|| row["total_bytes"].as_u64().unwrap_or(0));
            let verified = row["wanted_verified_bytes"]
                .as_u64()
                .unwrap_or_else(|| row["verified_bytes"].as_u64().unwrap_or(0));
            let pct = if completed {
                100.0
            } else if wanted == 0 {
                0.0
            } else {
                (100.0 * verified as f64 / wanted as f64).min(99.9)
            };
            (
                format!(
                    "{} / {} ({pct:.1}%)",
                    human_bytes(verified),
                    human_bytes(wanted)
                ),
                wanted.saturating_sub(verified),
            )
        };
        let down = row["transfer"]["download_bytes_per_second"]
            .as_f64()
            .unwrap_or(0.0);
        let up = row["transfer"]["upload_bytes_per_second"]
            .as_f64()
            .unwrap_or(0.0);
        let peers = row["transfer"]["active_peers"].as_u64().unwrap_or(0);
        let eta = if completed || remaining == 0 || down <= 0.0 {
            "-".to_owned()
        } else {
            human_duration((remaining as f64 / down).round() as u64)
        };
        let name = clean(row["name"].as_str().unwrap_or("magnet"));
        let tag = if row["remote"] == true {
            paint.cyan(" [s3]")
        } else {
            Styled(None, "")
        };
        let progress_cell = if progress == "-" {
            paint.dim(progress)
        } else if completed {
            paint.green(progress)
        } else {
            Styled(None, progress)
        };
        let down_text = human_rate(down);
        let down_cell = if down > 0.0 {
            paint.cyan(down_text)
        } else {
            paint.dim(down_text)
        };
        let up_text = human_rate(up);
        let up_cell = if up > 0.0 {
            paint.green(up_text)
        } else {
            paint.dim(up_text)
        };
        let peers_cell = if peers == 0 {
            paint.dim(peers)
        } else {
            Styled(None, peers)
        };
        let eta_cell = if eta == "-" {
            paint.dim(eta)
        } else {
            Styled(None, eta)
        };
        println!(
            "{:<12}  {:<11}  {:>25}  {:>10}  {:>10}  {:>5}  {:>8}  {name}{tag}",
            paint.cyan(short),
            paint.state(state),
            progress_cell,
            down_cell,
            up_cell,
            peers_cell,
            eta_cell,
        );
        if let Some(error) = row["last_error"].as_str() {
            println!("  {} {}", paint.bold_red("Error:"), clean(error));
        }
        if let Some(error) = row["tracker_error"].as_str() {
            println!("  {} {}", paint.bold_yellow("Tracker:"), clean(error));
        }
    }
}
fn subscriptions_text(subs: &[Value], paint: Paint) {
    println!(
        "{}  {}  {}  {}  {}  {}",
        paint.bold_green(format!("{:<12}", "TARGET")),
        paint.bold_green(format!("{:<7}", "STATE")),
        paint.bold_green(format!("{:>5}", "SEQ")),
        paint.bold_green(format!("{:<14}", "RETENTION")),
        paint.bold_green(format!("{:<12}", "TORRENT")),
        paint.bold_green("NAME / KEY"),
    );
    if subs.is_empty() && io::stdout().is_terminal() {
        println!(
            "{}",
            paint.dim("(no subscriptions — run 'spill subscribe <mutable-magnet>')")
        );
        return;
    }
    for sub in subs {
        let target = sub["target"].as_str().unwrap_or("");
        let short_target = &target[..target.len().min(12)];
        let state = if sub["paused"] == true {
            paint.dim("paused")
        } else {
            paint.green("active")
        };
        let seq = sub["seq"]
            .as_i64()
            .map_or_else(|| "-".to_owned(), |s| s.to_string());
        let retention = sub["retention"].as_str().unwrap_or("keep");
        let torrent = sub["current_torrent_id"]
            .as_str()
            .map(|id| &id[..id.len().min(12)])
            .unwrap_or("-");
        let label = sub["name"].as_str().map(clean).unwrap_or_else(|| {
            let pk = sub["public_key"].as_str().unwrap_or("");
            pk[..pk.len().min(16)].to_owned()
        });
        let salt_tag = sub["salt"]
            .as_str()
            .map(|s| format!(" [salt:{}]", &s[..s.len().min(8)]))
            .unwrap_or_default();
        println!(
            "{:<12}  {:<7}  {:>5}  {:<14}  {:<12}  {label}{}",
            paint.cyan(short_target),
            state,
            seq,
            retention,
            paint.cyan(torrent),
            paint.dim(salt_tag),
        );
        if let Some(error) = sub["last_error"].as_str() {
            println!("  {} {}", paint.bold_red("Error:"), clean(error));
        }
    }
}

fn publications_text(pubs: &[Value], paint: Paint) {
    println!(
        "{}  {}  {}  {}  {}  {}",
        paint.bold_green(format!("{:<12}", "TARGET")),
        paint.bold_green(format!("{:<9}", "STATE")),
        paint.bold_green(format!("{:>5}", "SEQ")),
        paint.bold_green(format!("{:>5}", "NODES")),
        paint.bold_green(format!("{:<12}", "TORRENT")),
        paint.bold_green("NAME / KEY"),
    );
    if pubs.is_empty() && io::stdout().is_terminal() {
        println!(
            "{}",
            paint.dim("(no publications — run 'spill publish <torrent-id>')")
        );
        return;
    }
    for pub_row in pubs {
        let target = pub_row["target"].as_str().unwrap_or("");
        let short_target = &target[..target.len().min(12)];
        let state = match pub_row["state"].as_str().unwrap_or("?") {
            "published" => paint.green("published"),
            "pending" => paint.yellow("pending"),
            "conflict" => paint.bold_red("conflict"),
            other => Styled(None, other),
        };
        let seq = pub_row["seq"]
            .as_i64()
            .map_or_else(|| "-".to_owned(), |s| s.to_string());
        let nodes = pub_row["last_stored_nodes"].as_u64().unwrap_or(0);
        let torrent = pub_row["torrent_id"]
            .as_str()
            .map(|id| &id[..id.len().min(12)])
            .unwrap_or("-");
        let label = pub_row["name"].as_str().map(clean).unwrap_or_else(|| {
            let pk = pub_row["public_key"].as_str().unwrap_or("");
            pk[..pk.len().min(16)].to_owned()
        });
        let salt_tag = pub_row["salt"]
            .as_str()
            .map(|s| format!(" [salt:{}]", &s[..s.len().min(8)]))
            .unwrap_or_default();
        println!(
            "{:<12}  {:<9}  {:>5}  {:>5}  {:<12}  {label}{}",
            paint.cyan(short_target),
            state,
            seq,
            nodes,
            paint.cyan(torrent),
            paint.dim(salt_tag),
        );
        if let Some(error) = pub_row["last_error"].as_str() {
            println!("  {} {}", paint.bold_red("Error:"), clean(error));
        }
    }
}

fn files_text(files: &[Value], paint: Paint) {
    println!(
        "{}  {}  {}  {}  {}",
        paint.bold_green(format!("{:>5}", "INDEX")),
        paint.bold_green(format!("{:>10}", "SIZE")),
        paint.bold_green(format!("{:>6}", "DONE")),
        paint.bold_green(format!("{:<8}", "PRIORITY")),
        paint.bold_green("PATH"),
    );
    for file in files {
        let index = file["index"].as_u64().unwrap_or(0);
        let length_bytes = file["length"].as_u64().unwrap_or(0);
        let length = human_bytes(length_bytes);
        let padding = file["padding"] == true;
        let done = if padding {
            "-".to_owned()
        } else if length_bytes == 0 {
            "100%".to_owned()
        } else {
            let verified = file["verified_bytes"].as_u64().unwrap_or(0);
            if verified >= length_bytes {
                "100%".to_owned()
            } else {
                let pct = ((verified as f64 / length_bytes as f64) * 100.0).min(99.9);
                format!("{pct:.1}%")
            }
        };
        let priority = file["priority"].as_str().unwrap_or("?");
        let path = clean(file["path"].as_str().unwrap_or(""));
        let skipped = padding || priority == "skip";
        let length_cell = if skipped {
            paint.dim(length)
        } else {
            Styled(None, length)
        };
        let done_cell = if done == "100%" {
            paint.green(done)
        } else if done == "-" || skipped {
            paint.dim(done)
        } else {
            Styled(None, done)
        };
        let priority_cell = match priority {
            "high" => paint.bold_cyan(priority),
            "skip" => paint.dim(priority),
            _ => Styled(None, priority),
        };
        let path_cell = if skipped {
            paint.dim(path)
        } else {
            Styled(None, path)
        };
        let tag = if padding {
            paint.dim(" [padding]")
        } else {
            Styled(None, "")
        };
        println!(
            "{:>5}  {:>10}  {:>6}  {:<8}  {path_cell}{tag}",
            paint.dim(index),
            length_cell,
            done_cell,
            priority_cell,
        );
    }
}
fn get_text(row: &Value, paint: Paint) {
    let name = clean(row["name"].as_str().unwrap_or("magnet"));
    println!("{:<18} {}", paint.dim("Name:"), paint.bold(name));
    println!(
        "{:<18} {}",
        paint.dim("ID:"),
        paint.cyan(row["id"].as_str().unwrap_or(""))
    );
    println!(
        "{:<18} {}",
        paint.dim("Format:"),
        row["format"].as_str().unwrap_or("")
    );
    if let Some(v1) = row["v1"].as_str() {
        println!("{:<18} {}", paint.dim("SHA-1:"), paint.cyan(v1));
    }
    if let Some(v2) = row["v2"].as_str() {
        println!("{:<18} {}", paint.dim("SHA-256:"), paint.cyan(v2));
    }
    let state = row["state"].as_str().unwrap_or("?");
    let intent = row["intent"].as_str().unwrap_or("?");
    println!(
        "{:<18} {} {}",
        paint.dim("State:"),
        paint.state(state),
        paint.dim(format!("(intent: {intent})"))
    );
    if row["remote"] == true {
        println!(
            "{:<18} {}",
            paint.dim("Storage:"),
            paint.cyan("remote (S3)")
        );
    } else if let Some(dir) = row["output_dir"].as_str() {
        println!("{:<18} {}", paint.dim("Save to:"), paint.cyan(clean(dir)));
    }
    if let Some(total) = row["total_bytes"].as_u64() {
        let wanted = row["wanted_bytes"].as_u64().unwrap_or(total);
        let verified = row["wanted_verified_bytes"].as_u64().unwrap_or(0);
        let completed = row["completed"] == true;
        let pct = if completed {
            100.0
        } else if wanted == 0 {
            0.0
        } else {
            (100.0 * verified as f64 / wanted as f64).min(99.9)
        };
        let summary = format!(
            "{} / {} ({pct:.1}%)",
            human_bytes(verified),
            human_bytes(wanted)
        );
        let summary = if completed {
            paint.green(summary)
        } else {
            Styled(None, summary)
        };
        println!("{:<18} {summary}", paint.dim("Progress:"));
    } else {
        println!(
            "{:<18} {}",
            paint.dim("Progress:"),
            paint.yellow("awaiting metadata")
        );
    }
    if let Some(transfer) = row["transfer"].as_object() {
        let down = transfer
            .get("download_bytes_per_second")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let up = transfer
            .get("upload_bytes_per_second")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let peers = transfer
            .get("active_peers")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let down_text = human_rate(down);
        let up_text = human_rate(up);
        println!(
            "{:<18} down {}  up {}  peers {peers}",
            paint.dim("Transfer:"),
            if down > 0.0 {
                paint.cyan(down_text)
            } else {
                paint.dim(down_text)
            },
            if up > 0.0 {
                paint.green(up_text)
            } else {
                paint.dim(up_text)
            },
        );
    }
    let dl = row["downloaded_bytes"].as_u64().unwrap_or(0);
    let ul = row["uploaded_bytes"].as_u64().unwrap_or(0);
    let seed_secs = row["seed_seconds"].as_f64().unwrap_or(0.0) as u64;
    println!(
        "{:<18} down {}  up {}  seed {}",
        paint.dim("Lifetime:"),
        human_bytes(dl),
        human_bytes(ul),
        human_duration(seed_secs)
    );
    if let Some(settings) = row["settings"].as_object() {
        let dl_cap = settings
            .get("download_limit")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let ul_cap = settings
            .get("upload_limit")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let cap = |n| {
            if n == 0 {
                "unlimited".to_owned()
            } else {
                format!("{}/s", human_bytes(n))
            }
        };
        println!(
            "{:<18} down {}  up {}",
            paint.dim("Caps:"),
            cap(dl_cap),
            cap(ul_cap)
        );
        let sources: Vec<_> = ["trackers", "dht", "pex", "web_seeds"]
            .into_iter()
            .filter(|k| settings.get(*k) == Some(&Value::Bool(true)))
            .collect();
        println!(
            "{:<18} {}",
            paint.dim("Sources:"),
            if sources.is_empty() {
                paint.dim("none".to_owned())
            } else {
                Styled(None, sources.join(", "))
            }
        );
    }
    if let Some(error) = row["last_error"].as_str() {
        println!("{:<18} {}", paint.bold_red("Error:"), clean(error));
    }
    if let Some(error) = row["tracker_error"].as_str() {
        println!(
            "{:<18} {}",
            paint.bold_yellow("Tracker warning:"),
            clean(error)
        );
    }
    if let Some(error) = row["transfer"]["metadata_error"].as_str() {
        println!(
            "{:<18} {}",
            paint.bold_yellow("Metadata error:"),
            clean(error)
        );
    }
}
fn health_text(data: &Value, paint: Paint) {
    println!(
        "{:<26} {}",
        paint.dim("Version:"),
        paint.bold(data["version"].as_str().unwrap())
    );
    println!("{:<26} {}", paint.dim("PID:"), data["pid"]);
    println!("{:<26} {}", paint.dim("Running torrents:"), data["running"]);
    println!(
        "{:<26} {}",
        paint.dim("Web UI:"),
        match data["web_listen"].as_str() {
            Some(addr) => paint.cyan(format!("http://{addr}")),
            None => paint.dim("disabled".into()),
        }
    );
    if let Some(dir) = data["download_dir"].as_str() {
        println!("{:<26} {}", paint.dim("Downloads:"), paint.cyan(clean(dir)));
    }
    if let Some(dir) = data["state_dir"].as_str() {
        println!("{:<26} {}", paint.dim("State dir:"), paint.cyan(clean(dir)));
    }
    println!(
        "{:<26} {}",
        paint.dim("Admission:"),
        if data["admission_closed"] == true {
            paint.yellow("closed")
        } else {
            paint.green("open")
        }
    );
    println!(
        "{:<26} {}",
        paint.dim("Advertised port:"),
        data["advertised_port"]
    );
    for (label, key) in [
        ("Session download cap:", "download_limit"),
        ("Session upload cap:", "upload_limit"),
    ] {
        if let Some(rate) = data["bandwidth"][key].as_u64() {
            if rate == 0 {
                println!("{:<26} {}", paint.dim(label), paint.dim("unlimited"));
            } else {
                println!("{:<26} {}/s", paint.dim(label), human_bytes(rate));
            }
        }
    }
    if let Some(network) = data.get("network") {
        for (label, key) in [
            ("TCP listener:", "tcp_listen"),
            ("UDP listener:", "udp_listen"),
        ] {
            let value = match network[key].as_str() {
                Some(addr) => Styled(None, addr),
                None => paint.dim("not running"),
            };
            println!("{:<26} {value}", paint.dim(label));
        }
        for (label, key) in [("uTP:", "utp_enabled"), ("DHT:", "dht_enabled")] {
            println!(
                "{:<26} {}",
                paint.dim(label),
                if network[key] == true {
                    paint.green("enabled")
                } else {
                    paint.dim("disabled")
                }
            );
        }
        for (transport, key) in [("TCP", "inbound_tcp"), ("uTP", "inbound_utp")] {
            let inbound = &network[key];
            println!(
                "{:<26} {} ({} public)",
                paint.dim(format!("Inbound {transport} peers:")),
                inbound["active"],
                inbound["active_public"]
            );
            println!(
                "{:<26} {} ({} public)",
                paint.dim(format!("Inbound {transport} handshakes:")),
                inbound["total"],
                inbound["public_total"]
            );
            println!(
                "{:<26} {}",
                paint.dim(format!("Last public {transport}:")),
                match inbound["last_public_ago_secs"].as_u64() {
                    Some(seconds) => Styled(None, format!("{} ago", human_duration(seconds))),
                    None => paint.dim("none observed since startup".into()),
                }
            );
        }
    }
    let lsd = &data["network"]["lsd"];
    println!(
        "{:<26} {}",
        paint.dim("Local discovery:"),
        if lsd["enabled"] != true {
            paint.dim("disabled")
        } else if lsd["active"] == true {
            paint.green("listening")
        } else {
            paint.yellow("unavailable")
        }
    );
    if let Some(error) = lsd["last_error"].as_str() {
        println!(
            "{:<26} {}",
            paint.bold_red("Local discovery error:"),
            clean(error)
        );
    }
    let mapping = &data["port_mapping"];
    println!(
        "{:<26} {}",
        paint.dim("Port mapping:"),
        if mapping["enabled"] != true {
            paint.dim("disabled")
        } else if let Some(protocol) = mapping["protocol"].as_str() {
            paint.green(protocol)
        } else {
            paint.yellow("not established")
        }
    );
    if let Some(error) = mapping["last_error"].as_str() {
        println!(
            "{:<26} {}",
            paint.bold_red("Port mapping error:"),
            clean(error)
        );
    }
    let logging = &data["logging"];
    let log_status = if logging["file_enabled"] != true {
        paint.dim("disabled".to_owned())
    } else if logging["write_failed"] == true {
        paint.red(format!(
            "write failed ({} dropped)",
            logging["events_dropped"].as_u64().unwrap_or(0)
        ))
    } else if logging["events_dropped"].as_u64().unwrap_or(0) > 0 {
        paint.yellow(format!(
            "ok ({} dropped)",
            logging["events_dropped"].as_u64().unwrap_or(0)
        ))
    } else if let Some(path) = logging["path"].as_str() {
        Styled(
            None,
            format!("{} ({})", paint.green("ok"), paint.cyan(clean(path))),
        )
    } else {
        paint.green("ok".to_owned())
    };
    println!("{:<26} {log_status}", paint.dim("Debug log:"));
}

fn build_add_request(
    source: String,
    output: Option<PathBuf>,
    remote: bool,
    adopt_partial: bool,
    paused: bool,
    settings: Vec<String>,
) -> Result<Request, Error> {
    let output_dir = match output {
        Some(path) if path.is_absolute() => Some(path),
        Some(path) => Some(
            std::env::current_dir()
                .map_err(|e| Error::Usage(format!("cannot resolve output path: {e}")))?
                .join(path),
        ),
        None => None,
    };
    let (metainfo, magnet, url) = if source
        .get(..7)
        .is_some_and(|s| s.eq_ignore_ascii_case("magnet:"))
    {
        (None, Some(source), None)
    } else if source
        .get(..7)
        .is_some_and(|s| s.eq_ignore_ascii_case("http://"))
        || source
            .get(..8)
            .is_some_and(|s| s.eq_ignore_ascii_case("https://"))
    {
        (None, None, Some(source))
    } else {
        let mut bytes = Vec::new();
        let limit = spill::engine::profile::MAX_META as u64 + 1;
        if source == "-" {
            io::stdin()
                .take(limit)
                .read_to_end(&mut bytes)
                .map_err(|e| Error::Usage(format!("stdin: {e}")))?;
        } else {
            let file =
                std::fs::File::open(&source).map_err(|e| Error::Usage(format!("{source}: {e}")))?;
            file.take(limit)
                .read_to_end(&mut bytes)
                .map_err(|e| Error::Usage(format!("{source}: {e}")))?;
        }
        if bytes.len() > spill::engine::profile::MAX_META {
            return Err(Error::Usage("metainfo exceeds 512 MiB".into()));
        }
        (Some(bytes), None, None)
    };
    Ok(Request::Add {
        metainfo,
        magnet,
        url,
        output_dir,
        remote,
        adopt_partial,
        paused,
        settings: parse_values(settings)?,
    })
}

async fn resolve_ids(socket: &Path, ids: Vec<String>, all: bool) -> Result<Vec<String>, Error> {
    if !all {
        return Ok(ids);
    }
    let response = query(socket, &Request::List { summary: true }).await?;
    if response.code != 0 {
        return Err(Error::Remote(
            response.code,
            response.error.unwrap_or_default(),
        ));
    }
    Ok(response.data["torrents"]
        .as_array()
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .filter_map(|row| row["id"].as_str().map(str::to_owned))
        .collect())
}

async fn run_batch(
    socket: &Path,
    ids: Vec<String>,
    json: bool,
    err_paint: Paint,
    mut build: impl FnMut(String) -> Request,
    mut print_one: impl FnMut(&str, &Value),
) -> Result<(), Error> {
    let single = ids.len() == 1;
    let mut results = Vec::with_capacity(ids.len());
    let mut first_error = None;
    for id in ids {
        let response = query(socket, &build(id.clone())).await?;
        if response.code != 0 {
            let err = Error::Remote(response.code, response.error.unwrap_or_default());
            if single {
                return Err(err);
            }
            if json {
                eprintln!(
                    "{}",
                    serde_json::json!({"id": id, "error": err.to_string(), "code": err.code()})
                );
            } else {
                eprintln!("{} {id}: {err}", err_paint.bold_red("error:"));
            }
            if first_error.is_none() {
                first_error = Some(err);
            }
            continue;
        }
        if json {
            results.push(response.data);
        } else {
            print_one(&id, &response.data);
        }
    }
    if json {
        if single {
            if let Some(data) = results.into_iter().next() {
                println!("{data}");
            }
        } else {
            println!("{}", Value::Array(results));
        }
    }
    match first_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_add(
    socket: &Path,
    sources: Vec<String>,
    output: Option<PathBuf>,
    remote: bool,
    adopt_partial: bool,
    paused: bool,
    settings: Vec<String>,
    json: bool,
    paint: Paint,
    err_paint: Paint,
) -> Result<(), Error> {
    let single = sources.len() == 1;
    let mut results = Vec::with_capacity(sources.len());
    let mut first_error = None;
    for source in sources {
        let request = match build_add_request(
            source.clone(),
            output.clone(),
            remote,
            adopt_partial,
            paused,
            settings.clone(),
        ) {
            Ok(request) => request,
            Err(err) if single => return Err(err),
            Err(err) => {
                if json {
                    eprintln!(
                        "{}",
                        serde_json::json!({"source": source, "error": err.to_string(), "code": err.code()})
                    );
                } else {
                    eprintln!("{} {source}: {err}", err_paint.bold_red("error:"));
                }
                if first_error.is_none() {
                    first_error = Some(err);
                }
                continue;
            }
        };
        let response = query(socket, &request).await?;
        if response.code != 0 {
            let err = Error::Remote(response.code, response.error.unwrap_or_default());
            if single {
                return Err(err);
            }
            if json {
                eprintln!(
                    "{}",
                    serde_json::json!({"source": source, "error": err.to_string(), "code": err.code()})
                );
            } else {
                eprintln!("{} {source}: {err}", err_paint.bold_red("error:"));
            }
            if first_error.is_none() {
                first_error = Some(err);
            }
            continue;
        }
        if json {
            results.push(response.data);
        } else {
            println!("{}", paint.cyan(response.data["id"].as_str().unwrap_or("")));
        }
    }
    if json {
        if single {
            if let Some(data) = results.into_iter().next() {
                println!("{data}");
            }
        } else {
            println!("{}", Value::Array(results));
        }
    }
    match first_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

async fn wait_complete(socket: &Path, ids: &[String]) -> Result<Vec<Value>, Error> {
    loop {
        let mut snapshots = Vec::with_capacity(ids.len());
        let mut all_complete = true;
        for id in ids {
            let response = query(socket, &Request::Get { id: id.clone() }).await?;
            if response.code != 0 {
                return Err(Error::Remote(
                    response.code,
                    response.error.unwrap_or_default(),
                ));
            }
            if let Some(error) = response.data["last_error"].as_str() {
                return Err(Error::Remote(1, format!("{id}: {}", clean(error))));
            }
            if response.data["completed"] != true {
                all_complete = false;
            }
            snapshots.push(response.data);
        }
        if all_complete {
            return Ok(snapshots);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn run_wait(
    socket: &Path,
    ids: Vec<String>,
    timeout: Option<u64>,
    json: bool,
    paint: Paint,
) -> Result<(), Error> {
    let interrupted = crate::interrupt();
    tokio::pin!(interrupted);
    let snapshots = tokio::select! {
        _ = &mut interrupted => return Err(Error::Interrupted),
        result = async {
            match timeout {
                Some(secs) => tokio::time::timeout(
                    Duration::from_secs(secs),
                    wait_complete(socket, &ids),
                )
                .await
                .map_err(|_| Error::Remote(1, "timed out waiting for torrents to complete".into()))?,
                None => wait_complete(socket, &ids).await,
            }
        } => result?,
    };
    if json {
        if snapshots.len() == 1 {
            println!("{}", snapshots.into_iter().next().unwrap());
        } else {
            println!("{}", Value::Array(snapshots));
        }
    } else {
        for row in &snapshots {
            let id = row["id"].as_str().unwrap_or("");
            let name = clean(row["name"].as_str().unwrap_or("magnet"));
            println!(
                "{} {} ({name})",
                paint.bold_green("completed"),
                paint.cyan(id)
            );
        }
    }
    Ok(())
}

async fn run_logs(socket: &Path, follow: bool, json: bool, err_paint: Paint) -> Result<(), Error> {
    use std::io::Write;
    let interrupted = crate::interrupt();
    tokio::pin!(interrupted);
    let mut previous = String::new();
    loop {
        let response = query(socket, &Request::Logs).await?;
        if response.code != 0 {
            return Err(Error::Remote(
                response.code,
                response.error.unwrap_or_default(),
            ));
        }
        if json {
            println!("{}", response.data);
            if !follow {
                return Ok(());
            }
        } else if response.data["enabled"] != true {
            eprintln!(
                "{} File logging is disabled (set logging.file_enabled = true and restart).",
                err_paint.bold_yellow("warning:")
            );
            return Ok(());
        } else {
            let text = response.data["text"].as_str().unwrap_or("");
            if !follow {
                print!("{text}");
                let _ = io::stdout().flush();
                return Ok(());
            }
            let delta = if previous.is_empty() {
                text
            } else if let Some(rest) = text.strip_prefix(&previous) {
                rest
            } else {
                // Find the longest suffix of previous matching a prefix of text after rolling window shifts.
                let mut overlap = 0;
                for (index, _) in previous.char_indices() {
                    let suffix = &previous[index..];
                    if text.starts_with(suffix) {
                        overlap = suffix.len();
                        break;
                    }
                }
                &text[overlap..]
            };
            if !delta.is_empty() {
                print!("{delta}");
                let _ = io::stdout().flush();
            }
            previous.clear();
            previous.push_str(text);
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {},
            _ = &mut interrupted => return Err(Error::Interrupted),
        }
    }
}

async fn run_export(
    socket: &Path,
    id: String,
    output: Option<PathBuf>,
    json: bool,
    paint: Paint,
) -> Result<(), Error> {
    if let Some(path) = &output {
        crate::create::vacant(path).map_err(|e| Error::Remote(1, e.to_string()))?;
    }
    let response = query(socket, &Request::Export { id }).await?;
    if response.code != 0 {
        return Err(Error::Remote(
            response.code,
            response.error.unwrap_or_default(),
        ));
    }
    if output.is_none() && json {
        println!("{}", response.data);
        return Ok(());
    }
    use base64::Engine;
    let encoded = response.data["metainfo"].as_str().ok_or_else(|| {
        Error::Transport("invalid export response: missing metainfo".into(), None)
    })?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map_err(|e| Error::Transport(format!("invalid export response: {e}"), None))?;
    if let Some(path) = output {
        crate::create::publish(&path, &bytes).map_err(|e| Error::Remote(1, e.to_string()))?;
        let id = response.data["id"].as_str().unwrap_or("");
        if json {
            println!(
                "{}",
                serde_json::json!({
                    "id": id,
                    "output": path,
                })
            );
        } else {
            println!(
                "{} {} ({})",
                paint.bold_green("Exported"),
                paint.cyan(path.display()),
                paint.dim(id)
            );
        }
    } else {
        use std::io::Write;
        io::stdout()
            .write_all(&bytes)
            .map_err(|e| Error::Remote(1, e.to_string()))?;
    }
    Ok(())
}

pub async fn run(
    command: Operation,
    socket: Option<PathBuf>,
    json: bool,
    color: ColorChoice,
) -> Result<(), Error> {
    let paint = Paint::stdout(color);
    let err_paint = Paint::stderr(color);
    let socket = socket
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(config::client_socket);
    match command {
        Operation::Add {
            sources,
            output,
            remote,
            adopt_partial,
            paused,
            settings,
        } => {
            return run_add(
                &socket,
                sources,
                output,
                remote,
                adopt_partial,
                paused,
                settings,
                json,
                paint,
                err_paint,
            )
            .await;
        }
        Operation::Pause { ids, all } => {
            let ids = resolve_ids(&socket, ids, all).await?;
            return run_batch(
                &socket,
                ids,
                json,
                err_paint,
                |id| Request::Pause { id },
                |_, data| {
                    println!(
                        "{} {}",
                        paint.yellow("paused"),
                        paint.cyan(data["id"].as_str().unwrap_or(""))
                    )
                },
            )
            .await;
        }
        Operation::Resume { ids, all } => {
            let ids = resolve_ids(&socket, ids, all).await?;
            return run_batch(
                &socket,
                ids,
                json,
                err_paint,
                |id| Request::Resume { id },
                |_, data| {
                    println!(
                        "{} {}",
                        paint.green("resumed"),
                        paint.cyan(data["id"].as_str().unwrap_or(""))
                    )
                },
            )
            .await;
        }
        Operation::Recheck { ids } => {
            return run_batch(
                &socket,
                ids,
                json,
                err_paint,
                |id| Request::Recheck { id },
                |_, data| {
                    println!(
                        "{} {}",
                        paint.yellow("rechecking"),
                        paint.cyan(data["id"].as_str().unwrap_or(""))
                    )
                },
            )
            .await;
        }
        Operation::Reannounce { ids, all } => {
            let ids = resolve_ids(&socket, ids, all).await?;
            return run_batch(
                &socket,
                ids,
                json,
                err_paint,
                |id| Request::Reannounce { id },
                |id, _| println!("{} {}", paint.green("reannounced"), paint.cyan(id)),
            )
            .await;
        }
        Operation::Remove {
            ids,
            delete_payload,
        } => {
            return run_batch(
                &socket,
                ids,
                json,
                err_paint,
                |id| Request::Remove { id, delete_payload },
                |_, data| {
                    let id = paint.cyan(data["removed"].as_str().unwrap_or(""));
                    if data["delete_payload"] == true {
                        if data["deleted_payload"] == true {
                            println!(
                                "{} {id} {}",
                                paint.yellow("removed"),
                                paint.dim("(payload deleted)")
                            );
                        } else {
                            println!(
                                "{} {id} {}",
                                paint.yellow("removed"),
                                paint.dim("(adopted files kept)")
                            );
                        }
                    } else {
                        println!("{} {id}", paint.yellow("removed"));
                    }
                },
            )
            .await;
        }
        Operation::Wait { ids, timeout } => {
            return run_wait(&socket, ids, timeout, json, paint).await;
        }
        Operation::Export { id, output } => {
            return run_export(&socket, id, output, json, paint).await;
        }
        Operation::Logs { follow } => {
            return run_logs(&socket, follow, json, err_paint).await;
        }
        _ => {}
    }

    let watch = matches!(command, Operation::List { watch: true });
    let kind = match &command {
        Operation::Get { .. } => "get",
        Operation::Set { .. } => "set",
        Operation::List { .. } => "list",
        Operation::Status => "status",
        Operation::Files { .. } => "files",
        Operation::AddPeers { .. } => "add-peers",
        Operation::Health => "health",
        Operation::SetBandwidth { .. } => "set-bandwidth",
        Operation::ExportCatalog { .. } => "export-catalog",
        Operation::Subscribe { .. } => "subscribe",
        Operation::Subscriptions => "subscriptions",
        Operation::PauseSubscription { .. } => "pause-subscription",
        Operation::ResumeSubscription { .. } => "resume-subscription",
        Operation::RefreshSubscription { .. } => "refresh-subscription",
        Operation::Unsubscribe { .. } => "unsubscribe",
        Operation::Publish { .. } => "publish",
        Operation::Publications => "publications",
        Operation::Unpublish { .. } => "unpublish",
        Operation::Shutdown => "shutdown",
        _ => unreachable!("batch/streaming ops handled above"),
    };
    let request = match command {
        Operation::Get { id } => Request::Get { id },
        Operation::Set { id, values } => Request::Set {
            id,
            values: parse_values(values)?,
        },
        Operation::List { .. } => Request::List { summary: !json },
        Operation::Status => Request::Status { summary: !json },
        Operation::Files { id } => Request::Files { id },
        Operation::AddPeers { id, peers } => Request::AddPeers { id, peers },
        Operation::Health => Request::Health,
        Operation::SetBandwidth { download, upload } => Request::SetBandwidth {
            download_limit: download,
            upload_limit: upload,
        },
        Operation::ExportCatalog { path } => Request::ExportCatalog { path },
        Operation::Subscribe {
            uri,
            output,
            remote,
            retention,
            poll_interval,
            paused,
            settings,
        } => {
            let output_dir = output
                .map(|dir| crate::resolve_path(&dir))
                .transpose()
                .map_err(|e| Error::Usage(e.to_string()))?;
            Request::Subscribe {
                uri,
                output_dir,
                remote,
                retention: Some(retention),
                poll_interval_secs: poll_interval,
                paused,
                settings: parse_values(settings)?,
            }
        }
        Operation::Subscriptions => Request::Subscriptions,
        Operation::PauseSubscription { id } => Request::PauseSubscription { id },
        Operation::ResumeSubscription { id } => Request::ResumeSubscription { id },
        Operation::RefreshSubscription { id } => Request::RefreshSubscription { id },
        Operation::Unsubscribe {
            id,
            remove_torrent,
            delete_payload,
        } => Request::Unsubscribe {
            id,
            remove_torrent,
            delete_payload,
        },
        Operation::Publish {
            torrent_id,
            update,
            salt,
            name,
            key_file,
            seq,
            republish_interval,
        } => {
            let key_file = key_file
                .map(|path| crate::resolve_path(&path))
                .transpose()
                .map_err(|e| Error::Usage(e.to_string()))?;
            Request::Publish {
                torrent_id,
                update,
                salt,
                name,
                key_file,
                seq,
                republish_interval_secs: republish_interval,
            }
        }
        Operation::Publications => Request::Publications,
        Operation::Unpublish { id, delete_key } => Request::Unpublish { id, delete_key },
        Operation::Shutdown => Request::Shutdown,
        _ => unreachable!("batch/streaming ops handled above"),
    };

    let interrupted = crate::interrupt();
    tokio::pin!(interrupted);
    loop {
        let response = query(&socket, &request).await?;
        if response.code != 0 {
            return Err(Error::Remote(
                response.code,
                response.error.unwrap_or_default(),
            ));
        }
        if watch && !json && io::stdout().is_terminal() {
            print!("\x1b[2J\x1b[H");
        }
        if json {
            println!("{}", response.data);
        } else {
            match kind {
                "get" => get_text(&response.data, paint),
                "list" => list_text(
                    response.data["torrents"]
                        .as_array()
                        .map_or(&[], Vec::as_slice),
                    paint,
                ),
                "status" => {
                    health_text(&response.data["health"], paint);
                    println!();
                    list_text(
                        response.data["torrents"]
                            .as_array()
                            .map_or(&[], Vec::as_slice),
                        paint,
                    );
                }
                "files" => files_text(
                    response.data["files"].as_array().map_or(&[], Vec::as_slice),
                    paint,
                ),
                "add-peers" => {
                    println!(
                        "{} {} peer(s) for {}",
                        paint.bold_green("Queued"),
                        response.data["queued"].as_u64().unwrap_or(0),
                        paint.cyan(response.data["id"].as_str().unwrap_or(""))
                    );
                }
                "health" => health_text(&response.data, paint),
                "set" | "set-bandwidth" => {
                    if let Some(settings) = response.data.as_object() {
                        for (key, value) in settings {
                            println!("{}={}", paint.cyan(key), value);
                        }
                    }
                }
                "export-catalog" => {
                    println!(
                        "{} {}",
                        paint.bold_green("exported catalog to"),
                        paint.cyan(response.data["path"].as_str().unwrap_or(""))
                    );
                }
                "subscribe" => {
                    println!(
                        "{} {}",
                        paint.bold_green("subscribed"),
                        paint.cyan(response.data["target"].as_str().unwrap_or(""))
                    );
                }
                "subscriptions" => subscriptions_text(
                    response.data["subscriptions"]
                        .as_array()
                        .map_or(&[], Vec::as_slice),
                    paint,
                ),
                "pause-subscription" => {
                    println!(
                        "{} {}",
                        paint.yellow("paused subscription"),
                        paint.cyan(response.data["target"].as_str().unwrap_or(""))
                    );
                }
                "resume-subscription" => {
                    println!(
                        "{} {}",
                        paint.green("resumed subscription"),
                        paint.cyan(response.data["target"].as_str().unwrap_or(""))
                    );
                }
                "refresh-subscription" => {
                    let target = paint.cyan(response.data["target"].as_str().unwrap_or(""));
                    if let Some(seq) = response.data["seq"].as_i64() {
                        println!(
                            "{} {target} {}",
                            paint.green("refreshed subscription"),
                            paint.dim(format!("(seq {seq})"))
                        );
                    } else {
                        println!("{} {target}", paint.green("refreshed subscription"));
                    }
                }
                "unsubscribe" => {
                    let target = paint.cyan(response.data["unsubscribed"].as_str().unwrap_or(""));
                    if response.data["removed_torrent"].is_string() {
                        if response.data["deleted_payload"] == true {
                            println!(
                                "{} {target} {}",
                                paint.yellow("unsubscribed"),
                                paint.dim("(torrent and payload deleted)")
                            );
                        } else {
                            println!(
                                "{} {target} {}",
                                paint.yellow("unsubscribed"),
                                paint.dim("(torrent removed)")
                            );
                        }
                    } else {
                        println!("{} {target}", paint.yellow("unsubscribed"));
                    }
                }
                "publish" => {
                    let uri = response.data["uri"].as_str().unwrap_or("");
                    let seq = response.data["seq"].as_i64().unwrap_or(0);
                    let nodes = response.data["last_stored_nodes"].as_u64().unwrap_or(0);
                    println!(
                        "{} {} {}",
                        paint.bold_green("published"),
                        paint.cyan(uri),
                        paint.dim(format!("(seq {seq}, {nodes} node(s))"))
                    );
                }
                "publications" => publications_text(
                    response.data["publications"]
                        .as_array()
                        .map_or(&[], Vec::as_slice),
                    paint,
                ),
                "unpublish" => {
                    let target = paint.cyan(response.data["unpublished"].as_str().unwrap_or(""));
                    if response.data["deleted_key"] == true {
                        println!(
                            "{} {target} {}",
                            paint.yellow("unpublished"),
                            paint.dim("(key deleted)")
                        );
                    } else {
                        println!("{} {target}", paint.yellow("unpublished"));
                    }
                }
                "shutdown" => println!("{}", paint.yellow("daemon stopping")),
                _ => println!("{}", serde_json::to_string_pretty(&response.data).unwrap()),
            }
        }
        if !watch {
            return Ok(());
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {},
            _ = &mut interrupted => return Err(Error::Interrupted),
        }
    }
}
