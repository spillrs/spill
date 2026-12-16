//! One-shot standalone torrent download without starting or configuring a daemon.
use spill::engine::{
    Destination, DhtOptions, Limits, NetworkOptions, RunPolicy, TorrentOptions, TorrentSource,
    session::port_map::Gateway,
};
use std::{
    io::{self, IsTerminal, Read, Write},
    net::{Ipv6Addr, SocketAddr},
    path::PathBuf,
    time::Instant,
};

#[derive(clap::Args)]
pub struct Arguments {
    /// Local .torrent file (or - for stdin), magnet link, or HTTP(S) torrent URL.
    source: String,
    /// Directory to save downloaded files (created if missing; defaults to current directory).
    #[arg(short, long, value_name = "DIR", default_value = ".")]
    output: PathBuf,
    /// Adopt an existing partial directory in place, verifying matching pieces and downloading missing ones.
    #[arg(long)]
    adopt_partial: bool,
    /// Allow connecting to peers or trackers on private/loopback networks and enable LSD.
    #[arg(long)]
    allow_local_network: bool,
    /// Disable automatic NAT-PMP / UPnP port mapping.
    #[arg(long)]
    no_port_mapping: bool,
}

pub async fn run(
    args: &Arguments,
    json: bool,
    color: clap::ColorChoice,
    no_progress: bool,
) -> io::Result<()> {
    let started = Instant::now();
    let source = load_source(&args.source, args.allow_local_network).await?;
    let output_dir = crate::resolve_path(&crate::config::expand_tilde(&args.output)?)?;
    tokio::fs::create_dir_all(&output_dir).await?;
    let session = crate::supervisor::bind_session(
        NetworkOptions {
            listen: SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)),
            dht: Some(DhtOptions::default()),
            allow_local_network: args.allow_local_network,
            lsd: args.allow_local_network,
            port_mapping: (!args.no_port_mapping).then_some(Gateway::Discover),
            ..Default::default()
        },
        Limits::default(),
        true,
    )
    .await?;
    let destination = if args.adopt_partial {
        Destination::AdoptPartial(output_dir.clone())
    } else {
        Destination::Open(output_dir.clone())
    };
    let mut options = TorrentOptions::new(source, destination);
    options.run = RunPolicy::UntilComplete;
    let mut torrent = match session.admit(options) {
        Ok(handle) => handle,
        Err(error) => {
            let _ = session.shutdown().await;
            return Err(error);
        }
    };
    let info_hash = torrent.info_hash().to_string();
    let interactive = !json && !no_progress && io::stderr().is_terminal();
    let err_paint = crate::cli::Paint::stderr(color);
    let interrupted = crate::interrupt();
    tokio::pin!(interrupted);
    let mut cancelled = false;
    loop {
        tokio::select! {
            changed = torrent.changed() => {
                let p = torrent.snapshot().progress;
                if interactive {
                    render_progress(&p, err_paint);
                }
                if !changed || p.completed {
                    break;
                }
            }
            signal = &mut interrupted => {
                signal?;
                cancelled = true;
                let _ = torrent.stop().await;
                break;
            }
        }
    }
    if interactive {
        let _ = writeln!(io::stderr());
    }
    let outcome = torrent.outcome().await;
    let final_progress = torrent.snapshot().progress;
    let shutdown = session.shutdown().await;
    if cancelled {
        shutdown?;
        return Err(io::Error::from(io::ErrorKind::Interrupted));
    }
    outcome.require_complete().and(shutdown)?;
    if json {
        println!(
            "{}",
            serde_json::json!({
                "info_hash": info_hash,
                "output_dir": output_dir,
                "verified_bytes": final_progress.wanted_verified_bytes,
                "wanted_bytes": final_progress.wanted_bytes,
                "completed": true,
            })
        );
    } else {
        let paint = crate::cli::Paint::stdout(color);
        println!(
            "{} {} ({}) to {} {}",
            paint.bold_green("Downloaded"),
            paint.cyan(info_hash),
            crate::cli::human_bytes(final_progress.wanted_verified_bytes),
            paint.cyan(output_dir.display()),
            paint.dim(format!(
                "in {}",
                crate::cli::human_elapsed(started.elapsed())
            ))
        );
    }
    Ok(())
}

async fn load_source(source: &str, allow_local_network: bool) -> io::Result<TorrentSource> {
    if source
        .get(..7)
        .is_some_and(|s| s.eq_ignore_ascii_case("magnet:"))
    {
        return TorrentSource::from_magnet(source);
    }
    let bytes = if source
        .get(..7)
        .is_some_and(|s| s.eq_ignore_ascii_case("http://"))
        || source
            .get(..8)
            .is_some_and(|s| s.eq_ignore_ascii_case("https://"))
    {
        crate::metainfo_url::fetch(source, allow_local_network).await?
    } else {
        let mut bytes = Vec::new();
        let limit = spill::engine::profile::MAX_META as u64 + 1;
        if source == "-" {
            io::stdin().take(limit).read_to_end(&mut bytes)?;
        } else {
            std::fs::File::open(source)?
                .take(limit)
                .read_to_end(&mut bytes)?;
        }
        if bytes.len() > spill::engine::profile::MAX_META {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "metainfo exceeds 16 MiB",
            ));
        }
        bytes
    };
    TorrentSource::from_metainfo_bytes(&bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))
}

fn phase_label(phase: spill::engine::TorrentPhase) -> &'static str {
    use spill::engine::TorrentPhase;
    match phase {
        TorrentPhase::Starting => "starting",
        TorrentPhase::ResolvingMetadata => "metadata",
        TorrentPhase::PreparingDestination | TorrentPhase::Recovering => "recovering",
        TorrentPhase::Checking => "checking",
        TorrentPhase::Downloading => "downloading",
        TorrentPhase::Seeding => "seeding",
        TorrentPhase::Stopping | TorrentPhase::Stopped => "stopping",
    }
}

fn render_progress(p: &spill::engine::TorrentProgress, paint: crate::cli::Paint) {
    let mut stderr = io::stderr().lock();
    let label = phase_label(p.phase);
    if p.metadata_ready && p.wanted_bytes > 0 {
        let pct = if p.completed {
            100.0
        } else {
            (100.0 * p.wanted_verified_bytes as f64 / p.wanted_bytes as f64).min(99.9)
        };
        let remaining = p.wanted_bytes.saturating_sub(p.wanted_verified_bytes);
        let eta = if p.completed || remaining == 0 || p.download_bytes_per_second <= 0.0 {
            paint.dim("eta -".to_owned())
        } else {
            let secs = (remaining as f64 / p.download_bytes_per_second).round() as u64;
            paint.dim(format!("eta {}", crate::cli::human_duration(secs)))
        };
        let _ = write!(
            stderr,
            "\r\x1b[2K{}  {} / {} ({pct:.1}%)  {}  peers {}  {eta}",
            paint.state(label),
            crate::cli::human_bytes(p.wanted_verified_bytes),
            crate::cli::human_bytes(p.wanted_bytes),
            paint.cyan(format!(
                "{}/s",
                crate::cli::human_bytes(p.download_bytes_per_second.round() as u64)
            )),
            p.active_peers,
        );
    } else {
        let _ = write!(
            stderr,
            "\r\x1b[2K{}  {}  peers {}",
            paint.state(label),
            paint.dim("awaiting metadata"),
            p.active_peers
        );
    }
    let _ = stderr.flush();
}
