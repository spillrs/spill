//! Watch-directory ingestion for `.torrent` files.
//! Runs on the daemon's control dispatcher without touching engine invariants.
use crate::control::{Control, Request};
use std::{
    collections::HashMap,
    ffi::OsString,
    io,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};
use tokio::sync::watch;

const SCAN_INTERVAL: Duration = Duration::from_secs(1);

type Fingerprint = (u64, Option<SystemTime>);

struct Candidate {
    path: PathBuf,
    len: u64,
    modified: Option<SystemTime>,
}

pub async fn run(dir: PathBuf, control: Control, mut stop: watch::Receiver<bool>) {
    let mut invalid_seen: HashMap<PathBuf, Fingerprint> = HashMap::new();
    let mut tick = tokio::time::interval(SCAN_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            _ = tick.tick() => {
                if *stop.borrow() {
                    break;
                }
                scan_once(&dir, &control, &mut invalid_seen, &stop).await;
            }
        }
    }
}

async fn scan_once(
    dir: &Path,
    control: &Control,
    invalid_seen: &mut HashMap<PathBuf, Fingerprint>,
    stop: &watch::Receiver<bool>,
) {
    let scan_dir = dir.to_path_buf();
    let candidates = match tokio::task::spawn_blocking(move || list_candidates(&scan_dir)).await {
        Ok(Ok(candidates)) => candidates,
        Ok(Err(error)) => {
            tracing::warn!(watch_dir = %dir.display(), %error, "watch_dir_scan_failed");
            return;
        }
        Err(error) => {
            tracing::warn!(watch_dir = %dir.display(), %error, "watch_dir_scan_panicked");
            return;
        }
    };
    invalid_seen.retain(|path, _| candidates.iter().any(|c| &c.path == path));
    for candidate in candidates {
        if *stop.borrow() {
            break;
        }
        if candidate.len > spill::engine::profile::MAX_META as u64 {
            tracing::warn!(
                file = %candidate.path.display(),
                size = candidate.len,
                "watch_dir_file_too_large"
            );
            mark_file_async(candidate.path, "failed").await;
            continue;
        }
        let read_path = candidate.path.clone();
        let bytes = match tokio::task::spawn_blocking(move || read_regular(&read_path)).await {
            Ok(Ok(Some(bytes))) => bytes,
            Ok(Ok(None)) => continue,
            Ok(Err(error)) => {
                tracing::warn!(file = %candidate.path.display(), %error, "watch_dir_read_failed");
                continue;
            }
            Err(error) => {
                tracing::warn!(file = %candidate.path.display(), %error, "watch_dir_read_panicked");
                continue;
            }
        };
        let reply = control
            .handle(Request::Add {
                metainfo: Some(bytes),
                magnet: None,
                url: None,
                output_dir: None,
                remote: false,
                adopt_partial: false,
                paused: false,
                settings: serde_json::Map::new(),
            })
            .await;
        match reply.code {
            0 => {
                invalid_seen.remove(&candidate.path);
                let id = reply.data["id"].as_str().unwrap_or("");
                tracing::info!(file = %candidate.path.display(), torrent_id = id, "watch_dir_added");
                mark_file_async(candidate.path, "added").await;
            }
            2 if reply.error.as_deref() == Some("torrent already exists") => {
                invalid_seen.remove(&candidate.path);
                tracing::info!(file = %candidate.path.display(), "watch_dir_duplicate");
                mark_file_async(candidate.path, "added").await;
            }
            2 => {
                let fp = (candidate.len, candidate.modified);
                if invalid_seen.get(&candidate.path) == Some(&fp) {
                    invalid_seen.remove(&candidate.path);
                    tracing::warn!(
                        file = %candidate.path.display(),
                        error = reply.error.as_deref().unwrap_or("invalid metainfo"),
                        "watch_dir_failed"
                    );
                    mark_file_async(candidate.path, "failed").await;
                } else {
                    invalid_seen.insert(candidate.path, fp);
                }
            }
            _ => {
                tracing::warn!(
                    file = %candidate.path.display(),
                    code = reply.code,
                    error = reply.error.as_deref().unwrap_or("add failed"),
                    "watch_dir_transient_error"
                );
            }
        }
    }
}

fn list_candidates(dir: &Path) -> io::Result<Vec<Candidate>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = match entry {
            Ok(entry) => entry,
            Err(_) => continue,
        };
        // DirEntry::file_type does not follow symlinks; skip symlinks and directories.
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if !kind.is_file() {
            continue;
        }
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if name_str.starts_with('.') {
            continue;
        }
        let path = entry.path();
        if !path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("torrent"))
        {
            continue;
        }
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.file_type().is_file() {
            continue;
        }
        out.push(Candidate {
            path,
            len: meta.len(),
            modified: meta.modified().ok(),
        });
    }
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(out)
}

fn read_regular(path: &Path) -> io::Result<Option<Vec<u8>>> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if !meta.file_type().is_file() {
        return Ok(None);
    }
    match std::fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

async fn mark_file_async(path: PathBuf, suffix: &'static str) {
    let file_path = path.clone();
    match tokio::task::spawn_blocking(move || mark_file(&path, suffix)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::warn!(file = %file_path.display(), suffix, %error, "watch_dir_mark_failed");
        }
        Err(error) => {
            tracing::warn!(file = %file_path.display(), suffix, %error, "watch_dir_mark_panicked");
        }
    }
}

fn mark_file(path: &Path, suffix: &str) -> io::Result<()> {
    for attempt in 0u32..1000 {
        let mut target = OsString::from(path.as_os_str());
        target.push(".");
        target.push(suffix);
        if attempt > 0 {
            target.push(format!(".{attempt}"));
        }
        let target = PathBuf::from(target);
        match std::fs::hard_link(path, &target) {
            Ok(()) => return std::fs::remove_file(path),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(_) => {
                if std::fs::symlink_metadata(&target).is_ok() {
                    continue;
                }
                return std::fs::rename(path, &target);
            }
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not allocate destination name in watch_dir",
    ))
}
