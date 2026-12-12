//! Watch-directory ingestion for `.torrent` files.
//! Runs on the daemon's control dispatcher without touching engine invariants.
use crate::control::{Control, Request};
use rustix::fs::{Mode, OFlags, RenameFlags, openat, renameat_with};
use std::{
    collections::HashMap,
    ffi::OsString,
    fs::File,
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};
use tokio::sync::watch;

const SCAN_INTERVAL: Duration = Duration::from_secs(1);
const CLAIM_MARKER: &str = ".spill-claim";
const MAX_NAME_BYTES: usize = 255;

type Fingerprint = (u64, u64, u64, Option<SystemTime>);

#[derive(PartialEq, Eq)]
enum Candidate {
    Claimed {
        claim_name: OsString,
        original_name: OsString,
    },
    Fresh(OsString),
}

enum Claimed {
    Skipped,
    TooLarge {
        claim_name: OsString,
        size: u64,
    },
    Ready {
        claim_name: OsString,
        bytes: Vec<u8>,
    },
}

enum Probe {
    Skipped,
    Defer(Fingerprint),
    Claim,
}

pub async fn run(dir: PathBuf, control: Control, mut stop: watch::Receiver<bool>) {
    let mut invalid_seen: HashMap<OsString, Fingerprint> = HashMap::new();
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
    invalid_seen: &mut HashMap<OsString, Fingerprint>,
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
    invalid_seen.retain(|name, _| {
        candidates
            .iter()
            .any(|candidate| matches!(candidate, Candidate::Fresh(fresh) if fresh == name))
    });
    for candidate in candidates {
        if *stop.borrow() {
            break;
        }
        let (name, claimed) = match candidate {
            Candidate::Claimed {
                claim_name,
                original_name,
            } => {
                let read_dir = dir.to_path_buf();
                let read_claim = claim_name.clone();
                let claimed = match tokio::task::spawn_blocking(move || {
                    read_existing_claim(&read_dir, read_claim)
                })
                .await
                {
                    Ok(Ok(claimed)) => claimed,
                    Ok(Err(error)) => {
                        tracing::warn!(file = %dir.join(&claim_name).display(), %error, "watch_dir_claim_read_failed");
                        continue;
                    }
                    Err(error) => {
                        tracing::warn!(file = %dir.join(&claim_name).display(), %error, "watch_dir_claim_read_panicked");
                        continue;
                    }
                };
                (original_name, claimed)
            }
            Candidate::Fresh(name) => {
                let prev_invalid = invalid_seen.get(&name).copied();
                let probe_dir = dir.to_path_buf();
                let probe_name = name.clone();
                let probe = match tokio::task::spawn_blocking(move || {
                    probe_candidate(&probe_dir, &probe_name, prev_invalid)
                })
                .await
                {
                    Ok(Ok(probe)) => probe,
                    Ok(Err(error)) => {
                        tracing::warn!(file = %dir.join(&name).display(), %error, "watch_dir_read_failed");
                        continue;
                    }
                    Err(error) => {
                        tracing::warn!(file = %dir.join(&name).display(), %error, "watch_dir_read_panicked");
                        continue;
                    }
                };
                match probe {
                    Probe::Skipped => continue,
                    Probe::Defer(fp) => {
                        invalid_seen.insert(name, fp);
                        continue;
                    }
                    Probe::Claim => {}
                }

                // Claim the directory entry atomically before reading and ingesting it so a
                // concurrent replacement at the original name is never marked by this cycle.
                let claim_dir = dir.to_path_buf();
                let claim_name = name.clone();
                let claimed = match tokio::task::spawn_blocking(move || {
                    claim_and_read(&claim_dir, &claim_name)
                })
                .await
                {
                    Ok(Ok(claimed)) => claimed,
                    Ok(Err(error)) => {
                        tracing::warn!(file = %dir.join(&name).display(), %error, "watch_dir_claim_failed");
                        continue;
                    }
                    Err(error) => {
                        tracing::warn!(file = %dir.join(&name).display(), %error, "watch_dir_claim_panicked");
                        continue;
                    }
                };
                (name, claimed)
            }
        };
        let (claim_name, bytes) = match claimed {
            Claimed::Skipped => continue,
            Claimed::TooLarge { claim_name, size } => {
                invalid_seen.remove(&name);
                tracing::warn!(
                    file = %dir.join(&name).display(),
                    size,
                    "watch_dir_file_too_large"
                );
                finalize_claim(dir, &name, claim_name, "failed").await;
                continue;
            }
            Claimed::Ready { claim_name, bytes } => (claim_name, bytes),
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
                invalid_seen.remove(&name);
                let id = reply.data["id"].as_str().unwrap_or("");
                tracing::info!(file = %dir.join(&name).display(), torrent_id = id, "watch_dir_added");
                finalize_claim(dir, &name, claim_name, "added").await;
            }
            2 if reply.error.as_deref() == Some("torrent already exists") => {
                invalid_seen.remove(&name);
                tracing::info!(file = %dir.join(&name).display(), "watch_dir_duplicate");
                finalize_claim(dir, &name, claim_name, "added").await;
            }
            2 => {
                invalid_seen.remove(&name);
                tracing::warn!(
                    file = %dir.join(&name).display(),
                    error = reply.error.as_deref().unwrap_or("invalid metainfo"),
                    "watch_dir_failed"
                );
                finalize_claim(dir, &name, claim_name, "failed").await;
            }
            _ => {
                tracing::warn!(
                    file = %dir.join(&name).display(),
                    code = reply.code,
                    error = reply.error.as_deref().unwrap_or("add failed"),
                    "watch_dir_transient_error"
                );
                // Try restoring the original name without overwriting any replacement;
                // if a replacement already exists, the claim remains and retries next scan.
                restore_claim(dir, &name, claim_name).await;
            }
        }
    }
}

fn is_torrent_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && Path::new(name)
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("torrent"))
}

fn parse_claim_name(name: &str) -> Option<OsString> {
    let rest = name.strip_prefix('.')?;
    if let Some(original) = rest.strip_suffix(CLAIM_MARKER) {
        return is_torrent_name(original).then(|| OsString::from(original));
    }
    let (original, suffix) = rest.rsplit_once(CLAIM_MARKER)?;
    let digits = suffix.strip_prefix('.')?;
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) && is_torrent_name(original)
    {
        return Some(OsString::from(original));
    }
    None
}

fn list_candidates(dir: &Path) -> io::Result<Vec<Candidate>> {
    let mut claimed = Vec::new();
    let mut fresh = Vec::new();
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
        if let Some(original_name) = parse_claim_name(name_str) {
            claimed.push((name, original_name));
            continue;
        }
        if is_torrent_name(name_str) {
            fresh.push(name);
        }
    }
    claimed.sort_by(|a, b| a.0.cmp(&b.0));
    fresh.sort();
    Ok(claimed
        .into_iter()
        .map(|(claim_name, original_name)| Candidate::Claimed {
            claim_name,
            original_name,
        })
        .chain(fresh.into_iter().map(Candidate::Fresh))
        .collect())
}

fn open_dir(dir: &Path) -> io::Result<File> {
    let file = File::open(dir)?;
    if !file.metadata()?.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "watch_dir is not a directory",
        ));
    }
    Ok(file)
}

fn read_bounded_nofollow(
    dir: &File,
    name: &OsString,
) -> io::Result<Option<(Fingerprint, Vec<u8>)>> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    let file: File = match openat(dir, name, flags, Mode::empty()) {
        Ok(fd) => fd.into(),
        Err(rustix::io::Errno::NOENT | rustix::io::Errno::LOOP) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Ok(None);
    }
    let fp = (meta.dev(), meta.ino(), meta.len(), meta.modified().ok());
    let limit = spill::engine::profile::MAX_META as u64 + 1;
    let mut bytes = Vec::with_capacity(meta.len().min(limit) as usize);
    file.take(limit).read_to_end(&mut bytes)?;
    Ok(Some((fp, bytes)))
}

fn probe_candidate(
    dir: &Path,
    name: &OsString,
    prev_invalid: Option<Fingerprint>,
) -> io::Result<Probe> {
    let dir_fd = open_dir(dir)?;
    let Some((fp, bytes)) = read_bounded_nofollow(&dir_fd, name)? else {
        return Ok(Probe::Skipped);
    };
    if bytes.len() > spill::engine::profile::MAX_META {
        return Ok(Probe::Claim);
    }
    if spill::engine::parse_owned(&bytes).is_ok() {
        return Ok(Probe::Claim);
    }
    if prev_invalid == Some(fp) {
        Ok(Probe::Claim)
    } else {
        Ok(Probe::Defer(fp))
    }
}

fn read_existing_claim(dir: &Path, claim_name: OsString) -> io::Result<Claimed> {
    let dir_fd = open_dir(dir)?;
    match read_bounded_nofollow(&dir_fd, &claim_name)? {
        Some(((_, _, len, _), bytes)) => {
            if bytes.len() > spill::engine::profile::MAX_META {
                Ok(Claimed::TooLarge {
                    claim_name,
                    size: len.max(bytes.len() as u64),
                })
            } else {
                Ok(Claimed::Ready { claim_name, bytes })
            }
        }
        None => Ok(Claimed::Skipped),
    }
}

fn claim_and_read(dir: &Path, name: &OsString) -> io::Result<Claimed> {
    let dir_fd = open_dir(dir)?;
    let Some(claim_name) = claim_entry(&dir_fd, name)? else {
        return Ok(Claimed::Skipped);
    };
    match read_bounded_nofollow(&dir_fd, &claim_name) {
        Ok(Some(((_, _, len, _), bytes))) => {
            if bytes.len() > spill::engine::profile::MAX_META {
                Ok(Claimed::TooLarge {
                    claim_name,
                    size: len.max(bytes.len() as u64),
                })
            } else {
                Ok(Claimed::Ready { claim_name, bytes })
            }
        }
        Ok(None) => {
            // Entry was swapped to a non-regular file or symlink right before claiming;
            // restore it without modifying or ingesting it.
            let _ = renameat_with(&dir_fd, &claim_name, &dir_fd, name, RenameFlags::NOREPLACE);
            Ok(Claimed::Skipped)
        }
        Err(error) => {
            let _ = renameat_with(&dir_fd, &claim_name, &dir_fd, name, RenameFlags::NOREPLACE);
            Err(error)
        }
    }
}

fn bounded_name(prefix: &str, original: &OsString, suffix: &str) -> OsString {
    let Some(text) = original.to_str() else {
        let mut target = OsString::from(prefix);
        target.push(original);
        target.push(suffix);
        return target;
    };
    let available = MAX_NAME_BYTES.saturating_sub(prefix.len() + suffix.len());
    if text.len() <= available {
        return OsString::from(format!("{prefix}{text}{suffix}"));
    }
    if let Some(dot) = text.rfind('.')
        && dot > 0
    {
        let (stem, ext) = text.split_at(dot);
        if ext.len() < available {
            let cut = stem.floor_char_boundary(available - ext.len());
            if cut > 0 {
                return OsString::from(format!("{prefix}{}{ext}{suffix}", &stem[..cut]));
            }
        }
    }
    let cut = text.floor_char_boundary(available);
    OsString::from(format!("{prefix}{}{suffix}", &text[..cut]))
}

fn claim_entry(dir: &File, name: &OsString) -> io::Result<Option<OsString>> {
    for attempt in 0u32..1000 {
        let suffix = if attempt == 0 {
            CLAIM_MARKER.to_owned()
        } else {
            format!("{CLAIM_MARKER}.{attempt}")
        };
        let target = bounded_name(".", name, &suffix);
        match renameat_with(dir, name, dir, &target, RenameFlags::NOREPLACE) {
            Ok(()) => return Ok(Some(target)),
            Err(rustix::io::Errno::EXIST) => continue,
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(error) => return Err(error.into()),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not allocate claim name in watch_dir",
    ))
}

async fn finalize_claim(dir: &Path, original: &OsString, claim: OsString, suffix: &'static str) {
    let dir_path = dir.to_path_buf();
    let original_name = original.clone();
    let file_path = dir.join(original);
    match tokio::task::spawn_blocking(move || {
        move_claimed(&dir_path, &original_name, &claim, suffix)
    })
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::warn!(file = %file_path.display(), suffix, %error, "watch_dir_mark_failed");
        }
        Err(error) => {
            tracing::warn!(file = %file_path.display(), suffix, %error, "watch_dir_mark_panicked");
        }
    }
}

fn move_claimed(dir: &Path, original: &OsString, claim: &OsString, suffix: &str) -> io::Result<()> {
    let dir_fd = open_dir(dir)?;
    for attempt in 0u32..1000 {
        let full_suffix = if attempt == 0 {
            format!(".{suffix}")
        } else {
            format!(".{suffix}.{attempt}")
        };
        let target = bounded_name("", original, &full_suffix);
        match renameat_with(&dir_fd, claim, &dir_fd, &target, RenameFlags::NOREPLACE) {
            Ok(()) => return Ok(()),
            Err(rustix::io::Errno::EXIST) => continue,
            Err(rustix::io::Errno::NOENT) => return Ok(()),
            Err(error) => return Err(error.into()),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not allocate destination name in watch_dir",
    ))
}

async fn restore_claim(dir: &Path, original: &OsString, claim: OsString) {
    let dir_path = dir.to_path_buf();
    let original_name = original.clone();
    let file_path = dir.join(original);
    match tokio::task::spawn_blocking(move || -> io::Result<()> {
        let dir_fd = open_dir(&dir_path)?;
        match renameat_with(
            &dir_fd,
            &claim,
            &dir_fd,
            &original_name,
            RenameFlags::NOREPLACE,
        ) {
            Ok(()) | Err(rustix::io::Errno::EXIST | rustix::io::Errno::NOENT) => Ok(()),
            Err(error) => Err(error.into()),
        }
    })
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::warn!(file = %file_path.display(), %error, "watch_dir_restore_failed");
        }
        Err(error) => {
            tracing::warn!(file = %file_path.display(), %error, "watch_dir_restore_panicked");
        }
    }
}
