//! Offline S3 payload extraction into local files via a read-only catalog snapshot or live WAL DB.
use crate::config::Config;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use spill::engine::{
    parse_owned,
    storage::remote::{RemoteDestination, RemoteHeader, RemotePersistence, RemotePiece},
};
use std::{
    io::{self, IsTerminal, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::watch;

#[derive(clap::Args)]
pub struct Arguments {
    /// Torrent ID, full-hash alias, or unambiguous prefix.
    id: String,
    /// Parent directory where payload files will be created.
    ///
    /// Relative paths resolve from the current directory.
    #[arg(long, alias = "path")]
    output: PathBuf,
    /// TOML config file providing [remote_storage] and default state_dir.
    #[arg(long, help_heading = "Catalog & config")]
    config: Option<PathBuf>,
    /// Catalog SQLite file or snapshot; defaults to <state_dir>/catalog.sqlite.
    #[arg(long, help_heading = "Catalog & config")]
    catalog: Option<PathBuf>,
    /// S3 signing region when --config is omitted.
    ///
    /// Defaults to AWS_REGION or AWS_DEFAULT_REGION.
    #[arg(long, conflicts_with = "config", help_heading = "S3 options")]
    region: Option<String>,
    /// Use path-style S3 URLs when --config is omitted.
    #[arg(long, conflicts_with = "config", help_heading = "S3 options")]
    path_style: bool,
    /// Custom PEM CA bundle for S3 TLS when --config is omitted.
    #[arg(long, conflicts_with = "config", help_heading = "S3 options")]
    ca_bundle: Option<PathBuf>,
}

pub async fn run(
    args: &Arguments,
    json: bool,
    color: clap::ColorChoice,
    no_progress: bool,
) -> io::Result<()> {
    let started = Instant::now();
    let loaded_config = match &args.config {
        Some(path) => {
            let config = Config::read(Some(path))?;
            config.validate()?;
            Some(config)
        }
        None => None,
    };
    let catalog_path = match (&args.catalog, &loaded_config) {
        (Some(path), _) => resolve_path(path)?,
        (None, Some(config)) => config.state_dir.join("catalog.sqlite"),
        (None, None) => Config::default().state_dir.join("catalog.sqlite"),
    };
    let output_dir = resolve_path(&args.output)?;
    let connection = Connection::open_with_flags(&catalog_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|e| {
        io::Error::other(format!(
            "cannot open catalog {}: {e}",
            catalog_path.display()
        ))
    })?;
    connection
        .busy_timeout(Duration::from_secs(5))
        .map_err(io::Error::other)?;
    let (id, metainfo_bytes, remote) = find_torrent(&connection, &args.id)?;
    if !remote {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("torrent {id} uses local storage, not remote S3 storage"),
        ));
    }
    let metainfo_bytes = metainfo_bytes.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("torrent {id} has no resolved metainfo"),
        )
    })?;
    let meta =
        parse_owned(&metainfo_bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let (storage, prefix) = match &loaded_config {
        Some(config) => {
            let remote_config = config.remote_storage.as_ref().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "remote_storage is not configured in this config file",
                )
            })?;
            (remote_config.open()?, remote_config.prefix.clone())
        }
        None => {
            let header = load_header(&connection, &id)?.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("torrent {id} has no remote storage checkpoint"),
                )
            })?;
            let region = args
                .region
                .clone()
                .or_else(|| std::env::var("AWS_REGION").ok().filter(|v| !v.is_empty()))
                .or_else(|| {
                    std::env::var("AWS_DEFAULT_REGION")
                        .ok()
                        .filter(|v| !v.is_empty())
                })
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "missing S3 signing region")
                })?;
            let endpoint = header.binding.endpoint.parse().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid saved S3 endpoint")
            })?;
            let ca = args.ca_bundle.as_deref().map(resolve_path).transpose()?;
            let storage = crate::remote_storage::open_client(
                endpoint,
                region,
                header.binding.bucket,
                args.path_style,
                ca.as_deref(),
                header.binding.guard_mode,
                None,
                None,
                None,
            )?;
            (storage, header.binding.prefix)
        }
    };
    let db = Arc::new(Mutex::new(connection));
    let load_db = Arc::clone(&db);
    let load_id = id.clone();
    let piece_db = Arc::clone(&db);
    let piece_id = id.clone();
    let destination = RemoteDestination {
        storage,
        prefix,
        completed_announces: Vec::new(),
        persistence: RemotePersistence {
            commit: None,
            load: Some(Arc::new(move || {
                let c = load_db.lock().unwrap();
                load_header(&c, &load_id)
            })),
            piece: Some(Arc::new(move |piece| {
                let c = piece_db.lock().unwrap();
                let mut stmt = c
                    .prepare_cached(
                        "SELECT guard,temporary_root FROM remote_piece WHERE torrent_id=?1 AND piece_index=?2",
                    )
                    .map_err(io::Error::other)?;
                let row = stmt
                    .query_row(params![&piece_id, piece], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, Option<[u8; 32]>>(1)?))
                    })
                    .optional()
                    .map_err(io::Error::other)?;
                row.map(|(guard, temporary_root)| {
                    Ok(RemotePiece {
                        guard: serde_json::from_str(&guard)
                            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
                        temporary_root,
                    })
                })
                .transpose()
            })),
        },
    };

    let (cancel_tx, cancel_rx) = watch::channel(false);
    let signal = tokio::spawn(async move {
        if crate::interrupt().await.is_ok() {
            cancel_tx.send_replace(true);
        }
    });
    let show_progress = !json && !no_progress && io::stderr().is_terminal();
    let err_paint = crate::cli::Paint::stderr(color);
    let result = destination
        .extract(&meta, &output_dir, cancel_rx, |done, total| {
            if show_progress {
                let pct = 100.0 * f64::from(done) / f64::from(total.max(1));
                let _ = write!(
                    io::stderr(),
                    "\r\x1b[2K{} {done}/{total} pieces ({pct:.1}%)",
                    err_paint.cyan("Extracting")
                );
                let _ = io::stderr().flush();
            }
        })
        .await;
    signal.abort();
    if show_progress {
        let _ = writeln!(io::stderr());
    }
    result?;
    let name = String::from_utf8_lossy(meta.name()).into_owned();
    if json {
        println!(
            "{}",
            serde_json::json!({
                "id": id,
                "name": name,
                "output_dir": output_dir,
                "pieces": meta.layout().piece_count(),
                "total_bytes": meta.layout().total_length(),
            })
        );
    } else {
        let paint = crate::cli::Paint::stdout(color);
        println!(
            "{} {} ({}) to {} {}",
            paint.bold_green("Extracted"),
            paint.bold(name),
            paint.dim(id),
            paint.cyan(output_dir.display()),
            paint.dim(format!(
                "in {}",
                crate::cli::human_elapsed(started.elapsed())
            ))
        );
    }
    Ok(())
}

fn load_header(c: &Connection, id: &str) -> io::Result<Option<RemoteHeader>> {
    let row = c
        .query_row(
            "SELECT binding,verified FROM remote_checkpoint WHERE torrent_id=?1",
            [id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?)),
        )
        .optional()
        .map_err(io::Error::other)?;
    row.map(|(binding, verified)| {
        Ok(RemoteHeader {
            binding: serde_json::from_str(&binding)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            verified,
        })
    })
    .transpose()
}

fn resolve_path(path: &Path) -> io::Result<PathBuf> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}

fn find_torrent(c: &Connection, query: &str) -> io::Result<(String, Option<Vec<u8>>, bool)> {
    let query = query.to_ascii_lowercase();
    if query.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "empty ID"));
    }
    let exact: Option<(String, Option<Vec<u8>>, bool)> = c
        .query_row(
            "SELECT id,metainfo,remote FROM torrents WHERE id=?1 OR v1=?1 OR v2=?1",
            [&query],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(io::Error::other)?;
    if let Some(row) = exact {
        return Ok(row);
    }
    let mut stmt = c
        .prepare("SELECT id,v1,v2,metainfo,remote FROM torrents")
        .map_err(io::Error::other)?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<Vec<u8>>>(3)?,
                r.get::<_, bool>(4)?,
            ))
        })
        .map_err(io::Error::other)?;
    let mut matches = Vec::new();
    for row in rows {
        let (id, v1, v2, metainfo, remote) = row.map_err(io::Error::other)?;
        if id.starts_with(&query)
            || v1.as_deref().is_some_and(|h| h.starts_with(&query))
            || v2.as_deref().is_some_and(|h| h.starts_with(&query))
        {
            matches.push((id, metainfo, remote));
        }
    }
    match matches.len() {
        0 => Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("torrent not found: {query}"),
        )),
        1 => Ok(matches.into_iter().next().unwrap()),
        count => {
            let preview: Vec<_> = matches
                .iter()
                .take(5)
                .map(|(id, _, _)| &id[..id.len().min(12)])
                .collect();
            let suffix = if count > 5 {
                format!(", … ({count} total)")
            } else {
                String::new()
            };
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "ambiguous ID '{query}' (matches {}{suffix})",
                    preview.join(", ")
                ),
            ))
        }
    }
}
