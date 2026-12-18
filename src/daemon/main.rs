//! One user, one Linux and macOS daemon.
mod bep46;
mod catalog;
mod cli;
mod config;
mod control;
mod create;
mod download;
mod encoding;
mod extract;
#[path = "../http.rs"]
mod http;
mod inspect;
mod logging;
mod metainfo_url;
mod observation;
mod remote_storage;
mod settings;
mod setup;
mod supervisor;
mod verify;
mod watch;
mod web;
use clap::{CommandFactory, FromArgMatches, parser::ValueSource};
use std::{
    fs::OpenOptions,
    io,
    os::unix::fs::{FileTypeExt, PermissionsExt},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};
use tokio::{sync::Mutex, task::JoinSet};

fn print_error(
    error: impl std::fmt::Display,
    hint: Option<&str>,
    code: u8,
    json: bool,
    color: clap::ColorChoice,
) {
    if json {
        eprintln!(
            "{}",
            serde_json::json!({"error": error.to_string(), "code": code})
        );
    } else {
        let paint = cli::Paint::stderr(color);
        eprintln!("{} {error}", paint.bold_red("error:"));
        if let Some(hint) = hint {
            eprintln!("{} {hint}", paint.bold_cyan("hint:"));
        }
    }
}

fn io_hint(command: &cli::Command, error: &io::Error) -> Option<&'static str> {
    match (command, error.kind()) {
        (cli::Command::Config(_), io::ErrorKind::AlreadyExists) => {
            Some("Pass `--force` to overwrite.")
        }
        (cli::Command::Service(_), io::ErrorKind::NotFound) => {
            Some("Run `spill serve` directly if no user service manager is available.")
        }
        _ => None,
    }
}

fn main() -> ExitCode {
    let matches = match cli::Cli::command()
        .color(cli::early_color_choice())
        .try_get_matches()
    {
        Ok(matches) => matches,
        Err(e) => {
            let code = e.exit_code() as u8;
            let _ = e.print();
            return ExitCode::from(code);
        }
    };
    let socket_flag = matches.value_source("socket") == Some(ValueSource::CommandLine);
    let json_flag = matches.value_source("json") == Some(ValueSource::CommandLine);
    let cli = match cli::Cli::from_arg_matches(&matches) {
        Ok(cli) => cli,
        Err(e) => {
            let code = e.exit_code() as u8;
            let _ = e.print();
            return ExitCode::from(code);
        }
    };
    if socket_flag
        && !matches!(
            cli.command,
            cli::Command::Client(_) | cli::Command::Serve(_)
        )
    {
        print_error(
            "--socket is only valid for 'spill serve' and daemon client commands",
            None,
            2,
            cli.json,
            cli.color,
        );
        return ExitCode::from(2);
    }
    if json_flag && matches!(&cli.command, cli::Command::Serve(args) if !args.check) {
        print_error(
            "--json is not supported with 'spill serve'",
            Some("Pass `--check` to validate configuration as JSON."),
            2,
            true,
            cli.color,
        );
        return ExitCode::from(2);
    }
    if let cli::Command::GenerateShellCompletion { shell } = cli.command {
        let mut command = cli::Cli::command();
        clap_complete::generate(shell, &mut command, "spill", &mut io::stdout());
        return ExitCode::SUCCESS;
    }
    let offline = match &cli.command {
        cli::Command::Create(args) => Some(create::run(args, cli.json, cli.color, cli.no_progress)),
        cli::Command::Inspect(args) => Some(inspect::run(args, cli.json, cli.color)),
        cli::Command::Verify(args) => Some(verify::run(args, cli.json, cli.color)),
        cli::Command::Config(args) => Some(setup::run_config(args, cli.json, cli.color)),
        cli::Command::Service(args) => Some(setup::run_service(args, cli.json, cli.color)),
        cli::Command::RestoreCatalog {
            snapshot,
            state_dir,
        } => Some(catalog::restore(snapshot, state_dir)),
        cli::Command::Serve(args) if args.check => Some(check_config(
            args,
            socket_flag.then_some(cli.socket.as_deref()).flatten(),
            cli.json,
            cli.color,
        )),
        _ => None,
    };
    if let Some(result) = offline {
        return match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                let code = if error.kind() == io::ErrorKind::InvalidInput {
                    2
                } else {
                    1
                };
                print_error(
                    &error,
                    io_hint(&cli.command, &error),
                    code,
                    cli.json,
                    cli.color,
                );
                ExitCode::from(code)
            }
        };
    }
    let runtime = match &cli.command {
        cli::Command::Serve(_) => {
            let workers = std::thread::available_parallelism()
                .map_or(2, usize::from)
                .clamp(2, 4);
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(workers)
                .enable_all()
                .build()
        }
        _ => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build(),
    }
    .expect("runtime");
    let code = runtime.block_on(async {
        match cli.command {
            cli::Command::Create(_)
            | cli::Command::Inspect(_)
            | cli::Command::Verify(_)
            | cli::Command::Config(_)
            | cli::Command::Service(_)
            | cli::Command::RestoreCatalog { .. }
            | cli::Command::GenerateShellCompletion { .. } => {
                unreachable!("offline commands are dispatched before starting the runtime")
            }
            cli::Command::Serve(args) if args.check => {
                unreachable!("offline commands are dispatched before starting the runtime")
            }
            cli::Command::Serve(args) => {
                let mut logging = logging::Logging::init(cli::Paint::stderr(cli.color).enabled());
                let socket = socket_flag.then_some(cli.socket.as_deref()).flatten();
                match serve(&args, socket, &mut logging).await {
                    Ok(()) => 0,
                    Err(error) => {
                        let code = if error.kind() == io::ErrorKind::InvalidInput {
                            2
                        } else {
                            1
                        };
                        tracing::error!(%error, "daemon_failed");
                        code
                    }
                }
            }
            cli::Command::Download(args) => {
                match download::run(&args, cli.json, cli.color, cli.no_progress).await {
                    Ok(()) => 0,
                    Err(error) => {
                        if error.kind() == io::ErrorKind::Interrupted {
                            130
                        } else {
                            let code = if error.kind() == io::ErrorKind::InvalidInput {
                                2
                            } else {
                                1
                            };
                            print_error(error, None, code, cli.json, cli.color);
                            code
                        }
                    }
                }
            }
            cli::Command::Extract(args) => {
                match extract::run(&args, cli.json, cli.color, cli.no_progress).await {
                    Ok(()) => 0,
                    Err(error) => {
                        if error.kind() == io::ErrorKind::Interrupted {
                            130
                        } else {
                            let code = match error.kind() {
                                io::ErrorKind::InvalidInput => 2,
                                io::ErrorKind::NotFound => 3,
                                _ => 1,
                            };
                            let hint = (error.kind() == io::ErrorKind::InvalidInput
                                && error.to_string() == "missing S3 signing region")
                                .then_some(
                                    "Pass `--region`, set `AWS_REGION`, or pass `--config`.",
                                );
                            print_error(error, hint, code, cli.json, cli.color);
                            code
                        }
                    }
                }
            }
            cli::Command::Client(command) => {
                match cli::run(command, cli.socket, cli.json, cli.color).await {
                    Ok(()) => 0,
                    Err(cli::Error::Interrupted) => 130,
                    Err(e) => {
                        let code = e.code();
                        print_error(&e, e.hint(), code, cli.json, cli.color);
                        code
                    }
                }
            }
        }
    });
    ExitCode::from(code)
}

pub(crate) fn resolve_path(path: &std::path::Path) -> io::Result<std::path::PathBuf> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}

fn load_config(
    args: &cli::ServeArgs,
    socket: Option<&std::path::Path>,
) -> io::Result<config::Config> {
    let mut config = config::Config::read(args.config.as_deref())?;
    if let Some(listen) = args.listen {
        config.listen = config::Listen::explicit(listen);
    }
    if args.no_web {
        config.web_listen = None;
    } else if let Some(web) = args.web {
        config.web_listen = Some(web);
    }
    if let Some(dir) = &args.download_dir {
        config.download_dir = resolve_path(dir)?;
    }
    if let Some(dir) = &args.watch_dir {
        config.watch_dir = Some(resolve_path(dir)?);
    }
    if let Some(dir) = &args.state_dir {
        config.state_dir = resolve_path(dir)?;
    }
    if let Some(path) = socket {
        config.control_socket = resolve_path(path)?;
    }
    if let Some(downloads) = args.active_downloads {
        config.active_downloads = downloads;
    }
    if let Some(seeds) = args.active_seeds {
        config.active_seeds = seeds;
    }
    config.validate()?;
    Ok(config)
}

fn check_config(
    args: &cli::ServeArgs,
    socket: Option<&std::path::Path>,
    json: bool,
    color: clap::ColorChoice,
) -> io::Result<()> {
    let config = load_config(args, socket)?;
    if json {
        println!(
            "{}",
            serde_json::json!({
                "valid": true,
                "config": args.config.as_ref().map(|p| p.display().to_string()),
                "state_dir": config.state_dir,
                "download_dir": config.download_dir,
                "watch_dir": config.watch_dir,
                "control_socket": config.control_socket,
                "listen": config.listen.address,
                "web_listen": config.web_listen,
                "active_downloads": config.active_downloads,
                "active_seeds": config.active_seeds,
                "remote_storage": config.remote_storage.is_some(),
            })
        );
    } else {
        let paint = cli::Paint::stdout(color);
        if let Some(path) = &args.config {
            println!(
                "{} {}",
                paint.bold_green("Configuration valid:"),
                paint.cyan(path.display())
            );
        } else {
            println!(
                "{} {}",
                paint.bold_green("Configuration valid"),
                paint.dim("(built-in defaults)")
            );
        }
    }
    Ok(())
}
#[cfg(target_os = "macos")]
fn macos_file_limit() -> io::Result<u64> {
    // rustix has no sysctl wrapper; use the system utility without unsafe FFI.
    let output = std::process::Command::new("/usr/sbin/sysctl")
        .args(["-n", "kern.maxfilesperproc"])
        .output()?;
    if !output.status.success() {
        return Err(io::Error::other(String::from_utf8_lossy(&output.stderr)));
    }
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse()
        .map_err(io::Error::other)
}
async fn interrupt() -> io::Result<()> {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! { result = tokio::signal::ctrl_c() => result, _ = term.recv() => Ok(()) }
}
async fn serve(
    args: &cli::ServeArgs,
    socket: Option<&std::path::Path>,
    logging: &mut logging::Logging,
) -> io::Result<()> {
    let config = load_config(args, socket)?;
    let limit = rustix::process::getrlimit(rustix::process::Resource::Nofile);
    let target = limit.maximum.unwrap_or(1 << 20);
    // Darwin rejects an infinite soft limit even when the hard limit is infinite.
    #[cfg(target_os = "macos")]
    let target = target.min(macos_file_limit()?);
    if limit.current.is_some_and(|current| current < target) {
        let raised = rustix::process::setrlimit(
            rustix::process::Resource::Nofile,
            rustix::process::Rlimit {
                current: Some(target),
                maximum: limit.maximum,
            },
        );
        #[cfg(target_os = "macos")]
        raised.map_err(|error| {
            io::Error::other(format!(
                "cannot raise file-descriptor limit to {target}: {error}"
            ))
        })?;
        #[cfg(not(target_os = "macos"))]
        let _ = raised;
    }
    std::fs::create_dir_all(&config.state_dir).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!(
                "cannot create state_dir {}: {e}",
                config.state_dir.display()
            ),
        )
    })?;
    std::fs::set_permissions(&config.state_dir, std::fs::Permissions::from_mode(0o700)).map_err(
        |e| {
            io::Error::new(
                e.kind(),
                format!(
                    "cannot set permissions on state_dir {}: {e}",
                    config.state_dir.display()
                ),
            )
        },
    )?;
    let lock_path = config.state_dir.join("daemon.lock");
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)
        .map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("cannot open {}: {e}", lock_path.display()),
            )
        })?;
    rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive).map_err(
        |e| {
            let err: io::Error = e.into();
            if err.kind() == io::ErrorKind::WouldBlock {
                io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!(
                        "state directory {} is already locked by another spill daemon",
                        config.state_dir.display()
                    ),
                )
            } else {
                io::Error::new(
                    err.kind(),
                    format!("cannot lock {}: {err}", lock_path.display()),
                )
            }
        },
    )?;
    logging.configure(&config.logging, &config.state_dir, lock)?;
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        config = %args.config.as_ref().map_or_else(|| "built-in defaults".to_owned(), |p| p.display().to_string()),
        state_dir = %config.state_dir.display(),
        "daemon_starting"
    );
    if let Some(parent) = config.control_socket.parent() {
        std::fs::create_dir_all(parent).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!(
                    "cannot create control_socket directory {}: {e}",
                    parent.display()
                ),
            )
        })?;
    }
    if let Ok(metadata) = std::fs::symlink_metadata(&config.control_socket) {
        if !metadata.file_type().is_socket()
            || std::os::unix::net::UnixStream::connect(&config.control_socket).is_ok()
        {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                format!(
                    "control socket already in use: {}",
                    config.control_socket.display()
                ),
            ));
        }
        std::fs::remove_file(&config.control_socket)?;
    }
    // System service socket allows group access (0660); personal sockets stay owner-only (0600).
    #[cfg(not(target_os = "macos"))]
    let socket_mode = if config.control_socket == std::path::Path::new(config::SYSTEM_SOCKET) {
        0o660
    } else {
        0o600
    };
    #[cfg(target_os = "macos")]
    let socket_mode = 0o600;
    // Bind under a temporary restrictive umask so the socket is never exposed before chmod.
    let previous_umask =
        rustix::process::umask(rustix::fs::Mode::from_raw_mode(0o777 & !socket_mode));
    let listener = tokio::net::UnixListener::bind(&config.control_socket);
    rustix::process::umask(previous_umask);
    let listener = listener.map_err(|e| {
        io::Error::new(
            e.kind(),
            format!(
                "cannot bind control_socket {}: {e}",
                config.control_socket.display()
            ),
        )
    })?;
    #[allow(clippy::useless_conversion, reason = "rustix uses a u16 mode on macOS")]
    std::fs::set_permissions(
        &config.control_socket,
        std::fs::Permissions::from_mode(socket_mode.into()),
    )?;
    let db = catalog::Catalog::open(&config.state_dir.join("catalog.sqlite"))
        .map_err(io::Error::other)?;
    let supervisor = supervisor::Supervisor::new(config.clone(), db, logging.health())
        .await
        .map_err(|e| {
            io::Error::new(
                e.kind(),
                format!(
                    "cannot start torrent session on {}: {e}",
                    config.listen.address
                ),
            )
        })?;
    let actual_listen = supervisor.listen_addr();
    let mut stopping = supervisor.shutdown.subscribe();
    let events = supervisor.events();
    let supervisor = Arc::new(Mutex::new(supervisor));
    let coordinator = bep46::Coordinator::new(supervisor.clone());
    let control = control::Control::new(supervisor.clone(), coordinator.clone());
    let bep46_task = tokio::spawn(coordinator.clone().run(stopping.clone()));
    let web = if let Some(address) = config.web_listen {
        let listener = tokio::net::TcpListener::bind(address).await.map_err(|e| {
            io::Error::new(e.kind(), format!("cannot bind web_listen {address}: {e}"))
        })?;
        if !address.ip().is_loopback() {
            tracing::warn!(
                web_listen = %address,
                "web_ui_non_loopback_unauthenticated: web interface has no built-in authentication or TLS"
            );
        }
        Some(tokio::spawn(web::serve(
            listener,
            control.clone(),
            stopping.clone(),
        )))
    } else {
        None
    };
    let watcher = if let Some(dir) = config.watch_dir.clone() {
        std::fs::create_dir_all(&dir).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("cannot create watch_dir {}: {e}", dir.display()),
            )
        })?;
        Some(tokio::spawn(watch::run(
            dir,
            control.clone(),
            stopping.clone(),
        )))
    } else {
        None
    };
    let mut clients = JoinSet::new();
    let mut dht_tick = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(300),
        Duration::from_secs(300),
    );
    dht_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut reconcile_failed = false;
    let interrupted = interrupt();
    tokio::pin!(interrupted);
    let web_url = config
        .web_listen
        .map_or_else(|| "disabled".to_owned(), setup::display_web_url);
    tracing::info!(
        control_socket = %config.control_socket.display(),
        download_dir = %config.download_dir.display(),
        listen = %actual_listen,
        web_ui = %web_url,
        "daemon_ready"
    );
    sd_notify("READY=1");
    let result: io::Result<()> = async {
        let mut deadline = update_deadline(
            control.supervisor.lock().await.reconcile_and_schedule().await,
            &mut reconcile_failed,
        );
        loop {
            let sleep = async {
                match deadline {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = stopping.changed() => break,
                result = &mut interrupted => { result?; break; }
                accepted = listener.accept(), if clients.len() < 64 => {
                    let (stream,_) = accepted?;
                    let control = control.clone();
                    clients.spawn(async move { control::unix_client(stream,control).await });
                }
                Some(result) = clients.join_next(), if !clients.is_empty() => { if let Err(e) = result { tracing::warn!(error = %e, "control_client_failed"); } }
                _ = events.notified() => {
                    let result = {
                        let mut s = control.supervisor.lock().await;
                        if reconcile_failed {
                            s.reconcile_and_schedule().await
                        } else {
                            s.process_events().await
                        }
                    };
                    deadline = update_deadline(result, &mut reconcile_failed);
                    coordinator.wake_retirements();
                }
                _ = sleep => {
                    let result = {
                        let mut s = control.supervisor.lock().await;
                        if reconcile_failed {
                            s.reconcile_and_schedule().await
                        } else {
                            s.on_deadline().await
                        }
                    };
                    deadline = update_deadline(result, &mut reconcile_failed);
                    coordinator.wake_retirements();
                }
                _ = dht_tick.tick() => {
                    control.supervisor.lock().await.save_dht().await;
                }
            }
        }
        Ok(())
    }.await;
    tracing::info!("daemon_shutdown_requested");
    sd_notify("STOPPING=1");
    drop(listener);
    {
        let s = control.supervisor.lock().await;
        s.shutdown.send_replace(true);
    }
    // Join BEP 46 coordinator before Session shutdown so no DHT lookups or DB commits race.
    if let Err(error) = bep46_task.await {
        tracing::warn!(%error, "bep46_coordinator_join_failed");
    }
    let joined = {
        let mut s = control.supervisor.lock().await;
        s.joined_shutdown().await
    };
    if let Some(mut watcher) = watcher
        && tokio::time::timeout(Duration::from_secs(1), &mut watcher)
            .await
            .is_err()
    {
        watcher.abort();
        let _ = watcher.await;
    }
    if let Some(mut web) = web
        && tokio::time::timeout(Duration::from_secs(1), &mut web)
            .await
            .is_err()
    {
        web.abort();
        let _ = web.await;
    }
    // Let the shutdown requester write its reply before aborting idle clients.
    if tokio::time::timeout(Duration::from_secs(1), async {
        while let Some(result) = clients.join_next().await {
            if let Err(e) = result {
                tracing::warn!(error = %e, "control_client_failed");
            }
        }
    })
    .await
    .is_err()
    {
        clients.shutdown().await;
    }
    std::fs::remove_file(&config.control_socket)?;
    let result = result.and(joined);
    tracing::info!(clean = result.is_ok(), "daemon_shutdown_complete");
    result
}

fn update_deadline(
    result: io::Result<Option<tokio::time::Instant>>,
    reconcile_failed: &mut bool,
) -> Option<tokio::time::Instant> {
    match result {
        Ok(deadline) => {
            if *reconcile_failed {
                tracing::info!("reconcile_recovered");
            }
            *reconcile_failed = false;
            deadline
        }
        Err(error) => {
            if !*reconcile_failed {
                tracing::error!(%error, "reconcile_failed");
            }
            *reconcile_failed = true;
            Some(tokio::time::Instant::now() + Duration::from_secs(1))
        }
    }
}

fn sd_notify(state: &str) {
    let Some(socket) = std::env::var_os("NOTIFY_SOCKET").filter(|v| !v.is_empty()) else {
        return;
    };
    let Ok(datagram) = std::os::unix::net::UnixDatagram::unbound() else {
        return;
    };
    #[cfg(target_os = "linux")]
    if let Some(name) = socket.as_encoded_bytes().strip_prefix(b"@") {
        use std::os::linux::net::SocketAddrExt;
        if let Ok(address) = std::os::unix::net::SocketAddr::from_abstract_name(name)
            && datagram.connect_addr(&address).is_ok()
        {
            let _ = datagram.send(state.as_bytes());
        }
        return;
    }
    let _ = datagram.send_to(state.as_bytes(), socket);
}
