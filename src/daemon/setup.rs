//! Self-contained config and user-service setup for single-binary installs.
use crate::config::{self, Config};
use clap::Subcommand;
use std::{
    io,
    path::{Path, PathBuf},
    process::{Command, Output},
};

#[cfg(target_os = "macos")]
const DEFAULT_CONFIG: &str = include_str!("../../deploy/spill-macos.toml");
#[cfg(not(target_os = "macos"))]
const DEFAULT_CONFIG: &str = include_str!("../../deploy/spill-user.toml");

#[derive(clap::Args)]
pub struct ConfigArgs {
    #[command(subcommand)]
    pub command: ConfigCommand,
}

#[derive(Subcommand)]
pub enum ConfigCommand {
    /// Write a commented default config file (or - for stdout).
    Init {
        /// Output path; defaults to the platform user config path, or - for stdout.
        #[arg(long, value_name = "PATH")]
        output: Option<PathBuf>,
        /// Overwrite an existing config file.
        #[arg(long)]
        force: bool,
    },
}

#[derive(clap::Args)]
pub struct ServiceArgs {
    #[command(subcommand)]
    pub command: ServiceCommand,
}

#[derive(Subcommand)]
pub enum ServiceCommand {
    /// Install and start a user-level background service (systemd on Linux, launchd on macOS).
    Install {
        /// Config file for the service; defaults to the platform user config (created if absent).
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
        /// Write the service file without loading or starting it.
        #[arg(long)]
        no_start: bool,
    },
    /// Print the generated user-service definition to stdout without modifying anything.
    Print {
        /// Config file path to reference in the generated service definition.
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },
    /// Stop, disable, and remove the user-level background service (keeps config, state, and downloads).
    Uninstall,
}

pub fn run_config(args: &ConfigArgs, json: bool, color: clap::ColorChoice) -> io::Result<()> {
    match &args.command {
        ConfigCommand::Init { output, force } => {
            if output.as_deref() == Some(Path::new("-")) {
                if json {
                    println!(
                        "{}",
                        serde_json::json!({"path": null, "content": DEFAULT_CONFIG})
                    );
                } else {
                    print!("{DEFAULT_CONFIG}");
                }
                return Ok(());
            }
            let path = match output {
                Some(path) => crate::resolve_path(&config::expand_tilde(path)?)?,
                None => config::default_config_path(),
            };
            if path.exists() && !*force {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("{} already exists", path.display()),
                ));
            }
            write_file(&path, DEFAULT_CONFIG)?;
            if json {
                println!("{}", serde_json::json!({"path": path, "created": true}));
            } else {
                let paint = crate::cli::Paint::stdout(color);
                println!(
                    "{} {}",
                    paint.bold_green("Wrote default configuration to"),
                    paint.cyan(path.display())
                );
                println!(
                    "{} spill serve --config {} --check",
                    paint.dim("Validate edits with:"),
                    shell_quote(&path)
                );
            }
            Ok(())
        }
    }
}

pub fn run_service(args: &ServiceArgs, json: bool, color: clap::ColorChoice) -> io::Result<()> {
    match &args.command {
        ServiceCommand::Print { config } => {
            let exe = current_exe()?;
            let config_path = resolve_config_path(config.as_deref())?;
            let state_dir = if config_path.exists() {
                Config::read(Some(&config_path))?.state_dir
            } else {
                Config::default().state_dir
            };
            let content = render_service(&exe, &config_path, &state_dir);
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "service_path": service_path(),
                        "config_path": config_path,
                        "binary": exe,
                        "content": content,
                    })
                );
            } else {
                print!("{content}");
            }
            Ok(())
        }
        ServiceCommand::Install { config, no_start } => {
            let exe = current_exe()?;
            let config_path = resolve_config_path(config.as_deref())?;
            let created_config = if config_path.exists() {
                false
            } else if config.is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("config file not found: {}", config_path.display()),
                ));
            } else {
                write_file(&config_path, DEFAULT_CONFIG)?;
                true
            };
            let loaded = Config::read(Some(&config_path))?;
            loaded.validate()?;
            let unit_path = service_path();
            let content = render_service(&exe, &config_path, &loaded.state_dir);
            write_file(&unit_path, &content)?;
            let started = if *no_start {
                false
            } else {
                enable_service(&unit_path, &loaded.state_dir)?;
                true
            };
            let web_url = loaded.web_listen.map(display_web_url);
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "installed": true,
                        "started": started,
                        "service_path": unit_path,
                        "config_path": config_path,
                        "created_config": created_config,
                        "binary": exe,
                        "download_dir": loaded.download_dir,
                        "web_url": web_url,
                    })
                );
            } else {
                let paint = crate::cli::Paint::stdout(color);
                println!(
                    "{} {}",
                    paint.bold_green("Installed user service:"),
                    paint.cyan(unit_path.display())
                );
                println!(
                    "{:<24}{}{}",
                    paint.dim("Config:"),
                    paint.cyan(config_path.display()),
                    if created_config {
                        paint.dim(" (created)")
                    } else {
                        paint.dim("")
                    }
                );
                println!("{:<24}{}", paint.dim("Binary:"), paint.cyan(exe.display()));
                println!(
                    "{:<24}{}",
                    paint.dim("Downloads:"),
                    paint.cyan(loaded.download_dir.display())
                );
                if let (Some(addr), Some(url)) = (loaded.web_listen, &web_url) {
                    let suffix = if addr.ip().is_unspecified() {
                        " (also reachable over the network)"
                    } else {
                        ""
                    };
                    println!(
                        "{:<24}{}{}",
                        paint.dim("Web UI:"),
                        paint.cyan(url),
                        paint.dim(suffix)
                    );
                }
                if started {
                    println!(
                        "\n{} Check status with `spill health` or `spill logs`.",
                        paint.green("Service is running.")
                    );
                } else {
                    println!("\n{}", paint.dim("Service file written (--no-start)."));
                }
                #[cfg(not(target_os = "macos"))]
                println!(
                    "{} loginctl enable-linger \"$USER\"",
                    paint.dim("Keep running after logout:")
                );
                println!(
                    "{:<24}spill service uninstall",
                    paint.dim("Uninstall later:")
                );
            }
            Ok(())
        }
        ServiceCommand::Uninstall => {
            let unit_path = service_path();
            let exists = unit_path.try_exists()?;
            let stopped = disable_service(exists)?;
            let removed = if exists {
                match std::fs::remove_file(&unit_path) {
                    Ok(()) => true,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => false,
                    Err(error) => return Err(error),
                }
            } else {
                false
            };
            #[cfg(not(target_os = "macos"))]
            if removed {
                run_checked("systemctl", &["--user", "daemon-reload"])?;
            }
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "uninstalled": removed || stopped,
                        "service_path": unit_path,
                        "removed": removed,
                    })
                );
            } else {
                let paint = crate::cli::Paint::stdout(color);
                if removed || stopped {
                    println!(
                        "{} {}",
                        paint.bold_green("Uninstalled user service:"),
                        paint.cyan(unit_path.display())
                    );
                    println!(
                        "{}",
                        paint.dim("Config, state, and downloaded files were kept.")
                    );
                } else {
                    println!(
                        "{} {}",
                        paint.dim("No user service installed at"),
                        paint.cyan(unit_path.display())
                    );
                }
            }
            Ok(())
        }
    }
}

fn current_exe() -> io::Result<PathBuf> {
    std::env::current_exe()
        .map_err(|e| io::Error::other(format!("cannot locate spill binary: {e}")))
}

fn resolve_config_path(config: Option<&Path>) -> io::Result<PathBuf> {
    match config {
        Some(path) => crate::resolve_path(&config::expand_tilde(path)?),
        None => Ok(config::default_config_path()),
    }
}

pub(crate) fn display_web_url(addr: std::net::SocketAddr) -> String {
    if addr.ip().is_unspecified() {
        format!("http://localhost:{}", addr.port())
    } else {
        format!("http://{addr}")
    }
}

fn write_file(path: &Path, content: &str) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, content)
}

fn shell_quote(path: &Path) -> String {
    let text = path.display().to_string();
    if text
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'-' | b'_' | b':'))
    {
        text
    } else {
        format!("'{}'", text.replace('\'', "'\\''"))
    }
}

#[cfg(not(target_os = "macos"))]
fn service_path() -> PathBuf {
    std::env::var_os("XDG_CONFIG_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| config::home().join(".config"))
        .join("systemd/user/spill.service")
}

#[cfg(not(target_os = "macos"))]
fn systemd_quote(path: &Path) -> String {
    let text = path.display().to_string();
    let escaped = text.replace('\\', "\\\\").replace('"', "\\\"");
    if text.contains(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '\\')) {
        format!("\"{escaped}\"")
    } else {
        escaped
    }
}

#[cfg(not(target_os = "macos"))]
fn render_service(exe: &Path, config_path: &Path, _state_dir: &Path) -> String {
    format!(
        "[Unit]\n\
         Description=spill torrent daemon\n\n\
         [Service]\n\
         Type=notify\n\
         StandardOutput=journal\n\
         StandardError=journal\n\
         SyslogIdentifier=spill\n\
         SyslogLevelPrefix=true\n\
         ExecStart={} serve --config {}\n\
         Restart=on-failure\n\
         RestartSec=10\n\
         TimeoutStopSec=120\n\
         KillSignal=SIGTERM\n\
         NoNewPrivileges=true\n\
         MemoryAccounting=true\n\n\
         [Install]\n\
         WantedBy=default.target\n",
        systemd_quote(exe),
        systemd_quote(config_path),
    )
}

#[cfg(not(target_os = "macos"))]
fn enable_service(_unit_path: &Path, _state_dir: &Path) -> io::Result<()> {
    run_checked("systemctl", &["--user", "daemon-reload"])?;
    run_checked("systemctl", &["--user", "enable", "--now", "spill"])?;
    Ok(())
}

#[cfg(not(target_os = "macos"))]
fn disable_service(exists: bool) -> io::Result<bool> {
    if !exists {
        let args = ["--user", "is-active", "--quiet", "spill"];
        let output = run_command("systemctl", &args)?;
        return match output.status.code() {
            Some(0) => {
                run_checked("systemctl", &["--user", "stop", "spill"])?;
                Ok(true)
            }
            // is-active uses 3 for inactive and 4 for unknown units.
            Some(3 | 4) if output.stderr.is_empty() => Ok(false),
            _ => Err(command_failure("systemctl", &args, &output)),
        };
    }
    run_checked("systemctl", &["--user", "disable", "--now", "spill"])?;
    Ok(true)
}

#[cfg(target_os = "macos")]
fn service_path() -> PathBuf {
    config::home().join("Library/LaunchAgents/rs.spill.daemon.plist")
}

#[cfg(target_os = "macos")]
fn xml_escape(path: &Path) -> String {
    path.display()
        .to_string()
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

#[cfg(target_os = "macos")]
fn render_service(exe: &Path, config_path: &Path, state_dir: &Path) -> String {
    let log = state_dir.join("spill.log");
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n\
         <plist version=\"1.0\">\n\
         <dict>\n\
             <key>Label</key>\n\
             <string>rs.spill.daemon</string>\n\
             <key>ProgramArguments</key>\n\
             <array>\n\
                 <string>{}</string>\n\
                 <string>serve</string>\n\
                 <string>--config</string>\n\
                 <string>{}</string>\n\
             </array>\n\
             <key>RunAtLoad</key>\n\
             <true/>\n\
             <key>KeepAlive</key>\n\
             <dict>\n\
                 <key>SuccessfulExit</key>\n\
                 <false/>\n\
             </dict>\n\
             <key>ExitTimeOut</key>\n\
             <integer>120</integer>\n\
             <key>StandardOutPath</key>\n\
             <string>{}</string>\n\
             <key>StandardErrorPath</key>\n\
             <string>{}</string>\n\
             <key>SoftResourceLimits</key>\n\
             <dict>\n\
                 <key>NumberOfFiles</key>\n\
                 <integer>10240</integer>\n\
             </dict>\n\
         </dict>\n\
         </plist>\n",
        xml_escape(exe),
        xml_escape(config_path),
        xml_escape(&log),
        xml_escape(&log),
    )
}

#[cfg(target_os = "macos")]
fn launchd_domain() -> String {
    format!("gui/{}", rustix::process::getuid().as_raw())
}

#[cfg(target_os = "macos")]
fn enable_service(plist_path: &Path, state_dir: &Path) -> io::Result<()> {
    std::fs::create_dir_all(state_dir)?;
    let domain = launchd_domain();
    let plist = plist_path.display().to_string();
    let target = format!("{domain}/rs.spill.daemon");
    if unload_launchd_service(&target)? {
        // bootout can return before launchd finishes removing the job.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(125);
        while launchd_service_loaded(&target)? {
            if std::time::Instant::now() >= deadline {
                return Err(io::Error::other(format!("timed out unloading {target}")));
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    }
    run_checked("launchctl", &["bootstrap", &domain, &plist])
}

#[cfg(target_os = "macos")]
fn disable_service(_exists: bool) -> io::Result<bool> {
    unload_launchd_service(&format!("{}/rs.spill.daemon", launchd_domain()))
}

#[cfg(target_os = "macos")]
fn unload_launchd_service(target: &str) -> io::Result<bool> {
    if !launchd_service_loaded(target)? {
        return Ok(false);
    }
    run_checked("launchctl", &["bootout", target])?;
    Ok(true)
}

#[cfg(target_os = "macos")]
fn launchd_service_loaded(target: &str) -> io::Result<bool> {
    let args = ["print", target];
    let probe = run_command("launchctl", &args)?;
    match probe.status.code() {
        Some(0) => Ok(true),
        // launchctl distinguishes a missing service (113) from a missing domain (112).
        Some(113) => Ok(false),
        _ => Err(command_failure("launchctl", &args, &probe)),
    }
}

fn run_command(program: &str, args: &[&str]) -> io::Result<Output> {
    Command::new(program).args(args).output().map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("cannot run {program} {}: {e}", args.join(" ")),
        )
    })
}

fn command_failure(program: &str, args: &[&str], output: &Output) -> io::Error {
    let stderr = String::from_utf8_lossy(&output.stderr);
    let detail = stderr.trim();
    io::Error::other(if detail.is_empty() {
        format!("{program} {} failed with {}", args.join(" "), output.status)
    } else {
        format!("{program} {} failed: {detail}", args.join(" "))
    })
}

fn run_checked(program: &str, args: &[&str]) -> io::Result<()> {
    let output = run_command(program, args)?;
    if !output.status.success() {
        return Err(command_failure(program, args, &output));
    }
    Ok(())
}
