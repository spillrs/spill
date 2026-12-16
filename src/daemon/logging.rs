//! stderr belongs to the terminal/service manager; debug.log is append-only.
use serde::Deserialize;
use std::{
    fs::{File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, SyncSender},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};
use tracing::{Level, Metadata, Subscriber};
use tracing_subscriber::{
    EnvFilter, Layer, Registry,
    fmt::{self, MakeWriter},
    layer::SubscriberExt,
};

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Config {
    pub(crate) console_filter: String,
    pub(crate) file_filter: String,
    pub(crate) file_enabled: bool,
    pub(crate) peer_endpoints: bool,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            console_filter: "info".into(),
            file_filter: "warn,spill=debug".into(),
            file_enabled: true,
            peer_endpoints: false,
        }
    }
}

impl Config {
    pub(crate) fn validate(&self) -> io::Result<()> {
        parse_filter(&self.console_filter).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid logging.console_filter: {e}"),
            )
        })?;
        if self.file_enabled {
            parse_filter(&self.file_filter).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("invalid logging.file_filter: {e}"),
                )
            })?;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Health {
    pub(crate) events_dropped: AtomicU64,
    pub(crate) write_failed: AtomicBool,
}

pub(crate) struct Logging {
    ansi: bool,
    health: Arc<Health>,
    startup: Option<tracing::subscriber::DefaultGuard>,
    // Retain state ownership until queued writes have drained.
    _state_lock: Option<File>,
    worker: Option<(SyncSender<Message>, JoinHandle<()>)>,
}
impl Logging {
    pub(crate) fn init(ansi: bool) -> Self {
        let startup = tracing::subscriber::set_default(Registry::default().with(console(ansi)));
        Self {
            ansi,
            health: Arc::default(),
            startup: Some(startup),
            _state_lock: None,
            worker: None,
        }
    }
    pub(crate) fn health(&self) -> Arc<Health> {
        self.health.clone()
    }
    pub(crate) fn configure(
        &mut self,
        config: &Config,
        state: &Path,
        lock: File,
    ) -> io::Result<()> {
        self._state_lock = Some(lock);
        let filter = std::env::var("RUST_LOG").unwrap_or_else(|_| config.console_filter.clone());
        let console = console(self.ansi).with_filter(parse_filter(&filter)?);
        let file_filter = parse_filter(&config.file_filter)?;
        let outputs: Box<dyn Layer<Registry> + Send + Sync> = if config.file_enabled {
            let path = state.join("debug.log");
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .mode(0o600)
                .open(&path)
                .and_then(|file| {
                    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
                    Ok(file)
                })
                .map_err(|error| {
                    io::Error::other(format!(
                        "cannot initialize debug log {}: {error}",
                        path.display()
                    ))
                })?;
            let (sender, receiver) = mpsc::sync_channel(1024);
            let health = self.health.clone();
            let ansi = self.ansi;
            let writer = Queue {
                sender: sender.clone(),
                health: health.clone(),
            };
            let worker = std::thread::Builder::new()
                .name("spill-logs".into())
                .spawn(move || {
                    // Never send writer failures back through the failing file output.
                    tracing::subscriber::with_default(
                        Registry::default().with(console_layer(ansi)),
                        || run_writer(file, receiver, health),
                    );
                })?;
            self.worker = Some((sender, worker));
            console
                .and_then(
                    fmt::layer()
                        .with_ansi(false)
                        .with_writer(writer)
                        .with_filter(file_filter),
                )
                .boxed()
        } else {
            console.boxed()
        };
        tracing::subscriber::set_global_default(Registry::default().with(outputs))
            .expect("daemon tracing subscriber");
        self.startup.take();
        Ok(())
    }
}
impl Drop for Logging {
    fn drop(&mut self) {
        if let Some((sender, worker)) = self.worker.take() {
            sender.send(Message::Stop).expect("log writer alive");
            worker.join().expect("log writer joined");
        }
    }
}
fn parse_filter(value: &str) -> io::Result<EnvFilter> {
    EnvFilter::builder()
        .with_regex(false)
        .parse(value)
        .map_err(io::Error::other)
}
fn console_layer<S>(ansi: bool) -> impl Layer<S> + Send + Sync
where
    S: Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    fmt::layer().with_ansi(ansi).with_writer(Console::new())
}
fn console(ansi: bool) -> impl Layer<Registry> + Send + Sync {
    console_layer(ansi)
}

#[derive(Clone, Copy)]
struct Console {
    journal: bool,
}
impl Console {
    fn new() -> Self {
        // JOURNAL_STREAM is inherited; verify stderr still names that stream after redirection.
        let journal = std::env::var("JOURNAL_STREAM").ok().is_some_and(|stream| {
            std::fs::metadata("/dev/stderr")
                .is_ok_and(|m| stream == format!("{}:{}", m.dev(), m.ino()))
        });
        Self { journal }
    }
}
struct ConsoleWriter {
    prefix: Option<&'static [u8]>,
}
impl<'a> MakeWriter<'a> for Console {
    type Writer = ConsoleWriter;
    fn make_writer(&'a self) -> Self::Writer {
        ConsoleWriter {
            prefix: self.journal.then_some(b"<6>".as_slice()),
        }
    }
    fn make_writer_for(&'a self, metadata: &Metadata<'_>) -> Self::Writer {
        let prefix: &'static [u8] = match *metadata.level() {
            Level::ERROR => b"<3>",
            Level::WARN => b"<4>",
            Level::INFO => b"<6>",
            _ => b"<7>",
        };
        ConsoleWriter {
            prefix: self.journal.then_some(prefix),
        }
    }
}
impl Write for ConsoleWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut stderr = io::stderr().lock();
        if let Some(prefix) = self.prefix.take() {
            stderr.write_all(prefix)?;
        }
        stderr.write_all(bytes)?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        io::stderr().flush()
    }
}

const EVENT_BYTES: usize = 16 * 1024;
enum Message {
    Event(Vec<u8>),
    Stop,
}
#[derive(Clone)]
struct Queue {
    sender: SyncSender<Message>,
    health: Arc<Health>,
}
struct EventWriter {
    queue: Queue,
    bytes: Vec<u8>,
}
impl<'a> MakeWriter<'a> for Queue {
    type Writer = EventWriter;
    fn make_writer(&'a self) -> Self::Writer {
        EventWriter {
            queue: self.clone(),
            bytes: Vec::new(),
        }
    }
}
impl Write for EventWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let remaining = EVENT_BYTES - self.bytes.len();
        self.bytes
            .extend_from_slice(&bytes[..bytes.len().min(remaining)]);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl Drop for EventWriter {
    fn drop(&mut self) {
        if self.bytes.len() == EVENT_BYTES {
            let end = b" [truncated]\n";
            self.bytes.truncate(self.bytes.len() - end.len());
            if let Err(error) = std::str::from_utf8(&self.bytes) {
                self.bytes.truncate(error.valid_up_to());
            }
            self.bytes.extend_from_slice(end);
        }
        if self
            .queue
            .sender
            .try_send(Message::Event(std::mem::take(&mut self.bytes)))
            .is_err()
        {
            self.queue
                .health
                .events_dropped
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}
fn run_writer(mut file: File, receiver: mpsc::Receiver<Message>, health: Arc<Health>) {
    let mut failed = false;
    let mut reported = Instant::now();
    let mut reported_drops = 0;
    loop {
        let message = receiver.recv_timeout(Duration::from_secs(60));
        let stopping = matches!(
            message,
            Ok(Message::Stop) | Err(mpsc::RecvTimeoutError::Disconnected)
        );
        if stopping || reported.elapsed() >= Duration::from_secs(60) {
            let total = health.events_dropped.load(Ordering::Relaxed);
            let count = total - reported_drops;
            if count != 0 {
                tracing::warn!(count, "debug_log_events_dropped");
            }
            reported_drops = total;
            reported = Instant::now();
        }
        match message {
            Ok(Message::Event(bytes)) => match file.write_all(&bytes) {
                Ok(()) => {
                    if failed {
                        tracing::info!("debug_log_recovered");
                    }
                    failed = false;
                    health.write_failed.store(false, Ordering::Relaxed);
                }
                Err(error) => {
                    if !failed {
                        tracing::error!(%error, "debug_log_write_failed");
                    }
                    failed = true;
                    health.write_failed.store(true, Ordering::Relaxed);
                }
            },
            _ if stopping => break,
            _ => {}
        }
    }
}

pub(crate) async fn read_tail(enabled: bool, path: &Path) -> io::Result<(String, bool)> {
    use std::io::SeekFrom;
    use tokio::io::{AsyncReadExt, AsyncSeekExt};

    if !enabled {
        return Ok((String::new(), false));
    }
    match tokio::fs::File::open(path).await {
        Ok(mut file) => {
            let length = file.metadata().await?.len();
            let start = length - length.min(64 * 1024);
            file.seek(SeekFrom::Start(start)).await?;
            let mut bytes = Vec::new();
            file.take(length - start).read_to_end(&mut bytes).await?;
            let first = if start > 0 {
                bytes
                    .iter()
                    .position(|&b| b == b'\n')
                    .map_or(bytes.len(), |i| i + 1)
            } else {
                0
            };
            Ok((
                String::from_utf8_lossy(&bytes[first..]).into_owned(),
                start > 0,
            ))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok((String::new(), false)),
        Err(error) => Err(error),
    }
}
