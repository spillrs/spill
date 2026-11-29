//! S3 piece transport over reqwest + rustls/ring and SigV4.
//! Torrent layout and durability belong in the writer.

use crate::{
    engine::torrent::telemetry::S3Status,
    protocol::s3::{
        EMPTY_SHA256_HEX, SigningKey, build_request_target, format_amz_date, parse_retry_after,
        sha256_hex_and_base64, sign_v4,
    },
};
use reqwest::{
    Client, StatusCode,
    header::{
        AUTHORIZATION, CONTENT_LENGTH, CONTENT_RANGE, ETAG, HOST, IF_MATCH, RANGE, RETRY_AFTER,
    },
};
use std::{
    collections::{HashMap, VecDeque},
    fmt, io,
    ops::Range,
    sync::{Arc, Mutex, RwLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use url::Url;

const MAX_ATTEMPTS: u32 = 3;
const PUT_TIMEOUT: Duration = Duration::from_secs(60);
const GET_TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const GUARD_CACHE_CAPACITY: usize = 65_536;
const READ_CHUNK_BYTES: u32 = 512 * 1024;
const READ_CACHE_BYTES: usize = 64 * 1024 * 1024;
const READ_CACHE_MAX_ENTRIES: usize = 4096;

#[derive(Default)]
struct GuardCache {
    entries: HashMap<String, ReadGuard>,
    order: VecDeque<String>,
}

impl GuardCache {
    fn get(&self, key: &str) -> Option<ReadGuard> {
        self.entries.get(key).cloned()
    }

    fn insert(&mut self, key: String, guard: ReadGuard) {
        if let Some(existing) = self.entries.get_mut(&key) {
            *existing = guard;
            return;
        }
        if self.entries.len() >= GUARD_CACHE_CAPACITY
            && let Some(evicted) = self.order.pop_front()
        {
            self.entries.remove(&evicted);
        }
        self.order.push_back(key.clone());
        self.entries.insert(key, guard);
    }
}

/// Static or refreshable S3 credentials. Secrets are redacted from `Debug`.
#[derive(Clone, PartialEq, Eq)]
pub struct Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

impl Credentials {
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<String>,
    ) -> Self {
        Self {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token: session_token.filter(|token| !token.is_empty()),
        }
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// The provider guarantee required to safely read committed pieces.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum GuardMode {
    /// Identical single-part writes must return the same strong ETag.
    StableEtag,
    /// Every version referenced by a restorable checkpoint must be retained.
    Version,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize)]
pub enum ReadGuard {
    Etag(String),
    Version(String),
}

#[derive(Clone, Eq, PartialEq, Hash)]
struct ChunkKey {
    key: String,
    guard: ReadGuard,
    offset: u32,
}

#[derive(Clone)]
enum FlightResult {
    Ok(Arc<[u8]>),
    Err(io::ErrorKind, String),
    Cancelled,
}

#[derive(Default)]
struct ReadCache {
    entries: HashMap<ChunkKey, (Arc<[u8]>, u64)>,
    order: VecDeque<(ChunkKey, u64)>,
    bytes: usize,
    tick: u64,
}

impl ReadCache {
    fn get(&mut self, key: &ChunkKey) -> Option<Arc<[u8]>> {
        let (data, stamp) = self.entries.get_mut(key)?;
        self.tick += 1;
        *stamp = self.tick;
        let data = Arc::clone(data);
        self.order.push_back((key.clone(), self.tick));
        self.compact_order();
        Some(data)
    }

    fn insert(&mut self, key: ChunkKey, data: Arc<[u8]>) {
        if data.len() > READ_CACHE_BYTES {
            return;
        }
        if let Some((old, _)) = self.entries.remove(&key) {
            self.bytes -= old.len();
        }
        while self.bytes + data.len() > READ_CACHE_BYTES
            || self.entries.len() >= READ_CACHE_MAX_ENTRIES
        {
            let Some((candidate, stamp)) = self.order.pop_front() else {
                break;
            };
            if self
                .entries
                .get(&candidate)
                .is_some_and(|(_, current)| *current == stamp)
            {
                let (evicted, _) = self.entries.remove(&candidate).expect("present entry");
                self.bytes -= evicted.len();
            }
        }
        self.tick += 1;
        self.bytes += data.len();
        self.order.push_back((key.clone(), self.tick));
        self.entries.insert(key, (data, self.tick));
        self.compact_order();
    }

    fn compact_order(&mut self) {
        if self.order.len() > self.entries.len().max(16) * 4 {
            self.order.retain(|(key, stamp)| {
                self.entries
                    .get(key)
                    .is_some_and(|(_, current)| *current == *stamp)
            });
        }
    }
}

#[derive(Default)]
struct ReadState {
    cache: ReadCache,
    inflight: HashMap<ChunkKey, tokio::sync::watch::Receiver<Option<FlightResult>>>,
}

struct InflightGuard<'a> {
    reads: &'a Mutex<ReadState>,
    key: Option<ChunkKey>,
    tx: Option<tokio::sync::watch::Sender<Option<FlightResult>>>,
}

impl InflightGuard<'_> {
    fn finish(mut self, result: io::Result<Vec<u8>>) -> io::Result<Arc<[u8]>> {
        let key = self.key.take().expect("active flight");
        let tx = self.tx.take().expect("active flight");
        match result {
            Ok(bytes) => {
                let data: Arc<[u8]> = bytes.into();
                {
                    let mut state = self.reads.lock().unwrap();
                    state.inflight.remove(&key);
                    state.cache.insert(key, Arc::clone(&data));
                }
                let _ = tx.send(Some(FlightResult::Ok(Arc::clone(&data))));
                Ok(data)
            }
            Err(error) => {
                self.reads.lock().unwrap().inflight.remove(&key);
                let _ = tx.send(Some(FlightResult::Err(error.kind(), error.to_string())));
                Err(error)
            }
        }
    }
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            self.reads.lock().unwrap().inflight.remove(&key);
        }
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(FlightResult::Cancelled));
        }
    }
}

#[derive(Clone)]
pub struct ObjectStorage {
    inner: Arc<Inner>,
}

struct Inner {
    client: Client,
    endpoint_url: Url,
    region: String,
    path_style: bool,
    credentials: RwLock<Credentials>,
    bucket: String,
    endpoint: String,
    assembly: Arc<super::assembly::Budget>,
    proof_bytes: Arc<tokio::sync::Semaphore>,
    mode: GuardMode,
    read_window: usize,
    get_slots: tokio::sync::Semaphore,
    put_slots: tokio::sync::Semaphore,
    guards: Mutex<GuardCache>,
    reads: Mutex<ReadState>,
}

impl fmt::Debug for ObjectStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStorage")
            .field("endpoint", &self.inner.endpoint)
            .field("region", &self.inner.region)
            .field("bucket", &self.inner.bucket)
            .field("path_style", &self.inner.path_style)
            .field("mode", &self.inner.mode)
            .field("read_window", &self.inner.read_window)
            .field("assembly_bytes", &self.inner.assembly.bytes)
            .finish_non_exhaustive()
    }
}

impl ObjectStorage {
    pub(super) fn endpoint(&self) -> &str {
        &self.inner.endpoint
    }
    pub(super) fn bucket(&self) -> &str {
        &self.inner.bucket
    }
    pub(super) fn assembly(&self) -> &Arc<super::assembly::Budget> {
        &self.inner.assembly
    }
    pub(super) fn proof_bytes(&self) -> &Arc<tokio::sync::Semaphore> {
        &self.inner.proof_bytes
    }
    pub(super) fn mode(&self) -> GuardMode {
        self.inner.mode
    }
    pub(super) fn read_window(&self) -> usize {
        self.inner.read_window
    }

    pub fn new(
        endpoint: Url,
        region: String,
        bucket: String,
        path_style: bool,
        credentials: Credentials,
        ca: Option<Vec<u8>>,
        mode: GuardMode,
    ) -> io::Result<Self> {
        if endpoint.scheme() != "https"
            || !endpoint.has_host()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.path() != "/"
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected an HTTPS S3 origin",
            ));
        }
        if region.is_empty()
            || credentials.access_key_id.is_empty()
            || credentials.secret_access_key.is_empty()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "S3 region and credentials must not be empty",
            ));
        }
        // Validate addressing and bucket syntax eagerly.
        build_request_target(&endpoint, &bucket, "probe", path_style, None)?;
        let client = build_http_client(ca.as_deref())?
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(CONNECT_TIMEOUT)
            .pool_idle_timeout(Duration::from_secs(90))
            .build()
            .map_err(|_| io::Error::other("could not construct S3 HTTP client"))?;
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                endpoint: endpoint.to_string(),
                endpoint_url: endpoint,
                region,
                path_style,
                credentials: RwLock::new(credentials),
                bucket,
                assembly: Arc::new(super::assembly::Budget::new(96 * 1024 * 1024)),
                proof_bytes: Arc::new(tokio::sync::Semaphore::new(48 * 1024 * 1024)),
                mode,
                read_window: crate::engine::profile::MAX_UPLOAD_READS,
                get_slots: tokio::sync::Semaphore::new(64),
                put_slots: tokio::sync::Semaphore::new(64),
                guards: Mutex::default(),
                reads: Mutex::default(),
            }),
        })
    }

    pub(super) fn cached_guard(&self, key: &str) -> Option<ReadGuard> {
        self.inner.guards.lock().unwrap().get(key)
    }

    pub(super) fn cache_guard(&self, key: String, guard: ReadGuard) {
        self.inner.guards.lock().unwrap().insert(key, guard);
    }

    /// Replace credentials for subsequent requests across all clones of this client.
    pub fn set_credentials(&self, credentials: Credentials) -> io::Result<()> {
        if credentials.access_key_id.is_empty() || credentials.secret_access_key.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "S3 credentials must not be empty",
            ));
        }
        *self.inner.credentials.write().unwrap() = credentials;
        Ok(())
    }

    /// Set the shared assembly byte limit before cloning this client for torrents.
    /// Each active piece reserves twice its logical length for blocks and PUT body.
    pub fn with_assembly_bytes(mut self, bytes: u32) -> io::Result<Self> {
        if bytes < 2 || bytes as usize > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid remote assembly byte limit",
            ));
        }
        let inner = Arc::get_mut(&mut self.inner)
            .expect("with_assembly_bytes must be called before cloning ObjectStorage");
        inner.assembly = Arc::new(super::assembly::Budget::new(bytes));
        // A proof read must be able to acquire permits for any admitted piece.
        inner.proof_bytes = Arc::new(tokio::sync::Semaphore::new(bytes as usize / 2));
        Ok(self)
    }

    /// Set the per-torrent read window. Clones still share a maximum of 64
    /// outstanding S3 GETs, including proof reads.
    pub fn with_read_window(mut self, window: usize) -> io::Result<Self> {
        if !(1..=32).contains(&window) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "remote read window must be between 1 and 32",
            ));
        }
        let inner = Arc::get_mut(&mut self.inner)
            .expect("with_read_window must be called before cloning ObjectStorage");
        inner.read_window = window;
        Ok(self)
    }

    pub(super) async fn put(
        &self,
        key: &str,
        body: Vec<u8>,
        stats: &Mutex<S3Status>,
        mut cancel: tokio::sync::watch::Receiver<bool>,
    ) -> io::Result<ReadGuard> {
        let target = build_request_target(
            &self.inner.endpoint_url,
            &self.inner.bucket,
            key,
            self.inner.path_style,
            None,
        )?;
        let bytes = body.len() as u64;
        let (body, payload_hex, checksum) = tokio::task::spawn_blocking(move || {
            let (hex, b64) = sha256_hex_and_base64(&body);
            (body, hex, b64)
        })
        .await
        .map_err(io::Error::other)?;
        if *cancel.borrow() {
            return Err(io::Error::from(io::ErrorKind::Interrupted));
        }

        let work = tokio::time::timeout(PUT_TIMEOUT, async move {
            let mut body = Some(body);
            let mut attempt = 1u32;
            loop {
                let permit = self
                    .inner
                    .put_slots
                    .acquire()
                    .await
                    .expect("open S3 PUT budget");
                let creds = self.inner.credentials.read().unwrap().clone();
                let now = unix_now();
                let (_, amz_date) = format_amz_date(now);
                let mut signed: Vec<(&str, &str)> = vec![
                    ("host", target.host.as_str()),
                    ("x-amz-checksum-sha256", checksum.as_str()),
                    ("x-amz-content-sha256", payload_hex.as_str()),
                    ("x-amz-date", amz_date.as_str()),
                ];
                if let Some(token) = creds.session_token.as_deref() {
                    signed.push(("x-amz-security-token", token));
                }
                let auth = sign_v4(
                    "PUT",
                    &target.canonical_uri,
                    &target.canonical_query,
                    &signed,
                    &payload_hex,
                    &SigningKey {
                        access_key_id: &creds.access_key_id,
                        secret_access_key: &creds.secret_access_key,
                        session_token: creds.session_token.as_deref(),
                        region: &self.inner.region,
                    },
                    now,
                );
                // Move body on the final attempt; clone only when another retry remains.
                // Both copies fit within the 2x logical assembly reservation once Live
                // blocks have been dropped by verified_prefix.
                let payload = if attempt == MAX_ATTEMPTS {
                    body.take().expect("PUT body")
                } else {
                    body.as_ref().expect("PUT body").clone()
                };
                let mut req = self
                    .inner
                    .client
                    .put(target.url.clone())
                    .header(HOST, &target.host)
                    .header("x-amz-checksum-sha256", &checksum)
                    .header("x-amz-content-sha256", &payload_hex)
                    .header("x-amz-date", &amz_date)
                    .header(AUTHORIZATION, auth)
                    .body(payload);
                if let Some(token) = creds.session_token.as_deref() {
                    req = req.header("x-amz-security-token", token);
                }

                let measurement = Attempt::new(stats, Method::Put, attempt > 1, bytes);
                let delay = match req.send().await {
                    Ok(response) => {
                        let status = response.status();
                        if status.is_success() {
                            let echoed = header_str(&response, "x-amz-checksum-sha256");
                            if echoed != Some(checksum.as_str()) {
                                return Err(invalid(
                                    "S3 PUT did not acknowledge its SHA-256 checksum",
                                ));
                            }
                            let guard = match self.inner.mode {
                                GuardMode::StableEtag => header_str(&response, ETAG.as_str())
                                    .filter(|tag| strong_etag(tag))
                                    .map(|tag| ReadGuard::Etag(tag.to_owned()))
                                    .ok_or_else(|| invalid("S3 PUT did not return a strong ETag")),
                                GuardMode::Version => header_str(&response, "x-amz-version-id")
                                    .filter(|id| version(id))
                                    .map(|id| ReadGuard::Version(id.to_owned()))
                                    .ok_or_else(|| {
                                        invalid("S3 PUT did not return an immutable version ID")
                                    }),
                            };
                            return guard;
                        }
                        if is_retryable_status(status) && attempt < MAX_ATTEMPTS {
                            retry_delay_from_response(&response, attempt, now)
                        } else {
                            return Err(status_error("S3 PUT", status));
                        }
                    }
                    Err(error) => {
                        if attempt < MAX_ATTEMPTS {
                            backoff_delay(attempt)
                        } else {
                            return Err(transport_error("S3 PUT", &error));
                        }
                    }
                };
                drop(measurement);
                drop(permit);
                tokio::time::sleep(delay).await;
                attempt += 1;
            }
        });
        tokio::select! {
            biased;
            _ = cancel.wait_for(|&canceled| canceled) => Err(io::Error::from(io::ErrorKind::Interrupted)),
            result = work => result.map_err(|_| timed_out("S3 PUT"))?,
        }
    }

    pub(super) async fn get(
        &self,
        key: &str,
        guard: &ReadGuard,
        stored_len: u32,
        range: Range<u32>,
        stats: &Mutex<S3Status>,
        proof: bool,
    ) -> io::Result<Vec<u8>> {
        if range.is_empty() || range.end > stored_len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid S3 object range",
            ));
        }
        let valid_guard = match (self.inner.mode, guard) {
            (GuardMode::StableEtag, ReadGuard::Etag(tag)) => strong_etag(tag),
            (GuardMode::Version, ReadGuard::Version(id)) => version(id),
            _ => false,
        };
        if !valid_guard {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid S3 read guard",
            ));
        }
        if !proof {
            let offset = range.start;
            let len = range.end - offset;
            let chunk_start = (offset / READ_CHUNK_BYTES) * READ_CHUNK_BYTES;
            let chunk_end = chunk_start.saturating_add(READ_CHUNK_BYTES).min(stored_len);
            if range.end <= chunk_end {
                let local_start = (offset - chunk_start) as usize;
                let local_end = (range.end - chunk_start) as usize;
                let chunk_key = ChunkKey {
                    key: key.to_owned(),
                    guard: guard.clone(),
                    offset: chunk_start,
                };
                let block_len = crate::engine::profile::BLOCK_LEN;
                let aligned = offset.is_multiple_of(block_len)
                    && (len == block_len || range.end == stored_len);
                if !aligned {
                    if let Some(data) = self.inner.reads.lock().unwrap().cache.get(&chunk_key)
                        && data.len() >= local_end
                    {
                        return Ok(data[local_start..local_end].to_vec());
                    }
                    return self
                        .fetch_range(key, guard, stored_len, range, stats, false)
                        .await;
                }
                return tokio::time::timeout(GET_TIMEOUT, async {
                    enum Flight {
                        Hit(Arc<[u8]>),
                        Follow(tokio::sync::watch::Receiver<Option<FlightResult>>),
                        Lead(tokio::sync::watch::Sender<Option<FlightResult>>),
                    }
                    loop {
                        let flight = {
                            let mut state = self.inner.reads.lock().unwrap();
                            if let Some(data) = state.cache.get(&chunk_key)
                                && data.len() >= local_end
                            {
                                Flight::Hit(data)
                            } else if let Some(rx) = state.inflight.get(&chunk_key) {
                                Flight::Follow(rx.clone())
                            } else {
                                let (tx, rx) = tokio::sync::watch::channel(None);
                                state.inflight.insert(chunk_key.clone(), rx);
                                Flight::Lead(tx)
                            }
                        };
                        match flight {
                            Flight::Hit(data) => return Ok(data[local_start..local_end].to_vec()),
                            Flight::Follow(mut rx) => {
                                let Ok(outcome) = rx.wait_for(Option::is_some).await else {
                                    continue;
                                };
                                match outcome.as_ref().expect("populated flight result") {
                                    FlightResult::Ok(data) if data.len() >= local_end => {
                                        return Ok(data[local_start..local_end].to_vec());
                                    }
                                    FlightResult::Ok(_) => {
                                        return Err(invalid(
                                            "S3 GET cached chunk shorter than requested range",
                                        ));
                                    }
                                    FlightResult::Err(kind, message) => {
                                        return Err(io::Error::new(*kind, message.clone()));
                                    }
                                    FlightResult::Cancelled => continue,
                                }
                            }
                            Flight::Lead(tx) => {
                                let guard_flight = InflightGuard {
                                    reads: &self.inner.reads,
                                    key: Some(chunk_key.clone()),
                                    tx: Some(tx),
                                };
                                let result = self
                                    .fetch_range(
                                        key,
                                        guard,
                                        stored_len,
                                        chunk_start..chunk_end,
                                        stats,
                                        false,
                                    )
                                    .await;
                                let data = guard_flight.finish(result)?;
                                return Ok(data[local_start..local_end].to_vec());
                            }
                        }
                    }
                })
                .await
                .map_err(|_| timed_out("S3 GET"))?;
            }
        }
        self.fetch_range(key, guard, stored_len, range, stats, proof)
            .await
    }

    async fn fetch_range(
        &self,
        key: &str,
        guard: &ReadGuard,
        stored_len: u32,
        range: Range<u32>,
        stats: &Mutex<S3Status>,
        proof: bool,
    ) -> io::Result<Vec<u8>> {
        let offset = range.start;
        let last = range.end - 1;
        let len = range.end - offset;
        let method = if proof { Method::ProofGet } else { Method::Get };
        let (if_match, version_id) = match (self.inner.mode, guard) {
            (GuardMode::StableEtag, ReadGuard::Etag(tag)) => (Some(tag.as_str()), None),
            (GuardMode::Version, ReadGuard::Version(id)) => (None, Some(id.as_str())),
            _ => unreachable!("read guard validated before fetch_range"),
        };
        let target = build_request_target(
            &self.inner.endpoint_url,
            &self.inner.bucket,
            key,
            self.inner.path_style,
            version_id,
        )?;
        let range_header = format!("bytes={offset}-{last}");

        tokio::time::timeout(GET_TIMEOUT, async {
            let mut attempt = 1u32;
            loop {
                let permit = self
                    .inner
                    .get_slots
                    .acquire()
                    .await
                    .expect("open S3 GET budget");
                let creds = self.inner.credentials.read().unwrap().clone();
                let now = unix_now();
                let (_, amz_date) = format_amz_date(now);
                let mut signed: Vec<(&str, &str)> = vec![
                    ("host", target.host.as_str()),
                    ("range", range_header.as_str()),
                    ("x-amz-content-sha256", EMPTY_SHA256_HEX),
                    ("x-amz-date", amz_date.as_str()),
                ];
                if let Some(tag) = if_match {
                    signed.push(("if-match", tag));
                }
                if let Some(token) = creds.session_token.as_deref() {
                    signed.push(("x-amz-security-token", token));
                }
                let auth = sign_v4(
                    "GET",
                    &target.canonical_uri,
                    &target.canonical_query,
                    &signed,
                    EMPTY_SHA256_HEX,
                    &SigningKey {
                        access_key_id: &creds.access_key_id,
                        secret_access_key: &creds.secret_access_key,
                        session_token: creds.session_token.as_deref(),
                        region: &self.inner.region,
                    },
                    now,
                );
                let mut req = self
                    .inner
                    .client
                    .get(target.url.clone())
                    .header(HOST, &target.host)
                    .header(RANGE, &range_header)
                    .header("x-amz-content-sha256", EMPTY_SHA256_HEX)
                    .header("x-amz-date", &amz_date)
                    .header(AUTHORIZATION, auth);
                if let Some(tag) = if_match {
                    req = req.header(IF_MATCH, tag);
                }
                if let Some(token) = creds.session_token.as_deref() {
                    req = req.header("x-amz-security-token", token);
                }

                let mut measurement = Attempt::new(stats, method, attempt > 1, 0);
                let retry_after = match req.send().await {
                    Ok(mut response) => {
                        let status = response.status();
                        if status == StatusCode::PARTIAL_CONTENT {
                            check_range(&response, guard, offset, last, stored_len, len)?;
                            match read_exact_body(
                                &mut response,
                                len as usize,
                                &mut measurement.bytes,
                            )
                            .await
                            {
                                Ok(body) => return Ok(body),
                                Err(BodyError::Permanent(error)) => return Err(error),
                                Err(BodyError::Transient(error)) => {
                                    if attempt == MAX_ATTEMPTS {
                                        return Err(error);
                                    }
                                    backoff_delay(attempt)
                                }
                            }
                        } else if status.is_success() {
                            return Err(invalid("S3 ranged GET did not return HTTP 206"));
                        } else if is_retryable_status(status) && attempt < MAX_ATTEMPTS {
                            retry_delay_from_response(&response, attempt, now)
                        } else {
                            return Err(status_error("S3 GET", status));
                        }
                    }
                    Err(error) => {
                        if attempt == MAX_ATTEMPTS {
                            return Err(transport_error("S3 GET", &error));
                        }
                        backoff_delay(attempt)
                    }
                };
                drop(measurement);
                drop(permit);
                tokio::time::sleep(retry_after).await;
                attempt += 1;
            }
        })
        .await
        .map_err(|_| timed_out("S3 GET"))?
    }
}

enum BodyError {
    Transient(io::Error),
    Permanent(io::Error),
}

async fn read_exact_body(
    response: &mut reqwest::Response,
    expected: usize,
    counted: &mut u64,
) -> Result<Vec<u8>, BodyError> {
    let mut body = Vec::with_capacity(expected);
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                *counted += chunk.len() as u64;
                if chunk.len() > expected - body.len() {
                    return Err(BodyError::Permanent(invalid(
                        "S3 GET body exceeded requested range",
                    )));
                }
                body.extend_from_slice(&chunk);
            }
            Ok(None) => {
                if body.len() != expected {
                    return Err(BodyError::Transient(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "S3 GET body shorter than requested range",
                    )));
                }
                return Ok(body);
            }
            Err(_) => {
                return Err(BodyError::Transient(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "S3 GET body stream interrupted",
                )));
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Method {
    Put,
    Get,
    ProofGet,
}

// Record on drop so a timeout or cancellation cannot erase an attempt.
struct Attempt<'a> {
    stats: &'a Mutex<S3Status>,
    method: Method,
    retry: bool,
    started: tokio::time::Instant,
    bytes: u64,
}

impl<'a> Attempt<'a> {
    fn new(stats: &'a Mutex<S3Status>, method: Method, retry: bool, bytes: u64) -> Self {
        Self {
            stats,
            method,
            retry,
            started: tokio::time::Instant::now(),
            bytes,
        }
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed().as_micros() as u64;
        let mut stats = self.stats.lock().unwrap();
        let record = |counter: &mut crate::engine::torrent::telemetry::S3RequestStatus| {
            counter.requests += 1;
            counter.retries += u64::from(self.retry);
            counter.bytes += self.bytes;
            counter.latency_total_us += elapsed;
            counter.latency_max_us = counter.latency_max_us.max(elapsed);
        };
        match self.method {
            Method::Put => record(&mut stats.put),
            Method::Get => record(&mut stats.get),
            Method::ProofGet => {
                record(&mut stats.get);
                record(&mut stats.proof_get);
            }
        }
    }
}

fn build_http_client(ca: Option<&[u8]>) -> io::Result<reqwest::ClientBuilder> {
    let Some(pem) = ca else {
        return Ok(crate::http::client());
    };
    let text = std::str::from_utf8(pem)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "CA bundle must be UTF-8 PEM"))?;
    let mut roots = rustls::RootCertStore::empty();
    let mut count = 0usize;
    let mut rest = text;
    while let Some((_, after_begin)) = rest.split_once("-----BEGIN CERTIFICATE-----") {
        let Some((body, after_end)) = after_begin.split_once("-----END CERTIFICATE-----") else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unterminated PEM certificate block",
            ));
        };
        let compact: String = body.chars().filter(|c| !c.is_ascii_whitespace()).collect();
        let der = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, compact)
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid PEM certificate base64",
                )
            })?;
        roots
            .add(rustls::pki_types::CertificateDer::from(der))
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid X.509 certificate in CA bundle",
                )
            })?;
        count += 1;
        rest = after_end;
    }
    if count == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "CA bundle contained no PEM certificates",
        ));
    }
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("ring supports default TLS versions")
    .with_root_certificates(roots)
    .with_no_client_auth();
    Ok(reqwest::Client::builder()
        .tls_backend_preconfigured(tls)
        .http1_only()
        .no_proxy())
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn header_str<'a>(response: &'a reqwest::Response, name: &str) -> Option<&'a str> {
    response.headers().get(name)?.to_str().ok()
}

fn strong_etag(tag: &str) -> bool {
    let Some(inner) = tag.strip_prefix('"').and_then(|s| s.strip_suffix('"')) else {
        return false;
    };
    !inner.is_empty()
        && inner
            .bytes()
            .all(|b| b == 0x21 || (0x23..=0x7e).contains(&b))
}

fn version(id: &str) -> bool {
    !id.is_empty() && id != "null" && id.bytes().all(|b| b.is_ascii_graphic())
}

fn check_range(
    reply: &reqwest::Response,
    guard: &ReadGuard,
    first: u32,
    last: u32,
    total: u32,
    len: u32,
) -> io::Result<()> {
    let expected = format!("bytes {first}-{last}/{total}");
    let content_length =
        header_str(reply, CONTENT_LENGTH.as_str()).and_then(|s| s.parse::<u64>().ok());
    if header_str(reply, CONTENT_RANGE.as_str()) != Some(expected.as_str())
        || content_length != Some(u64::from(len))
    {
        return Err(invalid("S3 GET returned a different range or object size"));
    }
    let matched = match guard {
        ReadGuard::Etag(tag) => header_str(reply, ETAG.as_str()) == Some(tag.as_str()),
        ReadGuard::Version(id) => header_str(reply, "x-amz-version-id") == Some(id.as_str()),
    };
    if !matched {
        return Err(invalid("S3 GET returned a different object guard"));
    }
    Ok(())
}

fn is_retryable_status(status: StatusCode) -> bool {
    matches!(status.as_u16(), 429 | 500 | 502 | 503 | 504)
}

fn backoff_delay(attempt: u32) -> Duration {
    Duration::from_millis(100 << (attempt - 1))
}

fn retry_delay_from_response(
    response: &reqwest::Response,
    attempt: u32,
    now_unix_secs: u64,
) -> Duration {
    header_str(response, RETRY_AFTER.as_str())
        .and_then(|header| parse_retry_after(header, now_unix_secs))
        .unwrap_or_else(|| backoff_delay(attempt))
}

fn status_error(op: &str, status: StatusCode) -> io::Error {
    let kind = match status.as_u16() {
        401 | 403 => io::ErrorKind::PermissionDenied,
        404 => io::ErrorKind::NotFound,
        412 => io::ErrorKind::InvalidData,
        _ => io::ErrorKind::Other,
    };
    io::Error::new(kind, format!("{op}: HTTP {}", status.as_u16()))
}

fn transport_error(op: &str, error: &reqwest::Error) -> io::Error {
    if error.is_timeout() {
        return timed_out(op);
    }
    // Avoid including signed request headers, credentials or provider bodies.
    io::Error::other(format!("{op}: request failed before a usable response"))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn timed_out(op: &str) -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, format!("{op} deadline expired"))
}
