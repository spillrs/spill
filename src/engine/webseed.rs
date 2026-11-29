//! BEP 19 HTTP(S) range sources, explicitly authorized independently of trackers.
//! A tracked peer adapter feeds the normal request, hash, retry and storage path.
//! Parallel mirrors share bounded request/storage budgets and tracker HTTP egress policy.
use crate::engine::peer_io::{ConnectionId, Frame, PeerEvent};
use crate::protocol::{
    bencode::Value,
    metainfo::{FileKind, OwnedMetainfo},
    peer::message::{BlockRequest, Message},
};
use reqwest::{Client, header};
use std::{collections::VecDeque, io};
use tokio::{sync::mpsc, time::timeout};
use url::Url;

pub(in crate::engine) const MAX_ACTIVE: usize = 16;

pub(in crate::engine) struct WebSeeds {
    allow_local_network: bool,
    urls: VecDeque<Url>,
    pub(in crate::engine) active: Vec<ConnectionId>,
}
impl WebSeeds {
    pub(in crate::engine) fn new(
        meta: &OwnedMetainfo,
        allow_local_network: bool,
    ) -> io::Result<Self> {
        let document = meta.decode_document();
        let values: Vec<_> = match document.get(b"url-list").map(|n| n.value()) {
            None => Vec::new(),
            Some(Value::Bytes(bytes)) => vec![*bytes],
            Some(Value::List(list)) => list
                .iter()
                .take(crate::engine::profile::MAX_WEB_SEEDS)
                .filter_map(|n| match n.value() {
                    Value::Bytes(b) => Some(*b),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        };
        let mut urls = VecDeque::new();
        let mut bytes = 0usize;
        for raw in values
            .into_iter()
            .take(crate::engine::profile::MAX_WEB_SEEDS)
        {
            if raw.len() > crate::engine::profile::MAX_URL_BYTES {
                continue;
            }
            bytes = bytes.saturating_add(raw.len());
            if bytes > crate::engine::profile::MAX_TOTAL_URL_BYTES {
                break;
            }
            let Ok(text) = std::str::from_utf8(raw) else {
                continue;
            };
            let Ok(url) = Url::parse(text) else {
                continue;
            };
            if valid(&url)
                && (!meta.layout().is_multi_file() || url.path().ends_with('/'))
                && !urls.contains(&url)
            {
                urls.push_back(url);
            }
        }
        tracing::debug!(sources = urls.len(), "web_seed_policy");
        Ok(Self {
            allow_local_network,
            urls,
            active: Vec::new(),
        })
    }
    pub(in crate::engine) fn next(&mut self, meta: OwnedMetainfo) -> Option<Seed> {
        Some(Seed {
            url: self.urls.pop_front()?,
            meta,
            allow_local_network: self.allow_local_network,
        })
    }
    pub(in crate::engine) fn push_front(&mut self, url: Url) {
        self.urls.push_front(url);
    }
}

pub(in crate::engine) struct Seed {
    url: Url,
    meta: OwnedMetainfo,
    allow_local_network: bool,
}
impl Seed {
    pub(in crate::engine) fn url(&self) -> &str {
        self.url.as_str()
    }
    pub(in crate::engine) fn parsed_url(&self) -> Url {
        self.url.clone()
    }
    pub(in crate::engine) async fn run(
        self,
        connection: ConnectionId,
        mut commands: mpsc::Receiver<crate::engine::peer_io::Outbound>,
        events: &mpsc::Sender<PeerEvent>,
        capacity_changed: &tokio::sync::Notify,
    ) -> io::Result<()> {
        if !crate::engine::network::http_destination_allowed(&self.url, self.allow_local_network) {
            return Err(invalid("web seed destination not allowed"));
        }
        let client = crate::engine::network::http_client(self.allow_local_network)
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .connect_timeout(crate::engine::profile::CONNECT_TIMEOUT)
            .pool_max_idle_per_host(1)
            .build()
            .map_err(transport)?;
        events
            .send(PeerEvent::Handshake {
                connection,
                reserved: [0; 8],
                peer_id: [0; 20],
                info_hash: self.meta.info_hash().wire_key(),
                encryption: None,
            })
            .await
            .map_err(closed)?;
        let count = self.meta.layout().piece_count();
        let mut bits = vec![255; count.div_ceil(8) as usize];
        if !count.is_multiple_of(8)
            && let Some(last) = bits.last_mut()
        {
            *last <<= 8 - count % 8;
        }
        self.emit(connection, events, Message::Bitfield(&bits))
            .await?;
        self.emit(connection, events, Message::Unchoke).await?;
        let mut pending = VecDeque::new();
        loop {
            let mut received = false;
            if pending.is_empty() {
                let Some(bytes) = commands.recv().await else {
                    return Ok(());
                };
                self.command(&bytes, &mut pending)?;
                received = true;
            }
            // Drain only the bounded transport queue; coalesce contiguous requests
            // from the same piece, never reading ahead beyond picker admission.
            for _ in 0..crate::engine::profile::WEB_SEED_MAX_REQUESTS {
                let Ok(bytes) = commands.try_recv() else {
                    break;
                };
                self.command(&bytes, &mut pending)?;
                received = true;
            }
            if received {
                capacity_changed.notify_one();
            }
            let Some(first) = pending.pop_front() else {
                continue;
            };
            let mut batch = vec![first];
            let mut length = first.length;
            while let Some(next) = pending.front() {
                if next.index != first.index || next.begin != first.begin + length {
                    break;
                }
                length = length
                    .checked_add(next.length)
                    .ok_or_else(|| invalid("web seed range overflow"))?;
                batch.push(pending.pop_front().expect("front"));
            }
            let range = self
                .meta
                .layout()
                .piece_range(first.index)
                .ok_or_else(|| invalid("invalid web seed piece"))?;
            let start = range.start + u64::from(first.begin);
            self.stream_batch(&client, connection, events, &batch, start, length)
                .await?;
        }
    }
    fn command(
        &self,
        bytes: &crate::engine::peer_io::Outbound,
        pending: &mut VecDeque<BlockRequest>,
    ) -> io::Result<()> {
        let message = bytes
            .message(crate::engine::profile::MAX_FRAME_LENGTH)
            .map_err(|_| invalid("invalid web seed command"))?;
        match message {
            Message::Request(request) => {
                message
                    .validate_layout(self.meta.layout(), crate::engine::profile::BLOCK_LEN, false)
                    .map_err(|_| invalid("invalid web seed request"))?;
                if pending.len() >= crate::engine::profile::WEB_SEED_MAX_REQUESTS {
                    return Err(invalid("web seed request queue exhausted"));
                }
                if !pending.contains(&request) {
                    pending.push_back(request);
                }
            }
            Message::Cancel(request) => pending.retain(|r| *r != request),
            _ => {}
        }
        Ok(())
    }
    async fn emit(
        &self,
        connection: ConnectionId,
        events: &mpsc::Sender<PeerEvent>,
        message: Message<'_>,
    ) -> io::Result<()> {
        let frame = Frame::from_message(message, crate::engine::profile::MAX_FRAME_LENGTH)?;
        events
            .send(PeerEvent::Frame { connection, frame })
            .await
            .map_err(closed)
    }
    async fn emit_bytes(
        &self,
        connection: ConnectionId,
        events: &mpsc::Sender<PeerEvent>,
        batch: &[BlockRequest],
        next: &mut usize,
        buf: &mut Vec<u8>,
        mut bytes: &[u8],
    ) -> io::Result<()> {
        while !bytes.is_empty() {
            let request = batch[*next];
            let need = request.length as usize;
            if buf.is_empty() && bytes.len() >= need {
                self.emit(
                    connection,
                    events,
                    Message::Piece {
                        index: request.index,
                        begin: request.begin,
                        block: &bytes[..need],
                    },
                )
                .await?;
                bytes = &bytes[need..];
                *next += 1;
            } else {
                let take = (need - buf.len()).min(bytes.len());
                buf.extend_from_slice(&bytes[..take]);
                bytes = &bytes[take..];
                if buf.len() == need {
                    self.emit(
                        connection,
                        events,
                        Message::Piece {
                            index: request.index,
                            begin: request.begin,
                            block: buf,
                        },
                    )
                    .await?;
                    buf.clear();
                    *next += 1;
                }
            }
        }
        Ok(())
    }
    async fn stream_batch(
        &self,
        client: &Client,
        connection: ConnectionId,
        events: &mpsc::Sender<PeerEvent>,
        batch: &[BlockRequest],
        start: u64,
        length: u32,
    ) -> io::Result<()> {
        const ZEROS: [u8; crate::engine::profile::BLOCK_LEN as usize] =
            [0; crate::engine::profile::BLOCK_LEN as usize];
        if length > crate::engine::profile::MAX_PIECE_LEN {
            return Err(invalid("web seed range budget"));
        }
        let segments = self
            .meta
            .layout()
            .segments(start..start + u64::from(length))
            .ok_or_else(|| invalid("invalid web seed range"))?;
        let mut buf = Vec::with_capacity(crate::engine::profile::BLOCK_LEN as usize);
        let mut next = 0usize;
        for segment in segments {
            if segment.kind == FileKind::Padding {
                let mut left = segment.length as usize;
                while left > 0 {
                    let take = left.min(ZEROS.len());
                    self.emit_bytes(
                        connection,
                        events,
                        batch,
                        &mut next,
                        &mut buf,
                        &ZEROS[..take],
                    )
                    .await?;
                    left -= take;
                }
                continue;
            }
            let file = &self.meta.layout().files()[segment.file_index];
            let url = file_url(&self.url, &self.meta, segment.file_index)?;
            let mut response = open_range(
                client,
                url,
                segment.file_offset,
                segment.length,
                file.length(),
            )
            .await?;
            let mut received = 0u64;
            while let Some(chunk) =
                timeout(crate::engine::profile::REQUEST_TIMEOUT, response.chunk())
                    .await
                    .map_err(|_| invalid("web seed request deadline"))?
                    .map_err(transport)?
            {
                if chunk.len() as u64 > segment.length - received {
                    return Err(invalid("web seed body exceeds requested range"));
                }
                received += chunk.len() as u64;
                self.emit_bytes(connection, events, batch, &mut next, &mut buf, &chunk)
                    .await?;
            }
            if received != segment.length {
                return Err(invalid("short web seed range body"));
            }
        }
        assert!(next == batch.len() && buf.is_empty());
        Ok(())
    }
}
fn valid(url: &Url) -> bool {
    matches!(url.scheme(), "http" | "https")
        && url.host().is_some()
        && url.port_or_known_default().is_some_and(|p| p != 0)
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && url.as_str().len() <= crate::engine::profile::MAX_URL_BYTES
}
fn file_url(base: &Url, meta: &OwnedMetainfo, file: usize) -> io::Result<Url> {
    let mut url = base.clone();
    if meta.layout().is_multi_file() || base.path().ends_with('/') {
        let mut path = base.path().to_owned();
        if meta.layout().is_multi_file() {
            component(&mut path, meta.name());
            path.push('/');
        }
        for (i, part) in meta.layout().files()[file].path().iter().enumerate() {
            if i != 0 {
                path.push('/');
            }
            component(&mut path, part);
        }
        url.set_path(&path);
    }
    if !valid(&url) {
        return Err(invalid("invalid or oversized web seed file URL"));
    }
    Ok(url)
}
fn component(path: &mut String, bytes: &[u8]) {
    const HEX: &[u8] = b"0123456789ABCDEF";
    for &b in bytes {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            path.push(char::from(b));
        } else {
            path.push('%');
            path.push(char::from(HEX[(b >> 4) as usize]));
            path.push(char::from(HEX[(b & 15) as usize]));
        }
    }
}
async fn open_range(
    client: &Client,
    url: Url,
    start: u64,
    length: u64,
    total: u64,
) -> io::Result<reqwest::Response> {
    let end = start + length - 1;
    let response = timeout(
        crate::engine::profile::REQUEST_TIMEOUT,
        client
            .get(url)
            .header(header::RANGE, format!("bytes={start}-{end}"))
            .header(header::ACCEPT_ENCODING, "identity")
            .send(),
    )
    .await
    .map_err(|_| invalid("web seed request deadline"))?
    .map_err(transport)?;
    if response.status() != reqwest::StatusCode::PARTIAL_CONTENT {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "web seed requires HTTP 206 range response, received {}",
                response.status()
            ),
        ));
    }
    // Decompression is disabled: mirrors may label raw .gz payloads as
    // Content-Encoding: x-gzip. Validate the range of wire bytes instead.
    let expected = format!("bytes {start}-{end}/{total}");
    if response
        .headers()
        .get(header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        != Some(expected.as_str())
        || response.content_length().is_some_and(|n| n != length)
    {
        return Err(invalid("invalid web seed range headers"));
    }
    Ok(response)
}
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn transport(error: reqwest::Error) -> io::Error {
    let kind = if error.is_builder() {
        io::ErrorKind::Other
    } else if error.is_timeout() {
        io::ErrorKind::TimedOut
    } else {
        // Reqwest collapses TLS/reset/connect failures into its own error.
        // Keep them remote: raw `Other` means a fatal local fault to peer_io.
        io::ErrorKind::ConnectionAborted
    };
    let error = error.without_url();
    let mut message = error.to_string();
    let mut source = std::error::Error::source(&error);
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    io::Error::new(kind, message)
}
fn closed(_: impl std::fmt::Debug) -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "web seed owner closed")
}
