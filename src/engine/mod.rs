//! The shared engine for the spill daemon and embedded applications.
//!
//! Start with [`download`] for one-shot transfers or [`session::Session`] for
//! reusable networking, concurrent torrents, progress, and recovery. Networking
//! policy is explicit; sessions do not enable DHT without caller consent.
//! Only hash-verified pieces are served. Verification, durable storage, socket
//! writes, and remote receipt are distinct. Shutdown joins owned work before
//! releasing a destination. See the [library guide](https://spill.rs/docs/library/).

#![warn(unreachable_pub)]

pub(in crate::engine) mod bandwidth;
mod bitfield;
pub(in crate::engine) mod core;
#[cfg(unix)]
pub mod create;
pub(in crate::engine) mod dht;
pub(in crate::engine) mod discovery;
mod identity;
mod network;
pub(in crate::engine) mod peer_io;
pub mod profile;
#[cfg(unix)]
pub mod provisioning;
pub mod selection;
pub mod session;
pub mod settings;
pub mod storage;
pub mod torrent;
mod transfer_stats;
mod webseed;

pub use self::profile::{AdmissionError, AdmissionLimit, Profile, parse, parse_owned};
pub use self::selection::{FilePriority, FileSelection};
pub use self::session::{
    DhtOptions, InspectOptions, Limits, NetworkOptions, PeerEncryption, Session,
};
pub use self::settings::TorrentSettings;
pub use self::torrent::{
    Destination, Persistence, RecoveryState, RunPolicy, TorrentExit, TorrentHandle, TorrentOptions,
    TorrentOutcome, TorrentPhase, TorrentProgress, TorrentSource, TorrentStatus,
};

pub(in crate::engine) async fn next_ready<F: std::future::Future>(
    mut futures: impl Iterator<Item = F>,
) -> F::Output {
    use std::{future::poll_fn, pin::pin, task::Poll};

    let Some(first) = futures.next() else {
        return std::future::pending().await;
    };
    let Some(second) = futures.next() else {
        return first.await;
    };
    if let Some(third) = futures.next() {
        let mut boxed: Vec<_> = [first, second, third]
            .into_iter()
            .chain(futures)
            .map(Box::pin)
            .collect();
        return poll_fn(|cx| {
            for future in &mut boxed {
                if let Poll::Ready(result) = future.as_mut().poll(cx) {
                    return Poll::Ready(result);
                }
            }
            Poll::Pending
        })
        .await;
    }
    let mut first = pin!(first);
    let mut second = pin!(second);
    poll_fn(|cx| {
        if let Poll::Ready(result) = first.as_mut().poll(cx) {
            return Poll::Ready(result);
        }
        second.as_mut().poll(cx)
    })
    .await
}

/// Run blocking work owned by `slot`: if this future is dropped, the running job
/// stays in the slot so cleanup can still join it with `join_blocking`.
pub(in crate::engine) async fn run_blocking<T: Send + 'static>(
    slot: &mut Option<tokio::task::JoinHandle<std::io::Result<T>>>,
    job: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<T> {
    let running = slot.insert(tokio::task::spawn_blocking(job));
    let result = running.await.map_err(std::io::Error::other).and_then(|r| r);
    *slot = None;
    result
}

pub(in crate::engine) async fn join_blocking<T>(
    slot: &mut Option<tokio::task::JoinHandle<std::io::Result<T>>>,
) -> std::io::Result<()> {
    let Some(running) = slot else {
        return Ok(());
    };
    let result = running.await.map_err(std::io::Error::other).and_then(|r| r);
    *slot = None;
    result.map(drop)
}

/// Download wanted content and join cleanup in a caller-owned Tokio runtime.
/// Uses an ephemeral dual-stack listener (falling back to IPv4 if IPv6 is
/// unavailable), default DHT routers, no port mapping and no LAN permission.
/// Dropping this future requests stop but cannot join cleanup;
/// use an explicit [`session::Session`] when cleanup proof is needed after a timeout.
///
/// The destination root must exist. This function stores no recovery record;
/// repeating it after interruption cannot reopen unauthorized partial files.
/// Use [`torrent::Persistence`] and [`torrent::Destination::Recover`] for that.
/// Returns an error for incomplete transfers or failed cleanup, not just failed I/O.
pub async fn download(
    source: torrent::TorrentSource,
    destination: torrent::Destination,
) -> std::io::Result<()> {
    let dual_stack = session::NetworkOptions {
        listen: std::net::SocketAddr::from((std::net::Ipv6Addr::UNSPECIFIED, 0)),
        dht: Some(session::DhtOptions::default()),
        ..Default::default()
    };
    let session = match session::Session::bind(dual_stack, session::Limits::default()).await {
        Ok(session) => session,
        Err(error)
            if session::ipv6_dual_stack_unavailable(&error)
                || error.kind() == std::io::ErrorKind::AddrInUse =>
        {
            session::Session::bind(
                session::NetworkOptions {
                    dht: Some(session::DhtOptions::default()),
                    ..Default::default()
                },
                session::Limits::default(),
            )
            .await?
        }
        Err(error) => return Err(error),
    };
    let result = async {
        let mut options = torrent::TorrentOptions::new(source, destination);
        options.run = torrent::RunPolicy::UntilComplete;
        let handle = session.admit(options)?;
        handle.outcome().await.require_complete()
    }
    .await;
    let shutdown = session.shutdown().await;
    result.and(shutdown)
}
