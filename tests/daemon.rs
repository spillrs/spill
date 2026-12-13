mod common;
#[allow(dead_code)]
#[path = "common/metadata_peer.rs"]
mod metadata_peer;
#[path = "common/payload.rs"]
mod payload;
#[allow(dead_code)]
#[path = "common/v2_peer.rs"]
mod v2_peer;

#[path = "daemon/accounting.rs"]
mod accounting;
#[path = "daemon/cli.rs"]
mod cli;
#[path = "daemon/config.rs"]
mod config;
#[path = "daemon/create.rs"]
mod create;
#[path = "daemon/dht_ipv6.rs"]
mod dht_ipv6;
#[path = "daemon/discovery.rs"]
mod discovery;
#[path = "daemon/hybrid_magnets.rs"]
mod hybrid_magnets;
#[path = "daemon/lifecycle.rs"]
mod lifecycle;
#[path = "daemon/peers.rs"]
mod peers;
#[cfg(unix)]
#[path = "daemon/port_mapping.rs"]
mod port_mapping;
#[path = "daemon/private_trackers.rs"]
mod private_trackers;
#[path = "daemon/remote_storage.rs"]
mod remote_storage;
#[path = "daemon/requests.rs"]
mod requests;
#[path = "daemon/selection.rs"]
mod selection;
#[path = "daemon/storage.rs"]
mod storage;
#[path = "daemon/transport/mod.rs"]
mod transport;
#[path = "daemon/udp_trackers.rs"]
mod udp_trackers;
#[path = "daemon/urls.rs"]
mod urls;
#[path = "daemon/v2.rs"]
mod v2;
#[cfg(unix)]
#[path = "daemon/watch.rs"]
mod watch;
#[path = "daemon/web.rs"]
mod web;
#[path = "daemon/web_seeds.rs"]
mod web_seeds;
#[cfg(windows)]
#[path = "daemon/windows.rs"]
mod windows;
