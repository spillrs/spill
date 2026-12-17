# spill

A BitTorrent engine and daemon for modern swarms.

Full BitTorrent v2 (BEP 52), hybrid, and classic v1 support—from large datasets,
model weights, S3-backed mirrors, and Ed25519-signed mutable feeds (BEP 46) to
everyday transfers and private swarms. Run spill as a single-user daemon on
Linux and macOS, controlled through the CLI or built-in local web interface, or
embed the same engine in your Rust application without running a separate daemon.

## Run the client

[Install spill](install.md), then follow the [quickstart](quickstart.md) to
start the daemon (or register it with `spill service install`) and add your
first torrent. Use the [CLI and JSON output](cli.md) for interactive control
and automation, or open the [local web interface and HTTP API](web.md) at
`http://127.0.0.1:8080`.

## Embed the engine

The [Rust library guide](library.md) covers dependencies, your Tokio runtime,
one-shot downloads, reusable sessions, progress, recovery, and shutdown.
The [Rust API reference](https://docs.rs/spill) describes the public interfaces.
Applications and agents can use the library directly; no daemon or SQLite
catalog is required.

## Capabilities

- Download and seed v1, v2-only and hybrid `.torrent` files and magnet links.
  V2/hybrid metainfo TCP discovery and daemon lifecycles have been checked
  with libtorrent 2.1.2.0; see [Scope](#scope) for the validation limits.
- Resolve, subscribe to, and publish updatable BEP 46 mutable torrents over
  BEP 44 Ed25519-signed DHT items ([Mutable torrents](mutable-torrents.md)).
- Connect to peers over TCP and uTP (BEP 29).
- Discover peers through HTTP, HTTPS and UDP trackers, the DHT, peer exchange
  (PEX) and local service discovery (LSD); download from HTTP web seeds.
- Use private torrents (BEP 27), with DHT and PEX disabled.
- Select files and priorities, limit transfer rates, and configure daemon seeding
  goals.
- Recover verified progress after restarts using checkpoints and file fingerprints.
- Optionally store and seed verified pieces directly in an S3-compatible bucket
  ([Remote S3 storage](remote-storage.md)).
- Share one peer port over TCP and UDP, with optional NAT-PMP or UPnP mapping.

Read [Torrents](torrents.md), [Mutable torrents](mutable-torrents.md),
[Remote S3 storage](remote-storage.md), [Networking](networking.md), and
[Private trackers](private-trackers.md) for exact behavior.
[Limits and performance](limits.md) documents resource bounds and measured workloads.

## Scope

spill supports Linux and macOS. Both the daemon and [embeddable engine](library.md)
accept v1, v2-only, and hybrid metainfo, magnet links, and HTTP(S) web seeds, with
MSE/PE peer encryption ([Networking](networking.md#peer-encryption)) and optional
BEP 14 local service discovery ([Networking](networking.md#local-service-discovery)).

Interoperability checks cover controlled tests against Transmission 4.1+ and
libtorrent 2.1.2.0 (v1/v2/hybrid TCP transfers, magnets, trackers, DHT, hybrid PEX,
web seeds, and kill/restart recovery). Recorded baselines live in
[`tests/interop/baselines/`](https://github.com/spillrs/spill/tree/main/tests/interop/baselines)
and are not evidence of public-swarm capacity, v2 uTP interoperability, or
universal client compatibility; see [v2 and hybrid torrents](v2.md) and
[Limits and performance](limits.md) for exact coverage and bounds.

The daemon is single-user; its optional web interface defaults to loopback and
has no built-in authentication or TLS. Protect non-loopback bindings with a
firewall, VPN/tailnet, authenticating reverse proxy, or SSH tunnel.

## Documentation versions

The website's `/docs/` guide follows the latest published release. Documentation
in a source checkout describes that checkout. Check `spill --version` and use
the corresponding version in the Rust API reference when integrating an older
release.
