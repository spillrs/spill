# spill

A BitTorrent engine and daemon for modern swarms.

Full BitTorrent v2 (BEP 52), hybrid, and classic v1 support—from large datasets,
model weights, S3-backed mirrors, and Ed25519-signed mutable feeds (BEP 46) to
everyday transfers and private swarms. Run spill as a single-user daemon on
Linux and macOS, or embed the engine directly in a Rust application.

The [user guide](https://spill.rs/docs/) covers the latest published release.
Documentation for this checkout lives in [`docs/`](docs/index.md).

## Install and run

Install a prebuilt binary with the [installation script](https://spill.rs/install.sh):

```sh
curl -fsSL https://spill.rs/install.sh | sh
```

On macOS (Apple Silicon or Intel), you can also install with Homebrew:

```sh
brew install spillrs/tap/spill
brew services start spillrs/tap/spill
```

Or install with Cargo (`cargo-binstall` downloads the prebuilt binary):

```sh
cargo binstall spill
# or build from source:
cargo install spill --locked
```

Prebuilt binaries are static on Linux x86_64/ARM64 (no glibc version requirement)
and support Apple Silicon and Intel macOS 11+. See the
[installation guide](https://spill.rs/docs/install/) for manual downloads,
upgrades, and service setup. There are no Linux distro packages yet.

Run spill in the background at login for script, Cargo, or manual installs
(writes a default config and registers a user systemd unit on Linux or
LaunchAgent on macOS; for Homebrew installs, use `brew services` above instead):

```sh
spill service install
```

Or run the daemon in the foreground:

```sh
spill serve
```

Downloads default to `~/Downloads`, and the loopback web interface is available
at `http://127.0.0.1:8080` (pass `--no-web` or `--web ADDR` to change).

## Usage

### Daemon and scripting

```sh
id=$(spill add /path/to/release.torrent)
spill add 'magnet:?xt=urn:btih:…'
spill list --watch
```

For scripts and agents, use newline-delimited JSON output (`--json`), `wait`,
and typed exit codes:

```sh
id=$(spill add /path/to/release.torrent)
spill wait "$id" --timeout 3600
spill --json list
spill --json get "$id"
spill set "$id" upload_limit=1MiB seed_ratio=2
spill pause --all
spill resume --all
spill remove "$id"              # keep downloaded files
spill logs                      # recent daemon debug.log
spill shutdown
```

Replace `$id` with the ID printed by `add`, or an unambiguous prefix.

### Standalone tools (no daemon)

Download a single torrent or magnet, create v1/v2/hybrid metainfo, inspect, or
verify existing files without starting a daemon:

```sh
spill download /path/to/release.torrent -o ./downloads --json
spill create ./release -a https://tracker.example/announce --format hybrid -o release.torrent
spill inspect release.torrent --json
spill verify release.torrent --path .
```

### Mutable feeds (BEP 46)

Publish a public v1 or hybrid torrent as an Ed25519-signed DHT feed, ship
updates under the same permanent `magnet:?xs=urn:btpk:…` URI, or subscribe from
another host:

```sh
uri=$(spill publish "$id" --name release-v1)
spill publish "$new_id" --update "$target" --name release-v2

spill subscribe "$uri" --output ./releases --retention delete-payload
spill download "$uri" -o ./latest --json
```

See the [mutable torrents guide](docs/mutable-torrents.md).

### Remote S3 storage

With `[remote_storage]` configured in `spill.toml`, download and seed verified
pieces directly in an S3-compatible bucket (such as AWS S3 or Cloudflare R2),
then reconstruct and verify files locally on any machine:

```sh
spill add dataset-v2.torrent --remote
spill extract "$id" --output ./downloads --config spill.toml
```

See the [remote S3 storage guide](docs/remote-storage.md),
[quickstart](https://spill.rs/docs/quickstart/),
[CLI reference](https://spill.rs/docs/cli/), and
[configuration reference](https://spill.rs/docs/configuration/).

## Embed in a Rust application

Use the engine without CLI, SQLite, or web UI dependencies:

```sh
cargo add spill --no-default-features
```

The engine runs in your application's Tokio runtime with explicit memory and
connection bounds; no daemon process or catalog is required. Start with the
[library guide](https://spill.rs/docs/library/),
[Rust API reference](https://docs.rs/spill), and runnable
[`download`](examples/download.rs) and [`progress`](examples/progress.rs)
examples. The latter demonstrates concurrent, resumable downloads. The
[library guide's runnable examples](docs/library.md#runnable-examples) also
cover seeding from disk or a web mirror, selecting and verifying files, and
inspecting ordinary or mutable magnets.

## Build

```sh
cargo build --release --locked   # target/release/spill
```

Example configs, systemd units, and a launchd agent are in [`deploy/`](deploy).

## Test

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

`cargo test` runs protocol codec tests, daemon end-to-end tests, public-engine
end-to-end tests, and Rust documentation examples without public networking.
Interoperability tests against Transmission and libtorrent, plus scale
scenarios, are opt-in; see [`tests/interop/README.md`](tests/interop/README.md).

## License

Apache-2.0. See [`LICENSE`](LICENSE).
