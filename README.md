# spill

A modern torrent client built in Rust.
Run it as a single-user daemon on Linux and macOS, or embed the engine in your
application.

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

Prebuilt binaries are static on Linux x86_64/ARM64 (no glibc version requirement) and
support Apple Silicon and Intel macOS 11+. See the
[installation guide](https://spill.rs/docs/install/) for manual downloads, upgrades,
and service setup. There are no Linux distro packages yet.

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

Downloads default to `~/Downloads`, and the loopback web interface is available at
`http://127.0.0.1:8080` (pass `--no-web` or `--web ADDR` to change). In another
terminal:

```sh
spill add /path/to/file.torrent
spill add 'magnet:?xt=urn:btih:…'
spill list --watch
```

Download a single torrent or magnet and exit without starting a daemon:

```sh
spill download /path/to/file.torrent -o ./downloads
```

See the [quickstart](https://spill.rs/docs/quickstart/).

For automation, use JSON output and `wait` rather than an interactive watch:

```sh
id=$(spill add /path/to/file.torrent)
spill wait "$id"
spill --json list
spill --json get "$id"
spill set "$id" upload_limit=1MiB seed_ratio=2
spill pause --all
spill resume --all
spill remove "$id"              # keep downloaded files
spill logs                      # recent daemon debug.log
spill shutdown
```

Create a torrent from a local file or directory without a running daemon:

```sh
spill create ./payload -a https://tracker.example/announce -o payload.torrent
```

Replace `$id` with the ID printed by `add`, or an unambiguous prefix.
See the [CLI reference](https://spill.rs/docs/cli/) and
[configuration reference](https://spill.rs/docs/configuration/).

## Embed in a Rust application

Use the engine without daemon dependencies:

```sh
cargo add spill --no-default-features
```

The engine runs in your application's Tokio runtime; no daemon process or
catalog is required. Start with the [library guide](https://spill.rs/docs/library/),
[Rust API reference](https://docs.rs/spill), and runnable
[`download`](examples/download.rs) and [`progress`](examples/progress.rs)
examples. The latter demonstrates concurrent, resumable downloads.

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
Interoperability tests against Transmission and scale scenarios are opt-in;
see [`tests/interop/README.md`](tests/interop/README.md).

## License

Apache-2.0. See [`LICENSE`](LICENSE).
