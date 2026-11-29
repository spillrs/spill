# Install

Install spill with the hosted script, a manual release download, or Cargo.
spill is not yet distributed through OS package managers.

## Install with the script (recommended)

```sh
curl -fsSL https://spill.rs/install.sh | sh
spill --version
```

The script installs the latest published release to `~/.local/bin`, checks its
SHA-256 checksum, and replaces the binary atomically. It does not use sudo,
change shell profiles, or start a service. If `spill` is not found, follow the
printed PATH instructions or run `"$HOME/.local/bin/spill"` directly.

Requires `curl`, `tar`, and `sha256sum` or `shasum`. Supported platforms and
binary compatibility are listed below. Inspect or pin the script installation:

```sh
curl -fsSL https://spill.rs/install.sh -o install.sh
# Read install.sh before running it; replace VERSION with a release (no leading v).
sh install.sh --version VERSION --install-dir "$HOME/.local/bin"
```

Stop a running daemon before replacing its binary. Checksums detect corruption,
not a compromised release publisher. For upgrades, also read [Upgrading](#upgrading).

## Install a release binary

Download an archive and `SHA256SUMS` from the
[GitHub Releases](https://github.com/spillrs/spill/releases) page. Archives
contain only `spill`; no Rust toolchain is needed.

| Platform | Archive target | Compatibility |
|---|---|---|
| Linux x86_64 | `x86_64-unknown-linux-gnu` | glibc 2.39 or newer (Ubuntu 24.04 baseline) |
| Linux ARM64 | `aarch64-unknown-linux-gnu` | glibc 2.39 or newer (Ubuntu 24.04 baseline) |
| macOS Apple Silicon | `aarch64-apple-darwin` | Built targeting macOS 11 or newer |

Linux binaries are dynamically linked against glibc, not musl; Alpine and
older distributions should build from source. No Intel macOS binary is
provided; use Cargo or build from source instead. SQLite and the web assets
are embedded in the binary.

Choose a released version and the target from the table:

```sh
version=VERSION # replace with a release version, without the v prefix
target=x86_64-unknown-linux-gnu
archive="spill-${version}-${target}.tar.gz"
base="https://github.com/spillrs/spill/releases/download/v${version}"
curl -fLO "$base/$archive"
curl -fLO "$base/SHA256SUMS"
grep -F "  $archive" SHA256SUMS | sha256sum -c -
tar -xzf "$archive"
sudo install -d /usr/local/bin
sudo install -m 0755 spill /usr/local/bin/spill
```

On macOS, use `shasum -a 256 -c -` instead of `sha256sum -c -`.
The macOS binary is initially unsigned and unnotarized. If Gatekeeper blocks
it, verify the checksum and provenance first, then remove its quarantine
attribute with `xattr -d com.apple.quarantine spill` before installing. Do not
disable Gatekeeper globally. Checksums detect corruption, not a compromised
release account.

Service/config examples are not in the binary archives; download `deploy/` from
the matching [source tag](https://github.com/spillrs/spill/tags), for example:

```sh
version="$(spill --version | awk '{print $2}')"
curl -fsSL "https://github.com/spillrs/spill/archive/refs/tags/v${version}.tar.gz" \
  | tar -xz --strip-components=1 "spill-${version}/deploy"
```

## Install from crates.io

spill supports Linux and macOS and needs a current stable Rust toolchain
(see `rust-toolchain.toml`). SQLite is bundled; no system libraries are
required beyond a C compiler.

```sh
cargo install spill --locked
```

This installs `spill` into Cargo's binary directory, usually `~/.cargo/bin`.
The service examples below expect `/usr/local/bin/spill`; either install the
binary there or change the executable path in the service definition.

## Build from source

```sh
git clone https://github.com/spillrs/spill
cd spill
cargo build --release --locked
sudo install -d /usr/local/bin
sudo install -m 0755 target/release/spill /usr/local/bin/spill
```

The single `spill` binary runs the daemon with `spill serve`; other commands,
such as `spill list`, control the running daemon.

## Run it once

```sh
spill serve
```

Without `--config`, spill uses built-in defaults:

| What | Default |
|---|---|
| State (catalog, lock) | Linux: `~/.local/state/spill`; macOS: `~/Library/Application Support/spill` |
| Downloads | `~/Downloads` |
| Control socket | Linux: `$XDG_RUNTIME_DIR/spill.sock`, otherwise `~/.local/state/spill/spill.sock`; macOS: `~/Library/Application Support/spill/spill.sock` |
| Peer port | `0.0.0.0:6881`, TCP and UDP |
| Web interface | off |

Stop it with Ctrl-C, `SIGTERM` or `spill shutdown`. Shutdown waits for
every torrent to stop cleanly and saves its progress.

To use a config file, pass `--config PATH` (paths *inside* the TOML must be
absolute): `spill serve --config /path/to/spill.toml`. Validate a config without
starting the daemon using `spill serve --config /path/to/spill.toml --check`.
See [Configuration](configuration.md) for every key.

Next: follow the [Quickstart](quickstart.md) to add and manage your first torrent,
or continue below to run spill as a background service.

## macOS

For Cargo/source installs, install Apple's command-line tools
(`xcode-select --install`) and stable Rust. Neither is needed for a release
binary. The binary can run directly with `spill serve`; no systemd or extra
libraries are needed.
State and the control socket live in `~/Library/Application Support/spill`,
and downloads in `~/Downloads`.

To run at login, install the launchd user agent. Stop any manually running
spill first, and unload any other spill service using the same state directory.
The plist is a manual-install template: its executable and `@HOME@` paths must
be replaced, not installed unchanged. Obtain `deploy/` from the matching source
tag, then run from that source directory:

```sh
mkdir -p "$HOME/Library/Application Support/spill" "$HOME/Library/LaunchAgents"
cp deploy/spill-macos.toml "$HOME/Library/Application Support/spill/spill.toml"
agent="$HOME/Library/LaunchAgents/rs.spill.daemon.plist"
cp deploy/spill.plist "$agent"
plutil -replace ProgramArguments.0 -string "$(command -v spill)" "$agent"
plutil -replace ProgramArguments.3 -string "$HOME/Library/Application Support/spill/spill.toml" "$agent"
plutil -replace StandardOutPath -string "$HOME/Library/Application Support/spill/spill.log" "$agent"
plutil -replace StandardErrorPath -string "$HOME/Library/Application Support/spill/spill.log" "$agent"
launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/rs.spill.daemon.plist"
tail -F "$HOME/Library/Application Support/spill/debug.log"
```

The commands set the executable to your installed `spill`, including script
and Cargo installations. launchd does not expand `~`, so the commands substitute
absolute paths. Edit the TOML before loading if needed; its example enables
the web interface on `127.0.0.1:8080` (see [Web security model](web.md#security-model)).
The agent restarts after failure, not clean shutdown. Detailed logs append to
`debug.log` in the state directory. The plist's separate `spill.log` captures
operational stderr, including early startup failures before `debug.log` is created. Retention and rotation of both files are managed
externally; restart the agent after renaming either file so it reopens the path.
See [Logging](configuration.md#logging-logging) for filters. To unload it:

```sh
launchctl bootout "gui/$(id -u)" "$HOME/Library/LaunchAgents/rs.spill.daemon.plist"
```

Allow incoming connections when the macOS application firewall prompts for
spill. See [Troubleshooting](troubleshooting.md) for firewall and file-limit
settings. The Linux-only `tests/interop` harnesses are not supported on macOS.

## Run as a Linux user service (recommended)

Obtain `deploy/` from the matching source tag (see the snippet under
[Install a release binary](#install-a-release-binary)) and run from the directory
containing `deploy/`:

```sh
mkdir -p ~/.config/spill ~/.config/systemd/user
cp deploy/spill-user.toml ~/.config/spill/spill.toml
sed "s|/usr/local/bin/spill|$(command -v spill)|" deploy/spill-user.service \
  > ~/.config/systemd/user/spill.service
```

Review `~/.config/spill/spill.toml` **before** starting the service:
- Built-in default paths are commented out in the template; any path you uncomment
  must be absolute (`~` is not expanded).
- The web interface listens on `127.0.0.1:8080` by default. Set `web_listen = ""`
  on shared machines you do not trust; see [Web security model](web.md#security-model).
- Validate edits with `spill serve --config ~/.config/spill/spill.toml --check`.

Then enable and start the unit:

```sh
systemctl --user daemon-reload
systemctl --user enable --now spill
journalctl --user -u spill -f
```

The user unit lets spill create its configured state directory and socket,
without separate systemd-managed state or runtime directories.
To keep the daemon running after you log out, enable lingering with
`loginctl enable-linger $USER`.

## Run as a Linux system service

`spill.service` and `spill.toml` in the same directory run spill as a dedicated
`spill` account with state in `/var/lib/spill` and the control socket at
`/run/spill/control.sock`:

```sh
sudo useradd --system --user-group --home /var/lib/spill --shell /usr/sbin/nologin spill
sudo install -d -m 0755 /etc/spill
sudo install -m 0644 deploy/spill.toml /etc/spill/spill.toml
sudo install -m 0644 deploy/spill.service /etc/systemd/system/spill.service
sudo systemctl daemon-reload
sudo systemctl enable --now spill
sudo -u spill spill --socket /run/spill/control.sock list
```

The system unit expects `/usr/local/bin/spill`. Install the binary there first;
a user-local script or Cargo binary is not accessible under its `ProtectHome`
sandbox. If you change `download_dir` outside `/var/lib/spill`, list it in
`ReadWritePaths`. Set `SPILL_SOCKET=/run/spill/control.sock` to avoid passing
`--socket` on every command. Because spill is single-user, `spill serve` enforces
umask `0077` in code (downloaded files are created `0600` and directories `0700`
owned by `spill`, regardless of systemd `UMask=`).

## Open the port

Peers, the DHT and UDP trackers all use the listen port, default `6881`, over
both TCP and UDP. Outbound traffic needs no rules. For inbound peers, allow
that port through the host firewall. spill tries automatic NAT-PMP and UPnP
router mapping by default; check `spill health`. If mapping is disabled
(as in the system-service example) or your router refuses, forward the listen
port for TCP and UDP yourself. See [Networking](networking.md#automatic-port-mapping).

## Upgrading

Stop the daemon before upgrading and back up its state directory. On startup,
spill checks the catalog schema version and automatically applies pending
migrations before loading torrents. Schema changes and their version updates
commit together; a failed migration rolls back and stops startup.

Schema version 1 is the supported baseline. Unversioned nonempty catalogs and
catalogs newer than the binary supports are rejected. If startup reports
`unsupported catalog version`, use a compatible spill binary. Do not reset the
version manually. Alternatively, for local torrents you can use a fresh `state_dir` and re-add
them: complete local files are verified and seeded without downloading again,
but partial downloads, traffic totals and timestamps are not recovered. Remote
S3 torrents cannot be recovered from bucket objects alone—use
[`restore-catalog`](cli.md#catalog-backup-and-restore) from a snapshot instead.
Keep the old state directory as a backup.

Incompatible or invalid cached DHT contacts are discarded and rebuilt without
affecting saved torrents.

Next: follow the [Quickstart](quickstart.md) to add and manage torrents.
