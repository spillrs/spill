# Install

Install spill with the hosted script, Homebrew (macOS), a manual release download, or Cargo.
There are no Linux distro packages yet.

## Install with the script (recommended)

```sh
curl -fsSL https://spill.rs/install.sh | sh
spill --version
```

The script installs the latest published release to `~/.local/bin`, checks its
SHA-256 checksum, verifies the binary runs on this host, and replaces it
atomically. It does not use sudo, change shell profiles, or start a service. If
`spill` is not found, follow the printed shell-specific `PATH` instructions or
run `"$HOME/.local/bin/spill"` directly.

Requires `curl`, `tar`, and `sha256sum` or `shasum`. Customize the version or
directory with flags (or pass `SPILL_INSTALL_DIR` / `SPILL_VERSION` to `sh`):

```sh
curl -fsSL https://spill.rs/install.sh | sh -s -- --install-dir "$HOME/bin"
```

Or inspect and pin the script before running it:

```sh
curl -fsSL https://spill.rs/install.sh -o install.sh
# Read install.sh before running it; replace VERSION with a release (no leading v).
sh install.sh --version VERSION --install-dir "$HOME/.local/bin"
```

Stop a running daemon before replacing its binary. Checksums detect corruption,
not a compromised release publisher. For upgrades, also read [Upgrading](#upgrading).

## Install with Homebrew (macOS)

On Apple Silicon or Intel Macs, install from the official
[Homebrew tap](https://github.com/spillrs/homebrew-tap):

```sh
brew install spillrs/tap/spill
```

Start spill as a background service at login (no `sudo`):

```sh
brew services start spillrs/tap/spill
spill health
```

The formula installs the prebuilt release binary and manages a per-user
LaunchAgent pointing at `$(brew --prefix)/opt/spill/bin/spill serve` using
spill's built-in defaults (restarting automatically after a crash, while
`spill shutdown` stops cleanly without respawning). If startup fails before
`debug.log` opens, check `$(brew --prefix)/var/log/spill.log`.

Do not run `brew services` and `spill service install` at the same time; if
switching from `spill service install`, run `spill service uninstall` first.

Upgrade and restart:

```sh
brew update
brew upgrade spillrs/tap/spill
brew services restart spillrs/tap/spill
```

Stop and uninstall:

```sh
brew services stop spillrs/tap/spill
brew uninstall spillrs/tap/spill
```

## Install a release binary

Download an archive and `SHA256SUMS` from the
[GitHub Releases](https://github.com/spillrs/spill/releases) page. Archives
contain only `spill`; no Rust toolchain or system libraries are needed.

| Platform | Archive target | Compatibility |
|---|---|---|
| Linux x86_64 | `x86_64-unknown-linux-musl` | Static binary (works across glibc and musl distros) |
| Linux ARM64 | `aarch64-unknown-linux-musl` | Static binary (works across glibc and musl distros) |
| macOS Apple Silicon | `aarch64-apple-darwin` | Built targeting macOS 11 or newer |
| macOS Intel | `x86_64-apple-darwin` | Built targeting macOS 11 or newer |

SQLite and the web assets are embedded in the single `spill` binary.

Choose a released version and the target from the table:

```sh
version=VERSION # replace with a release version, without the v prefix
target=x86_64-unknown-linux-musl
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
a browser-downloaded archive, verify the checksum and provenance first, then
remove its quarantine attribute with `xattr -d com.apple.quarantine spill`
before installing. Do not disable Gatekeeper globally. Checksums detect
corruption, not a compromised release account.

## Install from crates.io

With [`cargo-binstall`](https://github.com/cargo-bins/cargo-binstall), Cargo
fetches the prebuilt release archive directly:

```sh
cargo binstall spill
```

To build from source on Linux or macOS, install current stable Rust and a C
compiler (SQLite is bundled; no other system libraries are needed):

```sh
cargo install spill --locked
```

This installs `spill` into Cargo's binary directory, usually `~/.cargo/bin`.

## Build from source

```sh
git clone https://github.com/spillrs/spill
cd spill
cargo build --release --locked
sudo install -d /usr/local/bin
sudo install -m 0755 target/release/spill /usr/local/bin/spill
```

The single `spill` binary runs the daemon with `spill serve`; other commands,
such as `spill list` or `spill download`, control the daemon or work offline.

## Run it once

```sh
spill serve
```

Without `--config`, spill uses built-in defaults (common overrides also work as
`serve` flags, such as `--download-dir DIR`, `--web ADDR`, or `--no-web`):

| What | Default |
|---|---|
| State (catalog, lock) | Linux: `~/.local/state/spill`; macOS: `~/Library/Application Support/spill` |
| Downloads | `~/Downloads` |
| Control socket | Linux: `$XDG_RUNTIME_DIR/spill.sock`, otherwise `~/.local/state/spill/spill.sock`; macOS: `~/Library/Application Support/spill/spill.sock` |
| Peer port | `[::]:6881`, TCP and UDP (dual-stack; falls back to `0.0.0.0:6881` if IPv6 is unavailable) |
| Web interface | `http://127.0.0.1:8080` (defaults to loopback; `--web ADDR` changes it, `--no-web` or `web_listen = ""` disables it) |

Stop it with Ctrl-C, `SIGTERM` or `spill shutdown`. Shutdown waits for
every torrent to stop cleanly and saves its progress.

To create a starter config file, run `spill config init` (or pass
`--output PATH`, or `-` for stdout). Validate edits without starting the daemon
using `spill serve --config PATH --check`. See [Configuration](configuration.md)
for every key.

Next: follow the [Quickstart](quickstart.md) to add and manage your first torrent,
or continue below to run spill as a background service.

## Run in the background (recommended)

Stop any manually running `spill serve`, then register the built-in user service
using the current `spill` binary (works for script, Cargo, and manual installs):

```sh
spill service install
```

This creates a starter config if one does not exist yet
(`~/.config/spill/spill.toml` on Linux,
`~/Library/Application Support/spill/spill.toml` on macOS), writes the user
service definition referencing your current `spill` binary, and starts it:

- **Linux:** writes `~/.config/systemd/user/spill.service` (`Type=notify`) and
  enables/starts it via `systemctl --user`. To keep it running after logout, run
  `loginctl enable-linger "$USER"`.
- **macOS:** writes `~/Library/LaunchAgents/rs.spill.daemon.plist` and loads it
  via `launchctl bootstrap`. Reinstalling unloads the existing agent first if it
  is loaded. Allow incoming connections if the macOS firewall prompts for spill.

Useful flags and related commands:

```sh
spill service print                     # inspect the generated unit/plist without installing
spill service install --config PATH     # use a specific config file
spill service install --no-start        # write the service file without starting it
spill service uninstall                 # stop/remove the service (keeps config, state, and downloads)
```

Check health and recent logs with `spill health` and `spill logs` (or
`journalctl --user -u spill -f` on Linux). On shared machines you do not trust,
set `web_listen = ""` in the config and restart the service; see
[Web security model](web.md#security-model).

## macOS

For Cargo/source installs, install Apple's command-line tools
(`xcode-select --install`) and current stable Rust. Neither is needed for a
release binary. State and the control socket live in
`~/Library/Application Support/spill`, and downloads in `~/Downloads`.

Use `brew services start spillrs/tap/spill` for Homebrew installs, or
`spill service install` above to install and load a LaunchAgent automatically
for script, Cargo, or manual installs (`spill service print` inspects the plist
first). Do not run both services at once.
Detailed logs append to `~/Library/Application Support/spill/debug.log`, and
launchd stderr goes to `~/Library/Application Support/spill/spill.log`.
Retention and rotation of both files are managed externally; restart the agent
after renaming either file so it reopens the path. See
[Troubleshooting](troubleshooting.md) for firewall and file-limit settings. The
Linux-only `tests/interop` harnesses are not supported on macOS.

## Run as a Linux user service

Use `spill service install` above to write `~/.config/systemd/user/spill.service`
and enable it automatically, or `spill service print` to inspect it first.
To keep the daemon running after you log out, enable lingering with
`loginctl enable-linger "$USER"`.

## Run as a Linux system service

For a dedicated `spill` system account with state in `/var/lib/spill` and the
control socket at `/run/spill/control.sock`, obtain `deploy/` from the matching
[source tag](https://github.com/spillrs/spill/tags):

```sh
version="$(spill --version | awk '{print $2}')"
curl -fsSL "https://github.com/spillrs/spill/archive/refs/tags/v${version}.tar.gz" \
  | tar -xz --strip-components=1 "spill-${version}/deploy"
```

Then install the unit and config:

```sh
sudo useradd --system --user-group --home /var/lib/spill --shell /usr/sbin/nologin spill
sudo usermod -aG spill "$USER"
sudo install -d -m 2775 -o spill -g spill /var/lib/spill-downloads
sudo install -d -m 0755 /etc/spill
sudo install -m 0644 deploy/spill.toml /etc/spill/spill.toml
sudo install -m 0644 deploy/spill.service /etc/systemd/system/spill.service
sudo systemctl daemon-reload
sudo systemctl enable --now spill
# After starting a new login session for the spill group membership:
spill list
```

The system unit expects `/usr/local/bin/spill`. Install the binary there first.
It keeps private daemon state in `/var/lib/spill` (`0700`) and shared downloads
in `/var/lib/spill-downloads` (`2775`), sets `RuntimeDirectoryMode=0750` and
`UMask=0002`, and binds `/run/spill/control.sock` with mode `0660` (`spill:spill`).
Downloaded files are created mode `0664` (directories `0775`) so members of the
`spill` group can access them immediately. Client commands on Linux fall back to
`/run/spill/control.sock` automatically when no user socket is present, so members
of the `spill` group can run `spill` directly without `sudo` or `--socket`.
If you point `download_dir` at another directory (such as `/mnt/...`, `/srv/...`,
or a directory under `/home`), grant the `spill` user or group write access on it
(for example `sudo chgrp spill DIR && sudo chmod 2775 DIR`).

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

Upgrading the binary does not rewrite existing service files or modify permissions
on previously downloaded files:

- Linux user service: regenerate `~/.config/systemd/user/spill.service` (for example to drop an older `UMask=0077`) and restart the running unit:

  ```sh
  spill service install
  systemctl --user restart spill
  ```

- macOS LaunchAgent: re-run `spill service install` to regenerate and reload `~/Library/LaunchAgents/rs.spill.daemon.plist`.
- System services: update `/etc/systemd/system/spill.service` from `deploy/spill.service`
  (or keep your package-managed unit), then run `sudo systemctl daemon-reload && sudo systemctl restart spill`.
  Existing `/etc/spill/spill.toml` paths are preserved.
- Existing downloads keep their original permissions; spill never recursively `chmod`s existing data.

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
