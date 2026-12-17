# Quickstart

[Install spill](install.md), then start the daemon in the background (creates a
default config and registers a user systemd unit on Linux or LaunchAgent on
macOS):

```sh
spill service install
```

Or run the daemon directly in the foreground (and use a second terminal for the
commands below):

```sh
spill serve
```

Downloads default to `~/Downloads`, and the loopback web interface is available
immediately at <http://127.0.0.1:8080>. Common overrides work directly as
flags—for example `spill serve --download-dir ./downloads --web 127.0.0.1:8081`
or `spill serve --no-web`—or pass a TOML config (`spill config init` writes a
starter file) with `spill serve --config PATH` (validate first with `--check`).
Set `SPILL_SOCKET` or pass `--socket PATH` if you use a different
`control_socket`. Automation should manage `serve` as a persistent process;
check `spill health` before starting another daemon.

## One-shot download (no daemon)

To download a single `.torrent`, magnet link, or HTTP(S) torrent URL and exit
without starting a daemon:

```sh
spill download ~/Downloads/debian.iso.torrent -o ./incoming
```

## Add torrents to the daemon

```sh
spill add ~/Downloads/debian.iso.torrent
spill add 'magnet:?xt=urn:btih:…&tr=udp://tracker.example:1337/announce'
spill add movie.torrent --output ./incoming
```

`add` accepts one or more sources and prints each torrent's hex ID (one line
each, so `id=$(spill add file.torrent)` works directly). Anywhere an ID is
expected you can use any unambiguous prefix (for example `3f2a` below).

## Watch progress

```sh
spill list            # compact table of torrents, progress, rates, ETA, and errors
spill list --watch    # refresh every second; Ctrl-C to stop
spill wait 3f2a       # block until complete (non-zero exit on error or timeout)
spill health          # daemon web UI, paths, listeners, port mapping, and debug log
spill logs -f         # follow recent daemon debug.log
spill get 3f2a        # summary for one torrent
spill --json get 3f2a # full torrent JSON, including peers and trackers
```

A torrent moves through `starting`, `metadata` (magnets only), `recovering`,
`downloading` and `seeding`. See [Torrents](torrents.md) for every state.

## Control torrents

```sh
spill pause 3f2a
spill resume 3f2a
spill pause --all
spill set 3f2a upload_limit=1MiB seed_ratio=2 seed_time=24h
spill files 3f2a
spill set 3f2a 'file_priorities={"1":"skip","0":"high"}'
spill recheck 3f2a
spill remove 3f2a                    # keep downloaded files
spill remove 3f2a --delete-payload   # also delete files spill created
```

Lifecycle commands (`pause`, `resume`, `recheck`, `reannounce`, `remove`)
accept multiple IDs at once (`pause`, `resume`, and `reannounce` also accept
`--all`). For automation, prefer `spill --json list`, `spill --json get ID`,
and `spill wait ID` over `list --watch`, which runs until interrupted. See
[Command line](cli.md) for exit codes and the control protocol. Stop the daemon
with `spill shutdown`.

## Use the web interface

With the daemon running, open <http://127.0.0.1:8080>. The page shows progress,
rates, ratios, ETA, and errors, adds torrents and magnets (including multiple
files or links at once), filters files, and edits settings and file priorities.
To pick another bind address or turn the web interface off, pass
`--web 127.0.0.1:8081` (or e.g. `--web 0.0.0.0:8080` behind a firewall/VPN) or
`--no-web`, or set `web_listen` in a TOML config.
See [Web interface and HTTP API](web.md).

## Next steps

- Customize background service setup or system-wide systemd units: [Install](install.md#run-in-the-background-recommended).
- Explore offline tools (`download`, `create`, `inspect`, `verify`, `extract`) and JSON output: [Command line](cli.md).
- Create, subscribe to, and publish updatable feeds over the DHT: [Mutable torrents (BEP 46)](mutable-torrents.md).
- Store and seed pieces directly in an S3-compatible bucket: [Remote S3 storage](remote-storage.md).
