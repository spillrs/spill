# Command line

```text
spill [--socket PATH] serve [--config PATH] [--check] [OPTIONS]
spill [--json] download SOURCE [-o DIR] [--adopt-partial] [--allow-local-network] [--no-port-mapping] [--dht-bootstrap HOST:PORT]...
spill [--json] config init [--output PATH] [--force]
spill [--json] service install [--config PATH] [--no-start] | print [--config PATH] | uninstall
spill [--json] create [OPTIONS] TARGET
spill [--json] inspect SOURCE
spill [--json] verify FILE.torrent --path DIR
spill [--json] extract ID --output DIR [--config PATH] [--catalog PATH] [--region REGION] [--path-style]
spill [--socket PATH] [--json] [--color WHEN] [--no-progress] COMMAND
spill generate-shell-completion <bash|elvish|fish|powershell|zsh>
spill -V | --version
```

`spill serve` runs the daemon in the foreground, writing operational logs to
stderr (respecting `--color`, `NO_COLOR`, and `CLICOLOR_FORCE`) and appending detailed logs to
`<state_dir>/debug.log`. Pass `--check` to validate configuration without
starting the daemon. Quick flags (`--listen ADDR`, `--web ADDR`, `--no-web`,
`--download-dir DIR`, `--watch-dir DIR`, `--state-dir DIR`, `--socket PATH`,
`--active-downloads N`, `--active-seeds N`) override values from `--config` or
built-in defaults; relative directory and socket flags resolve from the current
directory. When started under systemd with `Type=notify`, `spill serve` signals
readiness over `NOTIFY_SOCKET`. See [Logging](configuration.md#logging-logging)
for filters.

`spill download`, `spill config`, `spill service`, `spill create`,
`spill inspect`, and `spill verify` work without a running daemon.
Client commands talk to a running daemon over its Unix socket. Without `--socket`
(or the `SPILL_SOCKET` environment variable), client commands use:

- Linux: `$XDG_RUNTIME_DIR/spill.sock` (or `~/.local/state/spill/spill.sock`
  when `XDG_RUNTIME_DIR` is unset), falling back to `/run/spill/control.sock`
  when no user socket is present.
- macOS: `~/Library/Application Support/spill/spill.sock`.

Pass `--socket` (or export `SPILL_SOCKET`) if your config sets a different
`control_socket`. `--socket` is accepted for `spill serve` (overriding
`control_socket`) and daemon client commands.

`--json` prints raw JSON response data instead of human-readable text, one
document per line, and prints errors on stderr as `{"error":"…","code":N}`. Use
it for scripts and automation. `--color <auto|always|never>` controls ANSI
styling in human-readable CLI output, help, errors, and foreground daemon logs
(default `auto`, respecting `NO_COLOR`, `CLICOLOR`, and `CLICOLOR_FORCE`; ignored
for `--json` and raw binary/file output). `--no-progress` suppresses progress
output on stderr for `download`, `create`, and `extract`. `--socket`, `--json`,
`--color`, and `--no-progress` can appear before or after the client command.
`-V` and `--version` print the version with build metadata (commit hash, commit
date when available, and target triple). For `create`, `--json` prints the
output path,
`info_hash` (stable ID), `format` (`v1`, `v2` or `hybrid`), `v1` and `v2`
(lowercase hex or null), `total_bytes`, and `piece_count`; progress stays on stderr.

## IDs

A metainfo torrent's stable ID is its 40-digit SHA-1 hash for v1 and hybrid
torrents, or its full 64-digit SHA-256 hash for v2-only torrents. A magnet keeps
its supplied primary ID after resolution. Commands accept the stable ID or any
known full-hash alias, case-insensitively, and any prefix matching exactly one
torrent. Exact matches take precedence; an ambiguous prefix is an input error
that lists matching prefixes.
Both hashes of a hybrid address the same torrent, destination and accounting.
Adding metainfo or a magnet with an already-known hash is a duplicate, even if
the other hash or destination differs. Exception: a magnet with BEP 53 `so`
enables its referenced skipped files in the existing torrent and returns that
ID, preserving other priorities, settings, destination and pause state. No-op
selection updates do not restart the torrent. All supplied hash topics must
already identify the same entry. `add`, `get`, and `--json` output print full
IDs; `list` text mode displays a 12-character prefix for compact columns.

## Commands

### Torrent control

| Command | What it does |
|---|---|
| `add SOURCE... [--output DIR \| --remote] [--adopt-partial] [--paused] [--set KEY=VALUE]...` | Add one or more local `.torrent` files (or `-` for stdin), `magnet:` links, or HTTP(S) torrent URLs. Relative `--output` paths resolve from the current directory; defaults to `download_dir`. `--remote` stores verified pieces in the configured [`[remote_storage]`](configuration.md#remote-s3-storage-remote_storage) bucket instead of local files (cannot be combined with `--output` or `--adopt-partial`). `--adopt-partial` opts into adopting an existing partial directory in place (verifying matching pieces, repairing mismatched/truncated files, and downloading missing ones); unlike read-only complete-seed adoption, this records a writable destination binding that grants `remove --delete-payload` authority and refuses symlinks and hard-linked files. `--paused` prevents startup; repeated `--set` overrides daemon defaults before startup. Prints each torrent ID (one per line in text mode). Existing torrents are errors except for magnet `so` selection updates; see [File selection](torrents.md#file-selection). A BEP 46 `xs=urn:btpk:` magnet without an `xt` info hash is rejected; use `subscribe` instead. |
| `list [--watch]` | Compact table of torrents: 12-char ID, state, selected progress and `%`, rates, peers, ETA, name, and any `Error:` / `Tracker:` lines. `--watch` refreshes every second until Ctrl-C. |
| `wait ID... [--timeout SECS]` | Poll the daemon until every specified torrent reaches completion. Exits non-zero immediately if a torrent records `last_error`, disappears, or exceeds `--timeout`. |
| `status` | Daemon health followed by the torrent table (both included in `--json`). |
| `get ID` | Concise summary for one torrent in text mode; complete JSON (settings, accounting, peers, trackers, DHT, storage) with `--json`. |
| `set ID KEY=VALUE ...` | Change per-torrent settings. Values are JSON (numbers, `true`/`false`, arrays, sparse priority maps) or human rate/duration shorthands (`2MiB`, `500K`, `24h`, `7d`). See [Changing settings with `set`](#changing-settings-with-set). |
| `files ID` | Aligned table of files in torrent order: index, size, verified progress, priority, path (marking `[padding]` entries). JSON includes `verified_bytes` per file. Requires metadata. |
| `export ID [-o PATH]` | Export a torrent's stored `.torrent` metainfo bytes. Writes raw bytes to stdout by default, or to a new file with `-o` (never replacing an existing file or symlink). `--json` without `-o` prints `{"id","name","metainfo"}` (base64). Requires metadata. |
| `pause ID... \| --all` | Stop one or more torrents (or all torrents) and keep them paused across restarts. |
| `resume ID... \| --all` | Allow one or more paused torrents (or all torrents) to run again (they may wait for a free slot). |
| `recheck ID...` | Verify every piece against the data on disk, then leave the torrent paused. Use after moving or editing files, or after an unclean power loss. |
| `reannounce ID... \| --all` | Announce to the tracker again as soon as the tracker's `min interval` allows. Fails if trackers are disabled or the torrent is not running. A magnet still resolving metadata announces again once resolution finishes. |
| `add-peers ID ADDR...` | Queue direct peer endpoints (`IP:PORT`) for a running public torrent without restarting it. Rejected for private or non-running torrents; the runtime filters duplicates/disallowed endpoints and ignores direct peers once wanted content is complete. |
| `remove ID... [--delete-payload]` | Remove one or more torrents. With `--delete-payload`, the CLI waits up to 10 minutes per torrent and reports whether created payload was deleted or adopted files were kept. Otherwise files are kept. See [Torrents](torrents.md#removing-torrents). |

### Mutable feeds (BEP 46)

Subscription and publication IDs accept the 40-character DHT target, an unambiguous 64-character public key (when only one feed uses that key), or a unique prefix of either. See [Mutable torrents (BEP 46)](mutable-torrents.md).

| Command | What it does |
|---|---|
| `subscribe URI [--output DIR \| --remote] [--retention keep\|remove\|delete-payload] [--poll-interval DURATION] [--paused] [--set KEY=VALUE]...` | Subscribe to a BEP 46 `magnet:?xs=urn:btpk:...` feed (with optional `&s=<hex-salt>`). Polls the DHT immediately unless `--paused`, stores each resolved version under an isolated directory beneath `DIR` (default `download_dir`) or in S3 with `--remote`, and applies `--retention` (`keep` by default) to older owned versions. `--poll-interval` accepts seconds or duration units (minimum `60s`, default `30m`). |
| `subscriptions` | List BEP 46 subscriptions with target, public key, salt, sequence number, current torrent ID, retention, pause state, timestamps, and last error. |
| `pause-subscription ID` | Pause automatic polling and subscriber reannouncement for a subscription (without pausing its current torrent). |
| `resume-subscription ID` | Resume automatic polling and subscriber reannouncement for a paused subscription and trigger an immediate poll. |
| `refresh-subscription ID` | Poll the DHT immediately for a subscription, bypassing its poll interval and paused state. |
| `unsubscribe ID [--remove-torrent] [--delete-payload]` | Remove a subscription. `--remove-torrent` or `--delete-payload` also removes the current torrent only when it is owned by this subscription and not referenced by another subscription. |
| `publish TORRENT_ID [--update ID] [--salt HEX] [--name NAME] [--key-file PATH] [--seq N] [--republish-interval DURATION]` | Publish a resolved public v1 or hybrid torrent as a BEP 46 mutable feed on the DHT (private and pure v2 torrents are rejected). Generates or imports a 32-byte Ed25519 seed in `<state_dir>/keys/<pubkey>.key` (`--key-file` is local CLI only), persists the signed item before DHT `put`, uses conditional CAS on `--update`, and republishes periodically (`--republish-interval`, minimum `60s`, default `1h`). Prints the `magnet:?xs=urn:btpk:...` URI. |
| `publications` | List BEP 46 publications with target, state (`pending`, `published`, `conflict`), sequence number, stored node count, conflict counters, torrent ID, and last error. |
| `unpublish ID [--delete-key]` | Stop republishing a BEP 46 feed while retaining sequence history and the Ed25519 key by default. `--delete-key` (local CLI only) also deletes the key file when no other active publication shares that public key. |

### Daemon

| Command | What it does |
|---|---|
| `serve [--config PATH] [--check] [OPTIONS]` | Run the daemon in the foreground, or validate effective config and exit with `--check`. Supports `--listen`, `--web`, `--no-web`, `--download-dir`, `--watch-dir`, `--state-dir`, `--socket`, `--active-downloads`, and `--active-seeds`. |
| `health` | Plain-text daemon health: version, web UI URL, download/state directories, listeners, inbound peer observations, port mapping, debug log status/path, and admission state. Use `--json` for structured output. See [Health](#health). |
| `logs [-f\|--follow]` | Print the recent 64 KiB tail of `<state_dir>/debug.log` (with `-f`, poll for new lines until Ctrl-C). |
| `set-bandwidth [--download RATE] [--upload RATE]` | Change one or both daemon-wide caps without restarting torrents. Accepts bytes/s or human units (`2MiB`, `500K`). At least one flag is required; omitted caps stay unchanged; `0` means unlimited. Restart restores configured values. |
| `export-catalog PATH` | Export a consistent SQLite catalog snapshot to a new absolute path (local CLI only; not exposed over HTTP). See [Catalog backup and restore](#catalog-backup-and-restore). |
| `shutdown` | Stop the daemon cleanly. |

### Standalone & setup tools (no daemon required)

| Command | What it does |
|---|---|
| `download SOURCE [-o DIR] [--adopt-partial] [--allow-local-network] [--no-port-mapping] [--dht-bootstrap HOST:PORT]...` | One-shot download of a local `.torrent` (or `-`), magnet link (including BEP 46 `xs=urn:btpk:` mutable magnets), or HTTP(S) torrent URL into `DIR` (default `.`), then exit cleanly. Pass `--adopt-partial` to verify and reuse matching pieces from an existing partial directory in place, or repeat `--dht-bootstrap HOST:PORT` to override default DHT bootstrap routers. `--json` includes `public_key`, optional `salt`, `dht_target`, and `seq` when resolving a mutable magnet. |
| `config init [--output PATH] [--force]` | Write a commented starter config to the platform user config path (or `-` for stdout). |
| `service install [--config PATH] [--no-start]` | Create a default config if missing, write the user systemd unit (Linux) or LaunchAgent plist (macOS) pointing to the current `spill` binary, and start it. |
| `service print [--config PATH]` | Print the generated user-service definition to stdout without modifying files or service state. |
| `service uninstall` | Stop, disable, and remove the user-level background service while keeping config, state, and downloaded files. On Linux, this checks with the user service manager even if the unit file is missing, and reports an error if it cannot verify the service status. |
| `create TARGET [OPTIONS]` | Create a v1, v2 or hybrid `.torrent` from a file or directory, without a daemon. See [Creating torrents](#creating-torrents). |
| `inspect SOURCE` | Inspect a local `.torrent`, a quoted magnet link (including BEP 46 `xs=urn:btpk:` mutable magnets), or `-` for metainfo on stdin, without a daemon or network access. Prints a summary in text mode or full JSON with `--json`. See [Inspecting torrents and magnets](#inspecting-torrents-and-magnets). |
| `verify FILE.torrent --path DIR` | Read-only, offline check of complete payload (`--output` is accepted as an alias for `--path`). Stops at the first failure. See [Verifying local payload](#verifying-local-payload). |
| `extract ID --output DIR [--config PATH] [--catalog PATH] [--region REGION] [--path-style]` | Download every verified piece of a complete remote S3 torrent from the bucket into local files beneath `DIR`, verifying object guards and piece hashes. Reads endpoint, bucket, prefix, and guard mode from the catalog (`--config` is optional; pass `--region` or set `AWS_REGION` when omitting it). Works offline against an exported `--catalog` snapshot or read-only against the live catalog. See [Remote S3 storage](remote-storage.md#extracting-to-local-files). |
| `restore-catalog SNAPSHOT --state-dir DIR` | Restore an exported catalog snapshot into an empty state directory with the daemon stopped. See [Catalog backup and restore](#catalog-backup-and-restore). |
| `generate-shell-completion SHELL` | Print a shell completion script for `bash`, `elvish`, `fish`, `powershell`, or `zsh` to stdout. |

## Catalog backup and restore

While the daemon is running, export a consistent catalog snapshot to a new file in an existing directory:

```sh
spill export-catalog /absolute/backup/catalog.sqlite
```

This command uses the Unix control socket and does not copy payloads. It includes metainfo, tracker completion state, and the latest acknowledged S3 bitmap and piece guards. Do not substitute a copy of the live SQLite main file. Keep the snapshot on independent storage; its age limits how much download progress can be recovered.

With the daemon stopped, restore into an empty state directory:

```sh
spill restore-catalog /absolute/backup/catalog.sqlite --state-dir /absolute/restore/state
```

Start the daemon with `state_dir` set to that directory. Supply the configuration and credentials separately. S3 torrents must use the original endpoint, bucket, prefix, and guard mode; pinned versions must still exist. Local torrents still need their original payload files and paths. Restore does not overwrite an existing catalog or contact the bucket. Remote recheck and payload deletion are not supported (`spill remove ID` forgets the torrent and leaves bucket objects untouched).

## Changing settings with `set`

Keys are the [`[defaults]` keys](configuration.md#torrent-defaults-defaults)
(also listed by `spill set --help`):

```sh
spill set ID download_limit=2MiB upload_limit=512KiB
spill set ID download_limit=1048576 upload_limit=524288
spill set ID seed_ratio=2 seed_time=24h
spill set ID sequential=true prioritize_first_last=true
spill set ID trackers=true announce_all_tiers=true dht=false pex=false web_seeds=true
spill set ID 'tracker_tiers=["https://tracker.example/announce"]'
spill set ID 'tracker_tiers=[["https://a/announce"],["https://b/announce"]]'
spill set ID tracker_tiers=null        # back to metainfo/magnet trackers
spill set ID 'file_priorities={"1":"skip","0":"high"}'
spill set ID 'file_priorities=["high","skip","normal"]'
spill set ID 'file_priorities=[]'      # back to all files
```

- Quote values that contain braces, brackets, or spaces so your shell passes them intact.
- `download_limit` and `upload_limit` accept raw bytes/second or binary units (`B`, `K`/`KiB`, `M`/`MiB`, `G`/`GiB`, with optional `/s`). `seed_time` accepts raw seconds or duration units (`s`, `m`, `h`, `d`).
- Changing only `download_limit`, `upload_limit`, `file_priorities`,
  `sequential`, `prioritize_first_last`, or
  `tracker_tiers` (once metadata is resolved) applies live without restarting a
  running torrent and is saved across daemon restarts. Other changes stop and
  restart a running torrent with the new settings. A paused torrent stays paused.
- `file_priorities` accepts either a sparse JSON object mapping zero-based file
  indices to priorities (`{"3":"skip"}`) or a full array with one entry per file
  in `spill files` order (including padding files, which must be `"skip"`).
  Explicit file priorities need metadata, so wait for a magnet to resolve first.
  For large multi-file torrents, the web UI's Files tab or magnet `so=` is also convenient.
- `tracker_tiers` overrides the torrent's BEP 12 tracker list (`[[url,...],...]`, or a flat `[url,...]` shorthand with one tier per URL). Pass `null` to restore the metainfo or magnet's built-in trackers, or `[]` to clear them. Non-summary `get`/`list` JSON includes effective supported `tracker_tiers` even while paused or queued.
- `dht`, `pex`, and `announce_all_tiers` cannot be enabled on private torrents.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success |
| 1 | The operation failed |
| 2 | Invalid input (bad arguments, invalid config, bad values, ambiguous ID, invalid torrent) |
| 3 | No torrent, subscription, or publication matches the ID |
| 4 | Cannot reach the daemon (not running, shutting down, wrong socket, permission denied) |
| 130 | Interrupted with Ctrl-C (`list --watch`, `wait`, `logs -f`, `download`, `extract`) |

In `get` JSON, `transfer.peers[].transport` is `"tcp"`, `"utp"` or `"http"`
(for web seeds). `transfer.peers[].encryption` is `"rc4"` or `"plaintext"`
for peer streams, or `null` for web seeds and unavailable/unnegotiated observations;
it does not describe web-seed TLS. A uTP peer also has
`utp_retransmits`, the number of resent
outgoing uTP datagrams. `transfer.utp_retransmits` totals these over the current
running owner, including peers that have closed; restarting the owner resets it.
Counts are sampled while peer I/O is attached; later FIN-linger retransmissions
are not included. `transfer.pending_contacts` counts queued and currently dialing
or negotiating discovery contacts, not established peers. These diagnostics are not wire traces.

## Health

`spill health` prints readable fields, including the running daemon's version,
web UI address, and configured directories;
`spill health --json` returns the complete health object. The control/HTTP API
stays JSON. Existing fields include `version` (the running daemon's version),
`pid`, `running`, `listen`, `web_listen`, `download_dir`, `state_dir`,
`advertised_port`, `port_mapping` and `admission_closed`.
The text output includes local discovery readiness and its last error. LSD
failures do not stop the daemon. Interfaces are checked every minute; sockets
are rebuilt only on changes or errors, including retrying unavailable interfaces
or port 6771. The `network` object adds:

| Field | Meaning |
|---|---|
| `tcp_listen`, `udp_listen` | Local address while the listener/receiver task is running; `null` offline or stopped. Not proof of external reachability. |
| `utp_enabled`, `dht_enabled` | Configured session permissions. DHT can be enabled without its lazy node having started. |
| `pending_dials`, `pending_dials_limit` | Used and maximum shared dial permits. Finished attempts retain permits until their owner consumes the result. |
| `queued_contacts` | Shared contact entries awaiting attempts, including delayed retries. Not a count of immediately eligible peers. |
| `pending_handshakes`, `pending_handshakes_limit`, `pending_handshakes_per_ip_limit` | Current shared inbound handshake usage, total cap and per-source-IP cap. |
| `utp_connections`, `utp_connections_limit` | Current uTP multiplexer entries and cap, including connecting and closing streams. Both zero offline. |
| `inbound_tcp`, `inbound_utp` | Separate passive observations for each peer transport, with the fields below. |
| `lsd` | Local discovery: `enabled` permission, `active` multicast socket readiness, `announces` batches sent on at least one interface, `received` valid announcements from other sessions, and `last_error` (or `null`). Counters reset on daemon restart. Any successful interface send clears `last_error`, even if another interface failed in the same batch; those partial failures remain in the logs. |

| Inbound field | Meaning |
|---|---|
| `active` | Successful inbound handshakes whose transports are still alive, including LAN peers. |
| `active_public` | Public-address subset of `active`. |
| `total` | Successful inbound handshakes since daemon startup, including LAN peers. |
| `public_total` | Public-address subset of `total`. |
| `last_public_ago_secs` | Seconds since the last successful public inbound handshake; `null` means none observed since startup. |

Counts exclude bare TCP accepts, incomplete/invalid handshakes, outbound peers
and web seeds. Totals survive disconnections and torrent removal, but reset with
the daemon. Public classification excludes loopback, private, link-local and
shared-address IPv4 ranges; mapped IPv4 addresses are classified as IPv4.
These observations do not contact any external service or send probes. A recent
public handshake is evidence of connectivity at that time; a quiet swarm is not
evidence of a closed port. See [Troubleshooting](troubleshooting.md#nobody-can-connect-to-me).

Health includes `bandwidth.download_limit` and `bandwidth.upload_limit`, the
effective daemon-wide caps in payload bytes per second. `0` means unlimited.
In `status` JSON these fields are under `health.bandwidth`.

Health also includes `logging`: `file_enabled`, `path` (the `debug.log` path),
cumulative `events_dropped` since daemon startup, and `write_failed` for the
most recent debug-file write.
A successful write clears `write_failed`; it does not erase the drop count.
These observations do not make health independent of slow control or cleanup
work. Resource counts are sampled separately, not one atomic reservation view.

## Inspecting torrents and magnets

```sh
spill inspect download.torrent
spill inspect download.torrent --json
spill inspect 'magnet:?xt=urn:btih:0123456789012345678901234567890123456789'
spill inspect - < download.torrent
```

Output is a concise human summary by default; `--json` produces one compact
JSON document for scripts containing `kind`, `info_hash`, `format`, `v1`, `v2`,
and `name`.
Metainfo inspection validates the content structure and reports the private flag,
piece length/count, file paths, lengths, offsets and padding flags, plus available
tracker tiers, web seeds, comment, creator, creation date and source. `total_bytes`
includes virtual padding; `data_bytes` excludes it. File paths follow the metainfo
layout (relative to the root for multi-file torrents), not sanitized disk paths.
`layers_pending` indicates missing v2 layers in a hybrid.

Magnet inspection reports decoded `parameters`, including discovery hints and
file selections; it does not resolve metadata. A BEP 46 mutable magnet without
an `xt` info hash reports `kind: "mutable_magnet"`, `public_key`, optional
`salt`, `dht_target`, `name`, and `parameters`; a magnet with both `xt` and a
valid `xs=urn:btpk:` keeps `kind: "magnet"` and attaches `public_key`, optional
`salt`, and `dht_target`. The existing magnet parser skips
invalid tracker hints. Inspection never contacts trackers or peers, reads payload,
adds a torrent, or connects to the daemon. Metainfo uses the protocol parser's
512 MiB input budget; successful inspection does not guarantee daemon admission
under the engine's stricter [limits](limits.md). Non-UTF-8 text is displayed with
replacement characters; hashes always use the original info bytes. Control
characters are JSON-escaped. Output can contain private tracker passkeys: redact
it before sharing.

## Verifying local payload

```sh
spill verify download.torrent --path /downloads
spill verify download.torrent --path /downloads --json
```

This is a complete-payload pass/fail check using the engine's existing
verification. `--path` is the parent directory, as with `add --output`: directory
torrents expect `DIR/NAME/`, single-file torrents `DIR/NAME`. Paths use spill's
[normalized disk names](torrents.md#adding-torrents). Missing, wrong-size,
corrupt or partial (`.part`) files fail; directory symlinks beneath `DIR` and
non-regular files are rejected, while leaf file symlinks to regular files are
followed read-only. The explicitly supplied root may be a symlink.

V1, v2 and hybrid torrents are supported; hybrids without v2 layers use SHA-1.
Padding files are not read. Metainfo must meet the engine's [limits](limits.md).
The command never modifies files, uses networking, or reads/writes daemon or
resume state. It does not repair data or provide a per-piece report. Keep payload
unchanged throughout the scan: it is not a snapshot.

Success prints `Verified HASH`, or `{"info_hash":"HASH","verified":true}` with
`--json`, and exits 0. Verification stops at the first failure, writes the error
to stderr, and exits 1 without stdout output. Malformed metainfo exits 2.
Unlike `recheck ID`, it does not require adding the torrent or update daemon state.

## Creating torrents

```sh
spill create ./payload -a https://tracker.example/announce -o payload.torrent
spill create ./payload -d -l 20 -t 4 -p -s my-source
spill --json create ./payload -w https://seed.example/payload/
```

The options follow mktorrent's conventions:

| Option | Meaning |
|---|---|
| `-a`, `--announce URL[,URL]` | Tracker tier. Comma-separated URLs are alternatives; repeating the option adds backup tiers. HTTP(S) and UDP are supported. Optional for trackerless torrents. |
| `-c`, `--comment TEXT` | Comment outside the info hash. |
| `-d`, `--no-date` | Omit the creation date, making unchanged input and options reproducible across worker counts. |
| `-F`, `--format v1\|v2\|hybrid` | Torrent format; default v1. |
| `-l`, `--piece-length N` | Piece size is **2^N bytes**, not N bytes. Range 15–28 (32 KiB–256 MiB); default 18 (256 KiB). |
| `-n`, `--name NAME` | Torrent root name; defaults to the target basename. |
| `-o`, `--output PATH` | Output path; default `NAME.torrent` in the current directory. Existing files, directories and symlinks are never replaced. Parent directory must exist. |
| `-p`, `--private` | Set `info.private=1`. |
| `-s`, `--source TEXT` | Set `info.source`; affects the info hash, like the private flag. |
| `-t`, `--threads N` | Nonzero hashing worker count; default is the available CPU count. Each worker uses a 64 KiB read buffer. |
| `-v`, `--verbose` | Show piece progress even when stderr is not a terminal. Progress is otherwise automatic on terminals. |
| `-w`, `--web-seed URL[,URL]` | HTTP(S) web seeds. May be repeated. For directory torrents, use a directory URL ending in `/`. |

V1 sorts whole relative path bytes to match mktorrent. V2 and hybrid use BEP 52
file-tree order (byte-sorted path components) and piece-aligned files; hybrids
add BEP 47 padding entries. Hybrid creation refuses a source directory with a
top-level `.pad` entry. Hidden and zero-length files are
included; empty directories are omitted. Symlinks to files and directories are
followed, including links outside the target tree; ancestor cycles, dangling
links and special files are errors. Keep the source unchanged until creation
finishes. Creation checks for observed file changes but does not take a
filesystem snapshot.

Unlike mktorrent, spill rejects a directory containing no files, matching its
supported metainfo format. [Limits](limits.md) apply; if a payload needs too many
pieces, select a larger piece length. Paths are limited to 32 levels including
the torrent root.

Creation only reads the source; it does not add or start seeding the torrent.
Afterward, use `spill add FILE.torrent --output /absolute/parent` to verify and
seed files already at the expected destination. A directory torrent expects
`PARENT/NAME/`; a single-file torrent, including v2 and hybrid, expects
`PARENT/NAME`. A name override or
spill's [filesystem name sanitization](torrents.md#adding-torrents) can make those
paths differ from the original source paths. Source symlinks are followed during
creation; when seeding, leaf file symlinks to regular files are followed read-only
on adoption, while directory symlinks are rejected.

## Identity and discovery in JSON

`get`, `list` and `status` expose `id`, `format` (`"v1"`, `"v2"` or `"hybrid"`),
`v1` (40-digit SHA-1 or `null`), and `v2` (64-digit SHA-256 or `null`).
`metadata_ready` means validated metainfo sufficient for payload verification
is available; it is independent of payload recovery or completion.
`info_validated` means the info dictionary and all supplied magnet topics have
passed validation. `hash_bytes` and `hash_total_bytes` report authenticated v2
layer acquisition, excluding proof siblings and repeated roots, not payload
progress. These counters are zero when no acquisition is needed at startup.
V2-only magnets acquire layers before payload preparation; partial acquisition
is discarded on stop. `layers_pending` identifies hybrids using SHA-1 while v2
layers are absent. They rebuild layers from verified payload at full completion;
the next start uses both swarms for public torrents. Private hybrids announce
only v1. See [v2 and hybrid torrents](v2.md).

`completed_announces` is an array of `{ "swarm": "40 hex digits", "delivered":
true }` records. `false` means pending; an absent record means no completion
event was recorded for that swarm. Delivery is persisted independently for each
public hybrid swarm; private hybrids record only v1 delivery.

`last_error` reports torrent-level failures, not tracker failures. `tracker_error`
exposes a tracker failure while no selected tracker is succeeding for that swarm;
recovery or successful fallback clears it. Non-JSON `list` prints it beneath the
row, and the web UI includes it in the error filter without changing torrent state.
Per-tracker errors remain in `transfer.trackers[].error`, alongside state,
counters and reply age. `transfer.trackers[].active` identifies the selected
tracker for each swarm. A failed backup can retain its error while the selected
tracker succeeds; that does not make the torrent failed or set `tracker_error`.
`tracker_message` exposes a selected tracker's warning, also available in
`transfer.trackers[].warning`.

`transfer.trackers[]` and `transfer.dht[]` identify their swarm with the same
`swarm` key: SHA-1 for v1, the 20-byte SHA-256 prefix for v2. DHT observations
are an array, empty when disabled. Public hybrids with authenticated layers have
independent tracker/DHT state for both keys but shared payload progress and
budgets. Pending-layer hybrids use only the v1 swarm. Private hybrids announce
only v1, and private torrents disable DHT in every format. Each public hybrid
tracker swarm receives the same torrent-wide upload/download counters, not
per-swarm traffic; summing their accounting can double-count bytes.
DHT entries also report `node_ids` (hexadecimal) and `external_addresses`, each
an array in IPv4/IPv6 order. Disabled families have a `null` node ID; an address
is `null` until a public bind address or DHT address votes establish it. Before
that, the node ID is not yet address-bound. These identities are session-wide,
not different for each swarm. See [DHT security](networking.md#dht-security-and-public-addresses).

## Runtime diagnostics in JSON

`transfer` is also available during magnet acquisition and payload recovery.
During metadata acquisition it reports tracker snapshots, active peer count,
`pending_contacts`, and `metadata_error`: the most recent core metadata-peer
rejection or request timeout, retained through payload promotion. This is not a
torrent failure and is not cleared when another peer succeeds. Per-peer payload
records and DHT lookup snapshots are not published during metadata acquisition.
Selected-byte counts remain `null` until metadata is ready.

| Transfer field | Meaning |
|---|---|
| `diagnostics_age_ms` | Age of the last diagnostic sample, or `null` before the first sample. Samples normally refresh every two seconds; an old sample is not evidence of current activity. |
| `storage` | Latest storage-worker observation, or `null` before storage exists. Fields: `operation`, `operation_age_ms`, `hashes_in_flight`, `reads_in_flight`, `s3` (`null` for local storage). |
| `holepunch` | Execution-local cumulative coordination counters described below. |

Storage `operation` identifies the worker's current activity or wait:
`recovery`, `recovery_wait` (shared recheck capacity), `seed_file_pool`, `idle`, `write`, `hash`,
`read`, `put`, `get`, `remote_checkpoint`, `leaves`, `finish_file`, `sync` (completion barrier),
`fingerprint`, `checkpoint`, `metadata_checkpoint`, `layers`, `publish` (result delivery),
`drain`, `stopped` or `failed`. `operation_age_ms` is how long that label has
remained unchanged, not an individual disk-I/O latency. Hash/read counts include
submitted payload jobs waiting for blocking execution or collection; they
exclude recovery jobs. Jobs can overlap the named worker operation. Check
`diagnostics_age_ms` before interpreting storage activity: operation age keeps
increasing even if the observation is stale.

For an online S3 torrent, `spill --json get ID | jq '.transfer.storage.s3'`
shows `put`, `get`, and `proof_get` (a subset of `get`). Each reports `requests`,
`retries` (already included in `requests`), `bytes`, `latency_total_us`, and
`latency_max_us`. Counters reset when the torrent execution restarts. Attempts
are recorded when they finish, fail, or are cancelled. PUT bytes are payload
submitted to S3; GET bytes are range body bytes consumed, not virtual padding.
These are not provider billing counters. Latency includes body processing but
not time waiting for a request slot or retry backoff. Divide `latency_total_us`
by `requests` for the mean over attempts.

`transfer.peers[].detail.remote_upload_only` reports the peer's BEP 21 hint:
`true` means it does not intend to download more pieces. Missing or malformed
hints leave the previous value unchanged; the initial value is `false`. This
hint does not mean the peer has every piece or that it cannot upload to spill.

Holepunch counters reset for each execution:

- `rendezvous_started`: introducer requests queued by this torrent.
- `remote_errors`: BEP 55 error frames received while holepunching is enabled.
- `rendezvous_expired`: pending introducer requests that reached their deadline.
- `punches_queued`: punch leases created or ordinary queued contacts upgraded.
  Duplicates do not increase this count.
- `punches_expired`: leases that expired before dial admission, including
  upgraded contacts restored to their original schedule.

These counters are sampled diagnostics, not NAT reachability tests or transfer
success counts. All execution diagnostics reset when the torrent restarts.

## Accounting in JSON

`get`, `list` and `status` expose the same per-torrent accounting fields:

| Field | Meaning |
|---|---|
| `downloaded_bytes` | Lifetime payload received from peers and web seeds, including corrupt data, duplicates and re-downloads processed by the engine. Excludes existing files and protocol overhead. |
| `uploaded_bytes` | Lifetime payload written to peer transports, excluding protocol overhead. Does not prove the remote peer retained it. |
| `hash_failed_bytes`, `hash_failed_pieces` | Lifetime bytes and piece-verification attempts rejected after a downloaded piece fails its hash check. Counts the actual piece length, including a short final piece; repeated failures count again. Excludes startup/recheck corruption. |
| `verified_bytes` | Currently verified bytes across the full torrent, not cumulative downloads. |
| `wanted_bytes`, `wanted_verified_bytes` | Selected data bytes and their verified portion, excluding padding and skipped-file portions of boundary pieces. `null` before metadata is available. |
| `completed` | Saved or live completion of the selected target after the completion barrier. Independent of whether the torrent is running. Changing file selection clears it until the new target is checked by a run. |
| `seed_seconds` | Seconds running ready and complete, including idle seeding; excludes recovery, pauses and downtime. |
| `added_at` | When this catalog entry was created. |
| `completed_at` | Most recent recorded transition to complete, including adopted files. Retained if the torrent later becomes incomplete. |
| `last_download_at`, `last_upload_at` | Most recent observation of payload received/sent, or `null` if none. |

Timestamps are UTC Unix epoch seconds; optional timestamps are `null` until
known. Activity timestamps are sampled, not packet timestamps. Live rates update
about every two seconds; lifetime accounting is sampled about every second.
`transfer.downloaded_bytes` and `transfer.uploaded_bytes` count only the current
run and reset when it restarts. `transfer.hash_failed_bytes` and
`transfer.hash_failed_pieces` likewise count only the current run. Hash-failure
bytes are already included in downloaded traffic, not additional traffic.
`transfer` is `null` when no run is present.
Stopped progress comes from the saved resume record; file fingerprints are
validated when the torrent next runs.

Lifetime totals, timestamps and seeding time survive orderly restarts and
rechecks. Removing and re-adding a torrent starts its accounting afresh. See
[Torrents](torrents.md#accounting) for checkpoint durability.

## Control protocol

Client commands send one JSON object per line to the socket and read one JSON
response line. Other programs can do the same, for example with `socat`:

```sh
# Linux (when XDG_RUNTIME_DIR is set)
socket="$XDG_RUNTIME_DIR/spill.sock"
# macOS
# socket="$HOME/Library/Application Support/spill/spill.sock"
echo '{"op":"get","id":"3f2a"}' | socat - "UNIX-CONNECT:$socket"
```

Supported `op` values: `add`, `get`, `set`, `list`, `status`, `files`, `export`,
`pause`, `resume`, `recheck`, `reannounce`, `add_peers`, `remove`, `health`,
`set_bandwidth`, `export_catalog`, `subscribe`, `subscriptions`,
`pause_subscription`, `resume_subscription`, `refresh_subscription`,
`unsubscribe`, `publish`, `publications`, `unpublish`, `logs`, and `shutdown`.

Requests use `op` plus the same fields as the commands (`id`, `values`,
`delete_payload`, `magnet`, `url`, `uri`, `output_dir`, `remote`, `adopt_partial`,
`retention`, `poll_interval_secs`, `remove_torrent`, `torrent_id`, `update`,
`salt`, `name`, `key_file`, `seq`, `republish_interval_secs`, `delete_key`,
`paused`, `settings`, `peers` for `add_peers`, `summary` on `list`/`status`, or
`download_limit`/`upload_limit` for `set_bandwidth`). Setting `"summary": true`
on `list` or `status` omits `settings.file_priorities` and per-peer, tracker,
DHT, web-seed, and storage telemetry arrays while keeping progress, rates,
active peer counts, and warnings. For `add`, `metainfo` is the
`.torrent` file as a standard base64 string (at most 512 MiB decoded); give
exactly one of `metainfo`, `magnet`, or `url`. Optional `settings` is an object
of per-torrent overrides merged with daemon defaults; `paused` defaults to false.
Settings are validated before the torrent is saved or started. Private metainfo
always disables DHT, PEX, and `announce_all_tiers`, including initial overrides. An HTTP(S) torrent URL
is still fetched when adding paused; payload transfer and discovery wait for
`resume`. `remove` returns `{"removed": ID, "delete_payload": bool, "deleted_payload": bool}`.
Responses are `{"code":0,"data":…,"error":null}`;
`code` uses the exit codes above. Requests are limited to about 683 MiB,
including base64 encoding and the terminating newline.
