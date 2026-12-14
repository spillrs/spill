# Configuration

spill reads a TOML 1.1 file only when started with `spill serve --config PATH`
(or via the service registered by `spill service install`). Without it, every
key below takes its default. Generate a commented starter file with
`spill config init`. CLI flags on `spill serve`
(`--listen`, `--web`, `--no-web`, `--download-dir`, `--watch-dir`, `--state-dir`, `--socket`,
`--active-downloads`, `--active-seeds`) override values from the config file or
defaults. The file is limited to 64 KiB. Validate edits without touching a
running daemon using `spill serve --config PATH --check`.

Rules that apply to the whole file:

- `state_dir` and `download_dir` must be absolute paths, or start with `~/`
  (expanded against `HOME` on Unix or `USERPROFILE` on Windows). Unix
  `watch_dir` and `control_socket` follow the same rules. On Windows,
  `watch_dir` is unsupported and `control_socket` is an instance name.
  Environment variables in the file are not expanded.
- Unknown keys are errors, so typos are caught at startup.
- Invalid values exit with code 2 before starting the runtime.
- `[defaults]` is copied into each torrent when it is added. Changing it later
  does not affect torrents that already exist; use `spill set` for those.

## Daemon keys

The table shows Linux path defaults. On macOS, `state_dir` defaults to
`~/Library/Application Support/spill` and `control_socket` to
`~/Library/Application Support/spill/spill.sock` (ignoring `XDG_RUNTIME_DIR`).
Downloads default to `~/Downloads`. If you override `state_dir`, set
`control_socket` too; its default is independent of that override.

On Windows, `state_dir` defaults to `%LOCALAPPDATA%\spill\state` and
`spill config init` writes `%LOCALAPPDATA%\spill\spill.toml`. Use a new directory
on local NTFS for custom state or restore targets. If the directory exists,
spill verifies its protected owner-only ACL and refuses it if it is not private;
it does not rewrite ACLs. The state path cannot contain junctions or other
reparse points, including in its ancestors. Run the daemon without elevation:
state files created with a different token owner may be refused on restart.
The catalog, lock and debug log are private to the current user. Windows
`control_socket` defaults to `default` and accepts 1–64
ASCII letters, digits, hyphens or underscores. Set both a different instance
name and a different `state_dir` to run a second daemon.

Router mapping and multicast local service discovery are unavailable on Windows.
`port_mapping` defaults to `false` and both enabling it and setting a gateway
are rejected. `allow_local_network` still permits direct LAN connections.

| Key | Default | Meaning |
|---|---|---|
| `state_dir` | `~/.local/state/spill` | Catalog (`catalog.sqlite`), lock file and debug log (`debug.log`). Created with mode `0700`. Two daemons cannot share one state directory. Overriding `state_dir` does not move the default `control_socket`. |
| `download_dir` | `~/Downloads` | Where new torrents are saved unless `add` gives an output directory. On Unix, `spill serve` enforces umask `0077` (`0600` files / `0700` dirs). On Windows, use local NTFS: FAT32 and exFAT lack the hard links needed to finalize downloads and may fail only at completion. Payload reparse points, including cloud placeholders, are rejected. Writable payloads are limited to 1 GiB per destination; read-only seeds are not size-limited by this rule. |
| `watch_dir` | unset | Unix only. Optional directory scanned every second for regular non-hidden `.torrent` files (symlinks are ignored). Entries are atomically claimed before reading (and leftover claims recover on restart without clobbering replacements), ingested with daemon defaults, and moved to bounded `<= 255`-byte `.added` markers; invalid files unchanged across two scans move to `.failed`. |
| `control_socket` | `$XDG_RUNTIME_DIR/spill.sock`, else `~/.local/state/spill/spill.sock` on Linux; `default` on Windows | Unix socket path (created with mode `0600`) or Windows named-pipe instance. Independent of `state_dir`; set explicitly if running a second instance. |
| `listen` | `"[::]:6881"` | Address and port for TCP peers and for uTP peers, the DHT and UDP trackers (UDP, same port). Both must be free. Defaults to dual-stack IPv6 + IPv4, falling back to `"0.0.0.0:6881"` if IPv6/dual-stack binding is unavailable or conflicts with an IPv6-only listener. Explicit `listen` values never silently fall back. |
| `web_listen` | `"127.0.0.1:8080"` | Address for the web interface. Must be a loopback address. Set `""` (or pass `--no-web`) to disable HTTP. |
| `allow_local_network` | `false` | Allow outbound connections to private, loopback and link-local addresses (LAN peers, a tracker on your network), and on Unix enable BEP 14 local service discovery for torrents with `dht = true`. LSD uses multicast UDP port 6771; peer destinations still cannot be multicast, unspecified, broadcast or port 0. Inbound connections are not filtered. |
| `utp` | `true` | Accept uTP peers and try uTP before TCP when dialing. Set `false` for TCP-only peers; UDP trackers and the DHT remain available. |
| `peer_encryption` | `"preferred"` | MSE/PE for TCP and uTP: `"allowed"` tries plaintext first, `"preferred"` tries MSE first, `"required"` permits only RC4 application streams. The first two accept plaintext and allow one alternate-mode retry after a negotiation close/reset. See [Peer encryption](networking.md#peer-encryption). |
| `port_mapping` | `true` on Unix; unsupported (`false`) on Windows | Ask the IPv4 gateway to forward the listen port for TCP and UDP, using NAT-PMP then UPnP IGD. Failures never stop torrents. The system-service example disables it. |
| `port_mapping_gateway` | unset (auto-discover) | An IPv4 address (port 5351) or `"ip:port"` overrides NAT-PMP discovery. An `"http://host:port/rootDesc.xml"` UPnP description URL skips NAT-PMP and SSDP and uses that IGD directly. Hosts must be unicast, ports nonzero; URL overrides accept HTTP only, without credentials or fragments. |
| `peers` | `50` | Maximum connections per torrent, `1`–`4096`. |
| `session_peers` | unset | Limit on live TCP/uTP peers across the daemon, `1`–`262144`. When unset, uses `min(active_downloads + active_seeds, 64) × peers`. Idle torrents do not reserve peer slots. |
| `session_download_limit` | `0` | Daemon-wide download cap in payload bytes per second. `0` is unlimited. Paces requests, not payload already in flight. |
| `session_upload_limit` | `0` | Daemon-wide upload cap in payload bytes per second. `0` is unlimited. |
| `write_queue_bytes` | `16777216` (16 MiB) | Received data waiting to be written, per torrent, 16 KiB–1 GiB. Completed seeds cap their queue at 512 KiB. |
| `active_downloads` | `8` | How many torrents may download at once, `0`–`64`. |
| `active_seeds` | `256` | How many complete torrents may seed at once, `0`–`100000`. |
| `dht_bootstrap` | three public routers | `host:port` or `[IPv6]:port` routers used to join the DHT, at most 16. Names resolve separately for each enabled address family. `[]` disables bootstrapping from routers (saved DHT nodes are still used); it does not disable the DHT. |

Session caps are shared across torrents and apply in addition to nonzero
per-torrent limits. See `spill --json health` for the effective caps. To
change them until restart, use `spill set-bandwidth --download BYTES_PER_SECOND`
or `--upload BYTES_PER_SECOND`. Live changes do not rewrite the config.

`active_downloads` (up to `64`) and `active_seeds` (up to `100000`) are separate
slot pools with a nonzero sum. Torrents beyond the limits wait as `queued`.
See [Torrents](torrents.md#queueing).

## Remote S3 storage: `[remote_storage]`

Add an optional `[remote_storage]` table to store verified torrent pieces as
individual objects in an S3-compatible bucket (using spill's built-in HTTPS
`reqwest`/`rustls` transport and AWS SigV4 signing; no extra build features are
required).

```toml
[remote_storage]
endpoint = "https://s3.example.com"
region = "auto"
bucket = "spill-pieces"
prefix = "host-a"
guard = "StableEtag"   # or "Version"
path_style = true      # default: false
# ca_bundle = "/absolute/path/to/ca.pem"
# assembly_bytes = 201326592
# read_window = 4
# read_cache_bytes = 67108864
```

Supply credentials through `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and
optional `AWS_SESSION_TOKEN` in the daemon's environment. `endpoint` must be an
HTTPS origin; `prefix` must be dedicated to spill.

- `guard`: choose `"StableEtag"` only if identical single-part uploads return
  the same strong ETag; choose `"Version"` only if every object version
  referenced by a restorable catalog snapshot is retained.
- `assembly_bytes`: shared RAM budget for in-flight remote piece downloads and
  PUT bodies. Defaults to 5% of host/cgroup memory (capped at 512 MiB, or 96 MiB
  if memory cannot be detected). Each active piece reserves twice its logical
  size through PUT acknowledgement, so the largest supported remote piece is
  half this budget. Downloads do not stage pieces on local disk.
- `read_window`: maximum outstanding S3 GETs per remote torrent (`1`–`32`,
  default `4`). Remote torrents share a limit of 64 outstanding S3 GETs per
  configured destination, and cache piece guards in memory.
- `read_cache_bytes`: shared chunk read cache budget across all remote torrents
  on the destination (`512 KiB`–`1 GiB`). Defaults to 5% of host/cgroup memory
  clamped to `64 MiB`–`256 MiB` (or `64 MiB` if memory cannot be detected).

Permanent S3 errors (HTTP `401`/`403`, `404`, `412`, or binding mismatch) pause
the torrent with `last_error` instead of retrying indefinitely. Keep regular
backups with [`spill export-catalog`](cli.md#catalog-backup-and-restore). See
[Remote S3 storage](remote-storage.md) for provider examples, caching, and
operational details.

The default DHT routers are `dht.spill.rs:59177`, `dht.libtorrent.org:25401`
and `dht.transmissionbt.com:6881`. Bootstrap routers are lookup seeds only
(they never receive torrent info-hashes), and `dht.spill.rs:59177` never logs
or retains PII; see [Bootstrap routers and privacy](networking.md#bootstrap-routers-and-privacy).

### Memory

Uploads read verified blocks on request and rely on the OS file cache. Each running
torrent reserves `write_queue_bytes` (16 MiB by default) for queued writes. The shared UDP
socket requests a 2 MiB kernel receive buffer for uTP bursts; the OS may cap or
adjust that size. Each uTP peer has at most 256 KiB of queued/unacknowledged
send data and 256 KiB of receive/reassembly data. Of the receive budget,
192 KiB is advertised and 64 KiB is reserved to fill reassembly gaps.

Encrypted peer writes stage at most 64 KiB of ciphertext per connection.
Transport buffers fill on demand and are additional to the torrent writer
reservations. At the default session limit of 3,200 peers
(`min(active_downloads + active_seeds, 64) × 50`), uTP buffer allowances alone
can reach about 1.6 GiB, before peer queues, bookkeeping and kernel buffers.
The roughly 35 MiB measurement for 33 torrents in [Limits](limits.md) is a
web-seed workload, not a uTP worst-case estimate. Size any systemd `MemoryMax`
for the admitted torrent and peer budgets, not that measured baseline.

## Logging: `[logging]`

The daemon writes operational events to stderr and a more detailed history to
`<state_dir>/debug.log`. These outputs have independent filters; lowering
console verbosity does not discard debug-file events. Changes require a restart.
Client commands keep their usual stdout/JSON and stderr behavior. The embeddable
engine never installs a subscriber; its application owns tracing configuration.

| Key | Default | Meaning |
|---|---|---|
| `console_filter` | `"info"` | Tracing filter for stderr: lifecycle, torrent failures/recovery and subsystem warnings by default. |
| `file_filter` | `"warn,spill=debug"` | Tracing filter for the debug file: spill debug events and dependency warnings. |
| `file_enabled` | `true` | Set `false` to create no debug-file output or writer thread. Existing logs are not deleted. |
| `peer_endpoints` | `false` | Include peer IP addresses and ports in dial, admission and holepunch trace events in either output. Requires a matching `trace` filter; does not increase verbosity itself. |

Filters accept levels (`off`, `error`, `warn`, `info`, `debug`, `trace`) and
module directives, for example `warn,spill::engine::storage=trace`. Invalid
effective filters stop startup; the file filter is validated even if file output
is disabled. `RUST_LOG`, when set, overrides only `console_filter`; it never
changes the file filter. Startup failures before logging configuration is installed always go to stderr.

`debug.log` is opened in append mode with permissions `0600`, including across
restarts. spill does not rotate, truncate or limit the file; retention is the
system administrator's responsibility. If an external tool renames the file,
restart spill to reopen it at the original path.

A background thread writes files without blocking the torrent runtime. Its
queue holds at most 1024 events, each capped at 16 KiB; saturation drops new file events rather than
blocking transfers. Dropped-event counts are reported to stderr at most once a
minute and on clean shutdown. Shutdown drains queued events; logs are not
fsynced and a crash can lose recent events. An unusable debug-log destination
stops startup. Later write failures are reported once to stderr per
failure episode, retried on subsequent events, and do not stop torrents;
recovery is also reported. Writer-health messages bypass console filtering.
`health --json` also exposes cumulative dropped events and the current file-write
failure flag under `logging`; successful writes clear the flag, not the count.

Verbosity is event-driven, not a progress feed:

- `info`: daemon/torrent lifecycle, recovery and changed port mappings. Successful
  lease renewals do not repeat the mapping announcement.
- `debug`: storage recovery/failure operations, resume rejection, piece retries,
  stalls, metadata-peer rejections, protocol/request-timeout peer closes,
  changed tracker failures/recovery and web-seed failures. No periodic progress,
  successful checkpoints or peer dumps.
- `trace`: peer/dial/handshake churn, inbound rejection reasons, transport fallback,
  successful piece/block activity, piece withdrawals, canonical peer replacements,
  checkpoint saves and DHT maintenance. Enable only the module you are investigating.

`piece_retry` includes `corrupt=true` only for an actual hash mismatch; source
loss can restart an isolated attempt without receiving corrupt bytes. `source`
identifies a sole contributing connection when known. At trace level,
`block_accepted` includes its connection, `peer_replaced` includes both connection
IDs and their ranks, and `piece_withdrawn` records a received BEP 54 withdrawal.

Continuous listener, UDP, entropy, reconciliation and port-mapping failures
report the first failure rather than every retry; recovery is logged. Identical
persisted torrent errors are not repeated until cleared or changed. Retry
schedules and current errors remain available through the status API.
Use `spill --json get ID` and `spill --json health` for current progress and
network diagnostics rather than a logging heartbeat.

Torrent events carry a torrent ID. Peer endpoints remain off by default; enable
`peer_endpoints` to correlate connections with remote addresses during debugging.
This associates addresses with torrent IDs in retained logs. It does not change
peer addresses in live JSON diagnostics. Inbound rejections before torrent
routing omit endpoints even when this setting is enabled; their reasons are
logged under `spill::engine::session` at `trace`. Payloads and tracker URLs/credentials
are not intentionally logged. Logs can still contain local paths and error text:
review them before sharing.
See [Troubleshooting](troubleshooting.md#where-are-the-logs) for systemd and macOS.

## Torrent defaults: `[defaults]`

These are the per-torrent settings. They are copied into each new torrent and
can be changed per torrent later with `spill set ID key=value` or the web
interface. Changes limited to `download_limit`, `upload_limit`,
`file_priorities`, or `tracker_tiers` (once metadata is resolved) take effect
live without restarting the torrent and are saved across daemon restarts.

| Key | Default | Meaning |
|---|---|---|
| `download_limit` | `0` | Download rate limit for this torrent in payload bytes per second. `0` is unlimited. |
| `upload_limit` | `0` | Upload rate limit, same units. |
| `seed_ratio` | `0.0` | Pause after uploading this multiple of the torrent's data size (excluding virtual padding). `0` disables the rule. Must be finite and not negative. |
| `seed_time` | `0` | Pause after this many seconds of active seeding (at most 10 years, `315360000` seconds). Paused time and downtime do not count. `0` disables the rule. |
| `file_priorities` | `[]` | `[]` downloads every file, except that magnet `so` supplies the initial selection when the list is empty. Otherwise one of `"skip"`, `"normal"` or `"high"` per file, in `spill files` order (`spill set` also accepts sparse index objects like `{"1":"skip"}`). Only meaningful per torrent. |
| `trackers` | `true` | Announce to the torrent's trackers. |
| `tracker_tiers` | `null` | Explicit BEP 12 tracker tiers overriding the metainfo or magnet list (`[["https://a"], ["https://b"]]`; `spill set`/`add` also accept a flat list `["https://a", "https://b"]` with one tier per URL). `null` uses the source's trackers; `[]` clears them. At most 128 URLs (`http`, `https`, or `udp`, up to 2048 bytes each). |
| `announce_all_tiers` | `false` | Announce to one working tracker per BEP 12 tier on public torrents instead of stopping at the first working tier. Always off for private torrents. |
| `dht` | `true` | Use the DHT over the address families supported by `listen`, and local service discovery when `allow_local_network = true`. Always off for private torrents. |
| `pex` | `true` | Exchange peers with connected peers. Always off for private torrents. |
| `web_seeds` | `true` | Download from the torrent's HTTP web seeds. |

When either seed goal is reached, the torrent is paused. Resume it to keep
seeding; the goal is checked again and will pause it again unless you change it.

## Examples

A desktop user with the web interface:

```toml
download_dir = "/home/me/Downloads"
web_listen = "127.0.0.1:8080"
active_downloads = 3
active_seeds = 10

[defaults]
upload_limit = 2097152   # 2 MiB/s
seed_ratio = 2.0
```

A home server on a LAN with IPv6:

```toml
state_dir = "/var/lib/spill"
download_dir = "/srv/torrents"
control_socket = "/run/spill/control.sock"
listen = "[::]:6881"
port_mapping = false    # disable automatic mapping on a server with manual forwarding
allow_local_network = true
peers = 100

[defaults]
dht = true               # separate IPv4 and IPv6 routing tables
```

The annotated files `deploy/spill.toml` and `deploy/spill-user.toml` are
annotated starting points for Linux; `deploy/spill-macos.toml` uses the macOS
defaults. See the tables above for all supported keys.

## State directory compatibility

Schema version **1** is the supported baseline for automatic startup migrations.
Pending migrations run in a transaction before torrents are loaded; failure
rolls back the changes and stops startup. Catalogs newer than the binary supports
and nonempty unversioned catalogs are rejected. See
[Upgrading](install.md#upgrading).

Keep the state directory: it contains the authority to reopen partial downloads.
If you choose a fresh `state_dir`, re-add torrents. Complete payload can be
adopted automatically from the original download directory; partial files are
not adopted into a fresh catalog unless you opt in with `--adopt-partial`.
