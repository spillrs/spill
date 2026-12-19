# Web interface and HTTP API

## Enabling and configuring it

The web interface is enabled by default on `127.0.0.1:8080`. To change the
bind address or disable it, pass `--web ADDR` / `--no-web` to `spill serve`,
or set `web_listen` in your config file and restart the daemon:

```toml
web_listen = "127.0.0.1:8080"  # set "" to disable, or e.g. "0.0.0.0:8080"
```

The default loopback bind (`127.0.0.1`, `::1`) is accessible only from the local
machine; to reach it remotely without exposing the port, tunnel it over SSH, for
example `ssh -N -L 127.0.0.1:8081:127.0.0.1:8080 server`, then open
<http://127.0.0.1:8081> locally. You can also bind a non-loopback address (such
as `0.0.0.0:8080`, `[::]:8080`, or a LAN/Tailscale IP), but spill has no
built-in authentication or TLS—protect non-loopback bindings with a firewall,
private VPN/tailnet, or authenticating HTTPS reverse proxy.

## The page

- **Torrent table:** Search across name, ID, SHA-1/SHA-256 hash, and output path;
  sort by any metric (including ratio, peers, and ETA); multi-select with checkboxes,
  `Shift+Click`, or `Ctrl/Cmd+Click`; filter by All torrents, Downloading
  (including `starting` and `metadata`), Checking (`checking`/`recovering`),
  Seeding, Paused, Queued, and Needs attention (errors, retrying, tracker/metadata
  warnings). Press `/` to focus search and `Escape` to clear search or close details.
  On narrower viewports, the static Discovery column hides automatically to keep
  transfer metrics visible without horizontal scrolling.
- **Adding torrents:** Paste one or more magnet links or HTTP(S) torrent URLs
  (one per line), or choose / drag-and-drop one or more `.torrent` files
  (anywhere on the page or onto the upload box).
  When [`[remote_storage]`](configuration.md#remote-s3-storage-remote_storage) is
  configured, the Add dialog also offers a **Store pieces in remote S3 bucket**
  toggle (for magnets, URLs, and uploaded `.torrent` files).
  Discovery toggles and “Start immediately” apply atomically before startup;
  private metainfo always disables DHT and PEX.
- **Actions:** Pause, resume, recheck (local torrents only; leaves torrent paused),
  reannounce, and remove. The remove confirmation defaults to keeping files;
  checking delete only removes local files under a writable binding (created by
  spill or adopted via `--adopt-partial`); read-only adopted seeds and remote
  S3 bucket objects are never deleted.
- **Inspector tabs:**
  - **Overview:** Stable ID, full hashes, storage type (`Local disk` or
    `Remote S3 bucket`), and save path with copy buttons, metadata/layer state,
    lifetime accounting, active caps/seeding goals, S3 request/retry counters
    for remote torrents, and per-swarm completion delivery.
  - **Files:** Shows the local destination directory (with final file paths) or
    the S3 bucket/prefix/endpoint banner for remote torrents, plus a searchable,
    paginated file manifest with per-file verified progress and batch priority
    editing (`All normal`, `Skip all`, `Save changes`, `Discard`) that applies
    live without restarting a running torrent. Virtual padding entries are
    marked and locked to `skip`.
  - **Peers:** Active peers with direction (`inbound`/`outbound`), transport
    (`tcp`/`utp`/`http`), encryption (`rc4`/`plaintext`), rates, totals, and
    hover diagnostics.
  - **Sources:** Editable discovery toggles (`trackers`, `dht`, `pex`, `web_seeds`)
    plus tracker, DHT, and web-seed tables.
- **Remote storage badge & API boundary:** Remote torrents show an **S3** badge
  in the torrent table. `export_catalog`, `publish` with `key_file`, and
  `unpublish` with `delete_key: true` are rejected with HTTP `403` on `/api`
  and are available only over the local Unix control socket.
- **Session limits & Torrent limits:** Edit daemon-wide caps (**Session limits**,
  reset on daemon restart) or per-torrent caps (**Torrent limits**, saved across
  restarts) in MiB/s without restarting transfers. Active non-zero session caps
  appear as a clickable badge in the overview bar. **Seeding rules** edits upload
  ratio (against data size) and active seeding hours.
- **Daemon status & Logs:** Click the footer indicator for listeners, inbound
  public peer counts and recency, LSD, port mapping status/errors, session caps,
  and debug-log health. Click **Logs** for a 64 KiB tail of `debug.log` with
  follow (auto-pauses if you scroll up), refresh, and copy. If the daemon restarts
  and rotates its token, the UI pauses polling and prompts (or auto-reloads when
  no dialog is open).

Downloaded totals include corrupt payload and re-downloads, not adopted files.
Current-run counters reset when a torrent restarts; lifetime counters survive
restarts. Hover over a table total for its exact byte count. See
[Accounting in JSON](cli.md#accounting-in-json) for field definitions.

## Security model

- When bound to a loopback address (the default), the server accepts only
  loopback addresses (`127.0.0.0/8`, `[::1]`) or `localhost` as the `Host`
  header (including when SSH forwards a different local port) to prevent DNS
  rebinding. When explicitly bound to a non-loopback address (for example
  `0.0.0.0:8080` or a LAN/VPN IP), any valid `Host` header is accepted and the
  daemon logs a startup warning; note that this also disables the loopback
  `Host`-header DNS-rebinding check for browsers that can reach that address.
- If `Origin` is present it must match `http://{Host}` or `https://{Host}`.
  Disallowed `Host`/`Origin` requests receive HTTP `403`.
- Every API request must carry the `X-Spill-Token` header. The page embeds a
  random token generated when the daemon starts; missing or stale tokens receive
  HTTP `401` with a JSON error body.
- Cross-origin requests are rejected.

This protects against CSRF from other websites in your browser. It is **not**
authentication: anyone who can reach `web_listen` can load the page and read its
token. Keep `web_listen` on loopback (or disabled) unless access is restricted
by a firewall, private network/VPN, or authenticating reverse proxy.

## HTTP API

All `/api*` endpoints require `POST` (`GET` returns `405 Method Not Allowed`),
the `X-Spill-Token` header, and return `Cache-Control: no-store`. For local
scripts on the same machine, prefer `spill --json` or the
[Unix control socket](cli.md#control-protocol), which need no token extraction.

Every JSON response uses the control envelope `{"code":N,"data":…,"error":…}`.
Authentication/origin failures return HTTP `401`/`403` and malformed request
bodies return HTTP `400`; dispatched control operations return HTTP `200`, so
callers must check `"code" == 0` in the JSON body (nonzero codes match CLI exit
codes: `1` operation failed, `2` invalid input, `3` not found, `4` unavailable).

When calling the HTTP API from a script, read the current token from
`<meta name="spill-token" content="…">` on `GET /` (it rotates on every daemon
restart):

```sh
TOKEN="$(curl -s http://127.0.0.1:8080/ | sed -n 's/.*name="spill-token" content="\([^"]*\)".*/\1/p')"
```

### `POST /api`

A JSON body with an `op` field, limited to 2 MiB:

```sh
curl -s http://127.0.0.1:8080/api \
  -H "X-Spill-Token: $TOKEN" -H 'Content-Type: application/json' \
  -d '{"op":"set","id":"3f2a","values":{"upload_limit":1048576}}'
```

Operations: `add` (magnets, torrent URLs, or base64 metainfo), `get`, `set`,
`list`, `status`, `files`, `export`, `pause`, `resume`, `recheck`, `reannounce`,
`add_peers`, `remove`, `health`, `logs`, `set_bandwidth`, `subscribe`,
`subscriptions`, `pause_subscription`, `resume_subscription`,
`refresh_subscription`, `unsubscribe`, `publish`, `publications`, `unpublish`,
`shutdown`. `subscribe` enforces the same
`output_dir`/`remote` validation as `add`; `publish` with `key_file` and
`unpublish` with `delete_key: true` return HTTP `403`. `list` and
`status` accept optional `"summary": true`
to omit per-peer, tracker, DHT, web-seed, and storage arrays (the web UI polls
`status` with `"summary": true` and fetches `get` for the focused torrent).

For `set_bandwidth`, send at least one of `download_limit` or `upload_limit`,
for example `{"op":"set_bandwidth","upload_limit":1048576}`. Rates are
unsigned integers in payload bytes per second (`0` means unlimited). Omitted
caps stay unchanged. The response data contains both effective caps. The
change lasts until the daemon restarts and does not restart torrents. The same
operation is available on the Unix control socket.

For a URL add, send `{"op":"add","url":"https://example.org/file.torrent"}`
with optional `output_dir`, `remote` (`true` to store pieces in configured
`[remote_storage]`, incompatible with `output_dir` and `adopt_partial`),
`adopt_partial` (`true` to adopt an existing partial directory in place),
`paused`, and `settings` fields. For example,
`{"op":"add","url":"https://example.org/file.torrent","paused":true,"settings":{"web_seeds":false}}`
fetches metainfo but does not start discovery or payload transfer. Settings merge
with daemon defaults and are validated before saving. See the
[control protocol](cli.md#control-protocol).

The `get` response includes `transfer.peers[].transport`: `"tcp"`, `"utp"`
or `"http"` (web seed), just like the Unix control API. The same diagnostics
include per-peer and owner-total `utp_retransmits`, and `pending_contacts`;
see [Command line](cli.md#commands) for their meaning. The same stable-ID and
full-hash alias lookup applies over HTTP, including 64-digit v2 hashes. See
[Identity and discovery in JSON](cli.md#identity-and-discovery-in-json) for
format, metadata readiness, and per-swarm completion/tracker/DHT fields.

### `POST /api/logs`

Returns a bounded tail of the configured `<state_dir>/debug.log`. The request
body is optional and ignored, with a 64 KiB limit. Clients cannot choose a file
path. The control response envelope's `data` contains `enabled`, `text` and
`truncated`:

```json
{"code":0,"data":{"enabled":true,"text":"…","truncated":false},"error":null}
```

At most 64 KiB are read per request. If older bytes are omitted, `truncated`
is true and the first cut line is discarded. Invalid UTF-8 is replaced for
text display. When file logging is disabled (or `debug.log` does not exist yet), `text` is
empty. Read failures return a nonzero code
and an error message, not an empty success. Responses use `Cache-Control:
no-store`. Like other API access, this is not authentication against local
users; logs may contain sensitive operational details.

### `POST /api/upload`

Upload a `.torrent` file as the raw request body (at most 128 MiB). Optional
query parameters are `output_dir` (URL-encoded path), `remote=true` (store
pieces in configured `[remote_storage]`, incompatible with `output_dir` and
`adopt_partial`), `adopt_partial=true`, `paused=true`, and `settings` (a
URL-encoded JSON object of initial overrides):

```sh
curl -s "http://127.0.0.1:8080/api/upload?output_dir=%2Fsrv%2Ftorrents" \
  -H "X-Spill-Token: $TOKEN" -H 'Content-Type: application/x-bittorrent' \
  --data-binary @file.torrent
```
