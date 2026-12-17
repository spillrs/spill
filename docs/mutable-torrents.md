# Mutable torrents (BEP 46)

spill resolves, subscribes to, and publishes updatable torrents using
[BEP 46](https://www.bittorrent.org/beps/bep_0046.html) on top of
[BEP 44](https://www.bittorrent.org/beps/bep_0044.html) Ed25519-signed DHT
mutable items. Both the daemon (CLI, Unix socket, and HTTP API) and the
embeddable Rust library support mutable feeds.

Instead of pointing to a fixed info hash (`xt=urn:btih:…`), a mutable magnet
points to a publisher's 32-byte Ed25519 public key (`xs=urn:btpk:…`) and an
optional salt (`s=…`). Each release is published as a signed DHT item containing
the current torrent's 20-byte v1 info hash (`ih`) and optional display name
(`n`) at a strictly increasing sequence number. Subscribers follow the permanent
magnet URI and pick up new releases without a central HTTP server or feed
tracker.

## Magnet format and inspection

```text
magnet:?xs=urn:btpk:<64-hex-public-key>[&s=<hex-salt>][&dn=NAME][&tr=URL][&so=…]
```

- `xs=urn:btpk:<64-hex>` identifies the publisher's Ed25519 public key.
- `s=<hex-salt>` is an optional hex-encoded BEP 44 salt (at most 64 bytes /
  128 hex digits). Its DHT target is `SHA-1(public_key || salt)`, so one keypair
  can publish independent salted channels.
- Retained `tr=` trackers, `dn=` display name, and BEP 53 `so=` file selections
  carry over onto the resolved torrent magnet.

Inspect a mutable magnet offline without touching the network or daemon:

```sh
spill inspect 'magnet:?xs=urn:btpk:0123…&s=6368616e6e656c'
spill --json inspect 'magnet:?xs=urn:btpk:0123…'
```

`spill inspect` reports `kind: "mutable_magnet"`, `public_key`, optional `salt`,
`dht_target`, `name`, and decoded `parameters`. A magnet carrying both `xt=` and
`xs=urn:btpk:` keeps `kind: "magnet"` and attaches the mutable metadata fields.

`spill add` rejects a mutable magnet that has no `xt=` info hash; use
`spill download` for a one-shot fetch or `spill subscribe` to track updates.

## One-shot downloads

Fetch the latest verified release once without a running daemon:

```sh
spill download 'magnet:?xs=urn:btpk:0123…' -o ./downloads
spill download 'magnet:?xs=urn:btpk:0123…' --dht-bootstrap router.example:6881
```

`spill download` queries the DHT with a 45-second resolution deadline, verifies
the Ed25519 signature and canonical bencode payload, resolves the target info
hash into a torrent, downloads it into the output directory, and exits cleanly.
With `--json`, the output includes `public_key`, optional `salt`, `dht_target`,
and `seq`.

## Subscribing to a feed

Subscribe in the daemon to poll a mutable magnet automatically and download each
newer verified sequence number:

```sh
spill subscribe 'magnet:?xs=urn:btpk:0123…' \
  --output /srv/feeds \
  --retention delete-payload \
  --poll-interval 30m
```

Useful management commands:

```sh
spill subscriptions                  # list subscriptions and status
spill refresh-subscription ID        # poll the DHT immediately (bypasses pause)
spill pause-subscription ID          # stop automatic polling and reannouncement
spill resume-subscription ID         # resume polling and trigger an immediate poll
spill unsubscribe ID                 # stop tracking; keep current torrent and files
spill unsubscribe ID --remove-torrent
spill unsubscribe ID --delete-payload
```

Subscription and publication `ID` arguments accept the 40-character DHT target,
an unambiguous 64-character public key (when only one feed uses that key), or a
unique prefix of either.

### Polling and subscriber reannouncement

- `--poll-interval` accepts raw seconds or duration units (`s`, `m`, `h`, `d`).
  The default is `30m` and the minimum is `60s`.
- `--paused` saves the subscription without running an initial poll.
  `pause-subscription` pauses automatic polling without pausing the current
  torrent; `resume-subscription` resumes polling and polls immediately.
  `refresh-subscription` polls right away even while paused.
- Initial `--set KEY=VALUE` overrides merge with daemon defaults and apply to
  each resolved torrent admitted by the subscription.
- Because BEP 44 DHT entries expire after two hours, an unpaused subscription
  that holds a verified signed item reannounces it to the DHT roughly every hour
  on a best-effort basis to help keep the feed alive.

### Version directories and S3 storage

For local subscriptions, spill places each resolved version in its own isolated
directory beneath `--output` (default `download_dir`):

```text
<output_dir>/<target[..16]>/seq-<seq>-<info_hash[..12]>/
```

Updated releases with the same torrent root name—or multiple salted channels
sharing one public key—never collide on disk. Pass `--remote` (incompatible with
`--output`) to store resolved versions in the configured
[`[remote_storage]`](remote-storage.md) S3 bucket instead of local directories.

### Retention and rollback

`--retention` controls what happens to a previous subscription-owned torrent
once the feed advances to a new info hash:

| Policy | Behavior |
|---|---|
| `keep` (default) | Keep older versions in the daemon and on disk. |
| `remove` | Remove the previous torrent once the replacement resolves its metadata, keeping its files on disk. |
| `delete-payload` | Remove the previous torrent and delete its writable payload (and empty version directory) once the replacement finishes downloading. |

- **Download slot release:** Under `remove` or `delete-payload`, if a
  subscription-owned incomplete version is superseded before it finishes, spill
  releases its download slot so the replacement can start even under tight
  `active_downloads` caps, without deleting its payload early.
- **Rollback and chaining:** If a publisher rolls back to a version whose
  retirement is still pending, that pending retirement is cancelled. If another
  update arrives before a pending retirement completes, the pending retirement
  waits for the newest replacement.
- **Ownership safety:** If a feed resolves to an info hash that already exists
  in the daemon, spill links the subscription to it without taking ownership and
  never retires or deletes it. Manually removing a subscription's current
  torrent clears ownership so re-adding it elsewhere is treated as independent.
  `unsubscribe --remove-torrent` and `unsubscribe --delete-payload` act only on
  a current torrent owned by that subscription and unreferenced by any other
  subscription.

## Creating and running a mutable swarm

A mutable torrent swarm has two moving parts: the **DHT pointer** (which maps
your public key to the current torrent's info hash and expires after two hours
unless republished) and the **BitTorrent swarm** itself (which serves the
torrent's metadata and payload). Both require the daemon to stay online with
DHT enabled (and ideally reachable inbound TCP/UDP, or a public tracker).

### 1. Prepare and create the initial release

Put your release files in a directory and create a public **v1** or **hybrid**
`.torrent` (private torrents and pure v2-only torrents cannot be published with
BEP 46):

```sh
# Trackerless (pure DHT):
spill create ./dataset-v1 -o dataset-v1.torrent

# Or include public tracker(s) for faster peer/metadata discovery:
spill create ./dataset-v1 -a udp://tracker.example:6969/announce -o dataset-v1.torrent
```

### 2. Seed the release in the daemon

Add the `.torrent` pointing `--output` at the **parent** directory of
`./dataset-v1` so spill verifies the existing files and starts seeding them
read-only (without copying or modifying them):

```sh
ID1=$(spill add dataset-v1.torrent --output .)
spill wait "$ID1"
```

Verify the torrent is `seeding` (`spill get "$ID1"`) and that the daemon's DHT
is active (the default `dht = true` and `dht_bootstrap` routers).

### 3. Publish the feed and share the link

```sh
spill publish "$ID1" --name dataset-v1
```

`spill publish` generates an Ed25519 keypair under `<state_dir>/keys/`,
publishes sequence `1` to the DHT, and prints the permanent mutable magnet:

```text
magnet:?xs=urn:btpk:<64-hex-public-key>
```

Share that URI with subscribers. If your torrent uses public trackers, you can
append `&tr=…` parameters to the shared magnet URI—spill carries those tracker
hints onto every resolved release so subscribers can fetch metadata even faster.

Keep the daemon running: it seeds the torrent data and automatically republishes
the signed DHT item every hour (ahead of the two-hour BEP 44 expiry).

### 4. How subscribers join

Subscribers can either fetch the current version once or subscribe in a daemon:

```sh
# One-shot download of whatever version is currently published:
spill download 'magnet:?xs=urn:btpk:<64-hex-public-key>' -o ./downloads

# Or track every future update automatically:
spill subscribe 'magnet:?xs=urn:btpk:<64-hex-public-key>' \
  --output /srv/feeds \
  --retention delete-payload
```

Active subscribers also reannounce the latest verified signed item to the DHT
hourly and seed the resolved torrent, strengthening both the pointer and the
swarm.

### 5. Ship an update

Create and start seeding the new release first so peers can immediately fetch
its metadata and pieces when the pointer moves, then update the publication:

```sh
spill create ./dataset-v2 -o dataset-v2.torrent
ID2=$(spill add dataset-v2.torrent --output .)
spill wait "$ID2"

# TARGET is the 40-char target (or unique prefix / pubkey) from `spill publications`
spill publish "$ID2" --update TARGET --name dataset-v2
```

Keep seeding the previous torrent (`$ID1`) while subscribers transition if you
want in-flight downloads of v1 to finish, then remove `$ID1` whenever you are
ready. Subscribers polling the same `magnet:?xs=urn:btpk:…` URI will pick up
sequence `2` automatically.

### 6. Multiple channels and publisher migration

- **Multiple channels on one key:** Pass `--key-file <state_dir>/keys/<pubkey>.key`
  with distinct hex `--salt` values—for example `--salt 737461626c65` (`stable`)
  and `--salt 6e696768746c79` (`nightly`). Each salted feed gets its own DHT
  target (`SHA-1(public_key || salt)`) and independent sequence counter.
- **Migrating to a new host:** Copy `<state_dir>/keys/<pubkey>.key` to the new
  host (remember `spill export-catalog` excludes private keys), seed the next
  release torrent there, and run `spill publish "$ID" --key-file /path/to/<pubkey>.key`
  (adding `--salt HEX` if salted). spill queries the DHT for the live sequence
  number and advances past it automatically; if the DHT is unreachable during
  migration, pass `--seq N` explicitly.

## Publishing reference

Useful publication commands:

```sh
spill publish TORRENT_ID [--update ID] [--salt HEX] [--name NAME] [--key-file PATH] [--seq N] [--republish-interval DURATION]
spill publications
spill unpublish TARGET
spill unpublish TARGET --delete-key   # local CLI only; rejected if key is shared
```

### Eligible torrents

BEP 46 carries a 20-byte SHA-1 info hash (`ih`), so `publish` accepts resolved,
public **v1** and **hybrid** torrents. Unresolved magnets, private torrents
(BEP 27), and pure v2-only torrents are rejected.

### Keys, salts, and backups

- When you run `spill publish` without `--key-file`, spill generates a fresh
  Ed25519 keypair and stores the 32-byte raw seed at
  `<state_dir>/keys/<64-hex-pubkey>.key` (`0o700` directory, `0o600` file).
- Keys live outside `catalog.sqlite` so `spill export-catalog` backups never
  include private signing keys. Back up `<state_dir>/keys/` separately if you
  need to migrate or recover a publisher.
- Pass `--key-file PATH` (local CLI only) to import an existing 32-byte raw
  Ed25519 seed, or combine `--key-file` with `--salt HEX` to publish multiple
  salted feeds under one public key.
- When importing an existing key with no trustworthy local sequence history,
  spill checks the DHT for existing sequence numbers before publishing. If DHT
  discovery fails (for example during an outage), publication is refused rather
  than risking a sequence-1 overwrite; pass `--seq N` to supply an explicit
  recovery sequence.

### Durability, retries, and conflicts

Each publication has one of three states in `spill publications`:

| State | Meaning |
|---|---|
| `pending` | Signed item is saved durably in the catalog and awaiting DHT acknowledgement; retries automatically with exponential backoff (2 seconds up to 5 minutes). |
| `published` | Stored on at least one remote DHT node; republished automatically every `--republish-interval` (default `1h`, minimum `60s`) so it stays ahead of the two-hour BEP 44 expiry. |
| `conflict` | A verified remote item at a higher sequence number (or the same sequence with a different payload/signature) was observed on the DHT. Periodic republishing pauses until resolved. |

- **Persist before publish:** Every new or updated publication persists the
  exact signed item as `pending` before issuing DHT writes, so crashes or
  temporary DHT outages recover idempotently without skipping sequence numbers.
- **CAS and conflict recovery:** Updates send BEP 44 conditional CAS (`cas`). If
  a verified conflict is observed on the DHT, spill advances persisted sequence
  history to at least the observed remote sequence so sequence numbers never
  regress even if the remote item later expires. Resolve a conflict by running
  `spill publish TORRENT_ID --update TARGET` (or with an explicit `--seq N`).
- **Unpublishing:** `spill unpublish ID` stops republishing while retaining
  sequence history and the key file by default. Pass `--delete-key` (local CLI
  only) to remove the key file when no other active publication shares that
  public key.

## Control socket and HTTP API

All subscription and publication operations (`subscribe`, `subscriptions`,
`pause_subscription`, `resume_subscription`, `refresh_subscription`,
`unsubscribe`, `publish`, `publications`, `unpublish`) are available over the
[Unix control socket](cli.md#control-protocol) (`spill --json`) and
[`POST /api`](web.md#post-api).

For local-filesystem boundary safety, `publish` with `key_file` and `unpublish`
with `delete_key: true` are rejected with HTTP `403` on `/api` and require the
local Unix control socket.

## Rust library

Engine applications can work directly with BEP 44 mutable DHT items and BEP 46
magnets/payloads without the daemon:

- `spill::protocol::dht::mutable::{MutableKeypair, MutableItem}` — load a
  32-byte Ed25519 seed (`MutableKeypair::from_seed`), validate canonical
  bencode values, and sign or verify BEP 44 items.
- `spill::protocol::magnet::{MutableMagnet, Bep46Payload}` — parse/format
  `xs=urn:btpk:` URIs, derive the DHT target, encode/decode canonical `{ih, n}`
  payloads, and materialize resolved immutable magnet URIs.
- `Session::dht_get_mutable(public_key, salt, min_seq)` and
  `Session::dht_put_mutable(&item, cas)` — perform dual-stack iterative BEP 44
  lookups and conditional writes (returning `DhtPutReport`, including
  `verified_conflict`, `stored`, `cas_conflicts`, and `seq_conflicts`).

See the [runnable `resolve_mutable` example](library.md#runnable-examples)
for a one-shot lookup, and the rustdoc API reference for full signatures.

## Protocol bounds

Wire limits, datagram ceilings (2048-byte scoped BEP 44 ceiling with 1200-byte
contact trimming on item-bearing replies), responder store bounds (2048 entries,
two-hour expiry), and CAS-before-sequence (`301`/`302`) error rules are
documented in [DHT storage (BEP 44)](networking.md#dht-storage-bep-44).
