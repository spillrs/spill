# Torrents

## States

`spill list` and the web page show one state per torrent:

| State | Meaning |
|---|---|
| `queued` | Waiting for a free download or seed slot. |
| `starting` | Admitted; preparing to run. |
| `metadata` | A magnet link is fetching the torrent's metadata from peers. |
| `recovering` | Opening files and checking which pieces are already valid. |
| `checking` | Running an explicit `recheck`. |
| `downloading` | Transferring data. |
| `seeding` | Complete (for the selected files) and uploading. |
| `paused` | Stopped by you, a seed goal or a permanent input error. Stays stopped across restarts. |
| `retrying` | Failed; spill retries automatically. `get` shows the error and when the next attempt happens. |

## Queueing

`active_downloads` and `active_seeds` limit how many torrents run at once, as
two separate pools. A torrent counts as a seed once it is complete. Torrents
that don't fit wait as `queued` and start in the order they were added when a
slot frees up. A torrent that is already running keeps its slot: resuming or
adding another torrent never stops one that is transferring.

## Adding torrents

To make a `.torrent` from your own files first, use
[`spill create`](cli.md#creating-torrents). Creation works without a daemon and
does not automatically add the torrent.

Add a local `.torrent` file, an HTTP(S) torrent URL, or a magnet link.
Metainfo and magnets may be v1, v2-only or hybrid; see
[v2 and hybrid torrents](v2.md). Private torrents require a `.torrent` file.
The daemon fetches torrent URLs and checks the file before adding it. A magnet
link is added right away and resolves its metadata from peers found via its
`tr=` trackers, the DHT and, when enabled, local service discovery. Incoming peers
can supply metadata too. Tracker announces have a 30-second completion deadline
and skip failed trackers during their per-tracker retry backoff. Magnet trackers
are kept for the download, one tier per valid `tr=` in link order, keeping only
an exact duplicate URL's first occurrence. See [Trackers](networking.md#trackers)
for ordering, timing and remaining differences from libtorrent.
Live metadata connections continue
into payload transfer with their negotiated extensions and piece availability;
peers need not advertise a listening port or reconnect after metadata validates.

Magnet parameter names are case-insensitive and numeric suffixes such as `tr.1`
are ignored. Invalid tracker hints and malformed percent escapes in `tr`/`ws`
values are skipped; input budgets and destination restrictions still apply.
The last `dn` display name wins. `so` selects files after metadata resolution
(see [File selection](#file-selection)). `ws`, `x.pe` and `xl` do not supply web
seeds, explicit peers or size hints. v1/v2 topics can be combined,
but conflicting hashes of the same version are rejected.

Use `spill add SOURCE --paused` to add without starting discovery or payload
transfer. Set initial overrides atomically with repeated `--set KEY=JSON` options,
for example `--set dht=false --set pex=false`. Omitted settings inherit daemon
defaults. HTTP(S) torrent URLs still fetch metainfo when added paused.

Torrents are saved under the output directory: a single-file torrent as one
file, a multi-file torrent in a directory named after the torrent. Names are
made safe for the filesystem: invalid UTF-8 sequences, `:` and `\` become `_`,
components such as `..` are rejected, and replaced or over-long names carry a
short hash to distinguish them. Remaining path collisions are rejected.

### Existing files

- If **all** of a torrent's files already exist at the destination, spill
  verifies them and seeds them without downloading. These adopted files are
  treated as read-only: spill never writes to or deletes them. Keep them unchanged
  while seeding. Leaf file symlinks to regular files are followed read-only for
  adopted seeds (directory symlinks and symlinks on writable downloads or
  deletion are rejected). When reopening a file for upload, spill checks its
  device, inode, size, and modification time. If those changed, the torrent
  stops serving and needs rechecking. Creating a hardlink on its own does not
  invalidate the seed.
- If only **some** of them exist, or a directory sits where a file should go,
  the torrent enters the catalog and pauses during startup with `last_error`
  set to `file already exists; choose another output directory`. spill never
  overwrites files it didn't create unless you opt in. Move the conflicting
  files away and `resume`, run `spill remove ID` before re-adding with another
  `--output`, or pass `--adopt-partial` to `spill add` / `spill download` to
  adopt an existing partial directory in place.
- With **`--adopt-partial`**, spill leases existing single-link regular files
  (refusing symlinks and hard-linked files), records a writable binding (which
  grants `remove --delete-payload` authority and resumes cleanly if interrupted
  before sizing finishes), verifies matching pieces, resizes or repairs
  mismatched/truncated files, and downloads missing ones.

### `.part` files

While downloading, each non-empty file is named `NAME.part`. When every piece
of a file is verified, it is renamed to `NAME`. A file you've set to `skip`
stays `.part` (and sparse) unless pieces shared with a selected file fill it.

## File selection

Magnet links support BEP 53 `so=0,2,4-8`: select only those zero-based file
indices, with inclusive ranges. Indices follow `spill files` order, including
padding entries, which remain skipped. Repeated `so` parameters are unioned.
Empty, malformed, descending or overflowing selections are input errors.
Indices beyond the manifest are ignored, and ranges are clipped to the file
list. If no data files remain selected, the target is empty; metadata is still
saved so files can be selected later. Selection survives restart.

Adding a magnet with `so` for an existing torrent enables referenced skipped
files at normal priority without deselecting others or lowering high priorities.
It returns the existing ID and preserves the destination, pause state and other
settings; other add options do not replace them. A duplicate that adds no files
leaves the running torrent and its connections untouched. Before metadata arrives, new
indices extend the pending selection. An existing all-files selection stays all
files. Without `so`, adding an existing torrent remains an error. All supplied
hash topics must already identify the same entry.

`spill files ID` lists every file with its verified progress and priority (and
marks virtual BEP 47 padding entries). Set priorities with a full array
`set ID 'file_priorities=[...]'` or a sparse index map
`set ID 'file_priorities={"1":"skip","2":"high"}'`, using `skip`, `normal`, or `high`.
Once metadata is available, priority updates apply live without restarting a
running torrent (canceling in-flight requests for newly skipped pieces):

- `high` files are fetched before `normal` ones.
- `skip` files are not requested. Pieces that span a selected and a skipped
  file are still downloaded completely, so part of a skipped file may be written.
- A torrent is complete, and starts seeding, when every selected file is.
- Padding files (BEP 47) are never written to disk and must be `skip`.

Finishing only a subset makes spill a partial seed (BEP 21). It continues
uploading and tells peers it is upload-only; tracker announces use `paused`
without claiming the whole torrent is complete. This is different from pausing
the torrent. See [Networking](networking.md#trackers).

## Seeding goals

A torrent pauses itself when it reaches `seed_ratio` (uploaded bytes divided by
the torrent's data size, excluding virtual padding) or `seed_time` (seconds spent
seeding, not counting pauses or downtime). Seeding duration is measured by the
engine at lifecycle transitions, not inferred from supervisor sampling. Uploaded
bytes and seeding time are saved and survive restarts.

## Accounting

Each torrent keeps lifetime downloaded/uploaded payload totals, seeding time,
and added/completed/last-transfer timestamps. Adopted files contribute verified
progress but no downloaded traffic. Corrupt payload and re-downloads count as
traffic, so downloaded bytes can exceed the torrent's size. Persistent
`hash_failed_bytes` and `hash_failed_pieces` count failed downloaded-piece hash
checks (including repeated failures), not corruption found during startup or
recheck. They indicate wasted traffic, but cannot by themselves distinguish bad
sources from local storage problems. Seeding time includes
idle time while ready and complete, not just time spent sending bytes.

Accounting is saved about every minute, on recorded completion-state changes,
and when a run stops. An abrupt crash can lose accounting since the last
checkpoint; power loss can also lose recent SQLite commits. There is no stored
time series. Removing a torrent deletes its accounting.

Completion and selected-file progress remain available while paused or queued.
See [Command line](cli.md#accounting-in-json) for field definitions. Seed ratios
continue to use lifetime uploaded bytes divided by the full torrent size, not
by downloaded bytes or selected-file size.

## Recheck

`spill recheck ID` hashes every piece on disk, records the result, then
leaves the torrent paused. Resume it to continue: missing or corrupt pieces are
downloaded again, and a complete torrent seeds. Recheck after moving files,
editing them, or an unclean power loss during a download.

A magnet with unresolved metadata may use its enabled trackers or DHT to obtain
metadata first. The subsequent scan never downloads missing payload or serves
pieces. Library offline rechecks require supplied metainfo.

## Restarts, crashes and durability

spill saves each torrent's verified pieces together with a fingerprint (size,
modification time and identity) of every file:

- every two minutes while a torrent runs,
- when it completes,
- when it stops.

On the next start, files whose fingerprint still matches are trusted; pieces
in files that changed are hashed again. A crash therefore costs at most the
unsaved progress plus rehashing the files that were being written.

Like other clients, spill does not sync data to disk on every write. It syncs
a torrent's files once, when the download completes, before marking it complete.
After a power loss during a download, data written in the last moments may be
lost without changing the files' fingerprint; a `recheck` finds and repairs it.

## Failures and retries

If a torrent fails (disk full, permission denied, a file removed underneath
it), it shows the error and enters `retrying`. spill retries after 10 seconds,
doubling the delay each time up to 30 minutes. Pausing and resuming clears the
delay. Problems with a single peer, tracker or web seed never fail a torrent;
that source is dropped or retried on its own.

Permanent input and destination-conflict errors pause the torrent instead of
retrying, preserving `last_error` with `retry_at` set to zero across restarts.
This includes private magnets, duplicate hashes learned during metadata resolution,
and `file already exists` conflicts at the output path. Use a `.torrent` file for
a private torrent, remove a duplicate rather than retrying it, or clear the
conflict (or remove and re-add with another `--output`).

## Removing torrents

- `remove ID` deletes the torrent from spill and keeps all files.
- `remove ID --delete-payload` also deletes local files under a writable binding
  (files spill created or adopted with `--adopt-partial`), then any directories
  that became empty. Read-only adopted seeds and unrelated files in those
  directories are left alone, and non-empty directories are kept.

## Mutable feeds (BEP 46)

A BEP 46 mutable magnet identifies a feed by an Ed25519 public key and optional
hex salt (`magnet:?xs=urn:btpk:<64-hex>[&s=<hex-salt>]`) instead of a fixed info
hash. Each update is a BEP 44 signed DHT item containing a v1 info hash (`ih`)
and an optional display name (`n`) at a strictly increasing sequence number.

- **One-shot downloads:** `spill download 'magnet:?xs=urn:btpk:…'` resolves the
  latest signed item over the DHT (with a 45-second resolution deadline; pass
  `--dht-bootstrap HOST:PORT` to override default routers) and downloads that
  version into the output directory.
- **Daemon subscriptions:** `spill subscribe URI` polls the DHT periodically
  (default every 30 minutes; minimum 60 seconds) and downloads each newer
  verified sequence number. Pass `refresh-subscription ID` to poll immediately,
  or `pause-subscription` / `resume-subscription` to toggle automatic polling.
- **Isolated version directories:** Local subscriptions place each resolved
  version in `<output_dir>/<target[..16]>/seq-<seq>-<info_hash[..12]>/`, so
  updated releases with the same torrent name (or multiple salted feeds sharing
  one public key) never collide on disk.
- **Retention policies:** `--retention` controls what happens to a previous
  subscription-owned torrent once an update points to a new info hash:
  - `keep` (default): leave previous versions in the daemon and on disk.
  - `remove`: remove the previous torrent once the replacement resolves its
    metadata, keeping its files on disk.
  - `delete-payload`: remove the previous torrent and delete its writable
    payload (and empty version directory) once the replacement finishes
    downloading.
  If a feed rolls back to a version whose retirement is still pending, that
  retirement is cancelled. If another update arrives before a pending retirement
  runs, the pending retirement waits for the newest replacement.
- **Ownership safety:** If a feed resolves to an info hash already present in
  the daemon, spill links the subscription to it without taking ownership and
  never retires or deletes it. Manually removing a subscription's current
  torrent clears ownership so re-adding it elsewhere is treated as independent.
  `unsubscribe --remove-torrent` and `unsubscribe --delete-payload` act only on
  a current torrent owned by that subscription and unreferenced by any other
  subscription.
- **Subscriber reannouncement:** While unpaused, a subscription holding a
  verified signed item reannounces it to the DHT roughly every hour on a
  best-effort basis to help keep the feed alive.
- **Publishing feeds:** `spill publish TORRENT_ID` publishes a resolved, public
  v1 or hybrid torrent to the DHT (unresolved magnets, private torrents, and
  pure v2 torrents are rejected). Ed25519 keys are stored as 32-byte raw seeds
  under `<state_dir>/keys/<64-hex-pubkey>.key` (`0o700` directory, `0o600`
  file), outside `catalog.sqlite` so catalog backups never include private keys.
  Multiple salted feeds can share one key via `--key-file` and `--salt`.
  Each update persists the exact signed item as `pending` before writing to the
  DHT, retries `pending` items on a short exponential backoff (2 seconds up to
  5 minutes) if the DHT is temporarily unavailable, and republishes `published`
  items every hour (configurable via `--republish-interval`). If a verified
  conflicting item at a higher sequence number is observed on the DHT, the
  publication transitions to `conflict` and pauses periodic republishing until
  resolved with `spill publish TORRENT_ID --update ID`. `unpublish` retains
  sequence history and the key file by default so sequence numbers are never
  reused after DHT expiration; pass `--delete-key` over the local CLI to delete
  an unshared key file.
