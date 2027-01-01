# Limits and performance

## Hard limits

Torrents beyond these limits are refused when added.

| Limit | Value |
|---|---|
| `.torrent` or resolved magnet metadata size | 512 MiB |
| Bencode nodes in metainfo (including dictionary keys) | 50,000,000 |
| Pieces per torrent | 2,097,152 |
| Piece size | 512 MiB |
| Data files per torrent (excluding padding) | 2,000,000 |

V2 expanded piece commitments, cached proof-tree nodes above the piece layer,
and expanded paths share a separate admission budget of 512 MiB. Proof trees are
cached per file root on first use. Long paths and hybrid layouts can hit the
metadata limits before the file count limit.
Magnet size admission includes its trackers and required piece layers and runs
before layer acquisition.

Up to three peers can independently supply a magnet's info dictionary. For
dictionaries up to 16 MiB, spill requests one block at a time from each peer.
Only one peer at a time can supply a larger dictionary. It gets batches of up
to 16 blocks. If a batch is rejected or only partly answered, spill retries
missing blocks one at a time. Small transfers continue independently. When
the metadata slots or the session peer limit are full, a new inbound or
outbound connection can replace a peer still waiting to start a large transfer.

Buffers grow as replies arrive and share a session-wide receive budget
(`metadata_memory_bytes`, 512 MiB by default, at least 64 KiB) across both
downloads and `inspect` calls. When concurrent resolutions contend for the
budget, the oldest borrower has priority and younger resolutions yield their
partial receive buffers until capacity frees. Trackers, piece layers, parsing
and file layouts use additional memory.

Magnet resolution has a 30-minute overall limit. Within that limit:

- **Peer response:** A peer has 30 seconds to answer a request. Each requested
  block received renews that peer's timer. A serial retry gets its own 30 seconds.
- **Resolution progress:** Discovery lasts 45 seconds. Transfers that supplied
  data during discovery can finish on their own response timers. Failed attempts
  don't restart discovery. Only a validated info dictionary or a new verified
  piece-layer range starts a fresh 45-second window.
- **Large sources:** Peers queued during discovery or blocked by a transfer
  that started during discovery get a turn if it fails. A handoff after discovery
  can't start another round of retries with new peers. A productive source on
  pace to finish within the 30-minute overall limit is kept. If a queued
  alternative is waiting (or a new connection arrives when only one peer slot is
  available) and the current source has fallen behind the pace needed to finish
  in time after a 30-second grace period, it yields to the alternative. Replacing
  a queued alternative doesn't reset the grace period or pace window.

Only the first 32 web seeds of a torrent are used.

Offline [torrent creation](cli.md#creating-torrents) uses the same file, piece
count, and metainfo-size ceilings. It accepts power-of-two piece sizes from
32 KiB to 256 MiB (default 256 KiB), follows symlinks, and limits paths to
32 levels including the torrent root. It rejects entirely empty directories;
zero-length files are supported. A fixed piece size that would exceed the
piece count or metainfo-size limit must be increased explicitly.

Daemon-wide limits:

| Limit | Value |
|---|---|
| Online torrent inventory | `active_downloads` (up to 64) plus `active_seeds` (up to 100,000 configurable; not a measured capacity) |
| Connections per torrent (`peers`) | 4096 (default 50) |
| Running peer-wire connections per session | `session_peers` (defaults to `min(active_downloads + active_seeds, 64) × peers`) |
| Session magnet metadata receive budget | `metadata_memory_bytes` (default 512 MiB, minimum 64 KiB) |
| Peers uploaded to at once, per torrent (`upload_slots`) | `1`–`4096` (default `8`), or `0` to unchoke every interested peer |
| Config file size | 64 KiB |

There is no limit on how many torrents the catalog holds; torrents beyond the
active slots wait as `queued`.

Library callers have the same per-torrent resource bounds: `Profile.peers` must
be 1–4096, `write_queue_bytes` must be 16 KiB–1 GiB, and `upload_slots` must be
`Some(1..=4096)` or `None` (unchoke every interested peer).
Admission and magnet metadata resolution reject invalid profiles with
`InvalidInput` before starting work. `Profile::validate()` checks these bounds
without starting an execution.

Canonical peer replacement (BEP 40) may retain one waiting socket per torrent
while the evicted peer task joins. The waiting socket starts no peer task until
capacity is released. Running TCP and uTP peers share a session-wide limit;
idle torrents do not reserve connection slots, and no torrent is guaranteed a
share. New outbound dials wait when the session is full unless they can
replace a metadata peer as described above. Pending listener handshakes and dials have
separate limits.

## Holepunch coordination

BEP 55 uses the ordinary session dial-token, pending-dial, peer and uTP limits;
it has no reserved dial capacity or guaranteed admission latency.

| Bound | Value |
|---|---|
| Pending rendezvous per torrent | 8, at most one per target and introducer |
| Rendezvous lifetime, including output queueing | 10 seconds |
| Queued holepunch messages per connection | 8 |
| Queued punch dial lifetime | 3 seconds |
| Incoming rendezvous processed per connection | 4 per 10-second window |
| Incoming connect messages processed per connection | 4 per 10-second window |
| Retained PEX introductions per connection | 200 |

Each incoming-message window starts on its first message. Rejected and
duplicate requests consume the allowance too; excess requests are ignored
without a reply. The next message after the window expires starts a new one.
Relay pairs are queued only if both connections' output queues have room.
Expired punch-only dials are dropped. Upgraded ordinary contacts return to
their original source and schedule. Duplicate introductions do not extend
a queued punch's lifetime.
PEX introductions follow the existing one-minute receive gate and disappear
when the connection closes or disables PEX.

## Resource use

- **Memory**: each running torrent reserves `write_queue_bytes` (16 MiB by default)
  for queued writes. Local uploads rely on the OS file cache; remote S3 storage
  adds a shared read cache of 512 KiB chunks (`64 MiB` in the library; daemon
  defaults to 5% of memory clamped to `64 MiB`–`256 MiB`, configurable via
  `read_cache_bytes`) with in-flight request coalescing (note: an isolated cold
  16 KiB block read fetches up to 512 KiB from the bucket—up to 32× read
  amplification if neighboring blocks are not requested). In-flight blocks,
  peer buffers, metainfo and per-file paths and fingerprints are additional;
  the reservation is not a process memory limit.
- **Open files**: fully verified, completed seeds share a pool of up to 512 open
  payload files per session, plus one shared directory handle per distinct output
  root. During verification, recovery and downloads, torrents with up to 512
  data files keep those files open. Larger torrents cache up to 32 payload
  handles per torrent and check file identity when reopening a file. At
  completion, the writer can sync up to 16 batches concurrently. Until seeding
  or shutdown, each torrent also holds one handle per distinct directory
  directly containing payload files. Large writable torrents lock these
  directories exclusively, so another torrent cannot write or remove even
  unrelated files in the same directory. Smaller torrents share directory
  locks and lock individual files. A layout with one file per directory
  still needs a directory handle per file.
  The daemon raises its soft descriptor limit at startup on
  Linux to the hard limit. On macOS it uses the smaller of the hard limit and
  `kern.maxfilesperproc`; see [Troubleshooting](troubleshooting.md#macos-file-descriptor-limit).
- **Threads**: 2–4 async worker threads run the daemon; disk I/O and hashing
  run on a blocking thread pool.

## Measured baselines

Measured on a Linux desktop (Intel Core Ultra 7 265, 20 cores, ext4 on LUKS) on
a local network, against Transmission 4.1.4 and libtorrent 2.1.3. These are
controlled local workload measurements, not universal capacity guarantees.
Historical validation records and workload details are in
[the baseline records](https://github.com/spillrs/spill/tree/main/tests/interop/baselines).

| Scenario | Result |
|---|---|
| 1 GiB from one Transmission seed (TCP, 1 MiB pieces) | spill 11.6 s total (1.25 s active payload, 862 MB/s, 76 MiB peak memory); Transmission 19.5 s total (9.06 s active payload, 118 MB/s) |
| 8 leechers × 256 MiB from one Transmission seed (TCP, 1 MiB pieces) | spill 11.3 s total (2.05 s active payload, 1,046 MB/s aggregate, 713 MB seed upload); Transmission 13.7 s total (3.59 s active payload, 598 MB/s aggregate, 2,149 MB seed upload) |
| 33 torrents, 768 MiB, 4 download slots (60 s soak) | 34.5 MiB peak memory, 62 open files, 4.4 ms p95 control latency |
| Restart with 33 complete torrents | 0.11 s, 18.9 MiB peak memory, nothing downloaded again |
| One torrent with 100,000 files (flat; 64 × 256 KiB nonempty) | 181.8 MiB peak memory, 53 open files, 0.88 ms p95 control latency; download 3.0 s, restart 1.18 s |
| One torrent with 100,000 files (1,000 directories; 64 × 256 KiB nonempty) | 214.2 MiB peak memory, 1,052 open files, 0.91 ms p95 control latency; download 3.0 s, restart 1.44 s |
| Create 1 GiB torrent (1 MiB pieces, warm cache, 20 cores) | spill 0.042 s v1 / 0.043 s v2 / 0.064 s hybrid (0.48 s at `-t 1`); transmission-create 0.48 s v1; libtorrent 0.48 s v1 / 0.71 s hybrid |

Total peer-wire times include startup and the seed's initial choking delay;
active payload times run from the first observed payload byte to completion.
Filesystem caches were not dropped, and completion is not defined identically:
spill includes its `fsync` durability barrier, while Transmission is observed
through RPC progress. The 33-torrent and 100,000-file workloads use local web
seeds, not a peer-wire swarm. Creation timings are medians of three warm-cache
runs using default flags (spill hashes pieces across available cores;
transmission-create and libtorrent's Python API hash single-threaded). See the
[measurement methodology](https://github.com/spillrs/spill/blob/main/tests/interop/README.md)
before drawing comparisons.

## Known gaps

- Automatic mapping supports NAT-PMP and UPnP IGD, not PCP or IPv6 pinholes.
- V2 and hybrid interoperability has been checked only against libtorrent
  2.1.2.0 on a controlled network; see [Scope](index.md#scope) and
  [v2 and hybrid torrents](v2.md#compatibility). Web-seed checks do not cover
  public-swarm capacity or HTTPS certificate interoperability.
