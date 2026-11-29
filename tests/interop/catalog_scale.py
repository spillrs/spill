#!/usr/bin/env python3
"""Measure remote checkpoint SQL and live daemon export without object storage."""
import argparse
import json
import pathlib
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time

from transmission_smoke import control, wait_for

MIGRATIONS = pathlib.Path(__file__).resolve().parents[2] / "src/daemon/migrations"
EXTENT = 1 << 20  # admitted per-torrent piece limit
SHARD = 786432
HEADER = """INSERT INTO remote_checkpoint VALUES (?, ?, ?)
ON CONFLICT(torrent_id) DO UPDATE SET binding=excluded.binding, verified=excluded.verified"""
PIECE = """INSERT INTO remote_piece VALUES (?, ?, ?, NULL)
ON CONFLICT(torrent_id,piece_index) DO UPDATE SET guard=excluded.guard, temporary_root=NULL"""


def connect(path):
    db = sqlite3.connect(path, timeout=10)
    db.executescript("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;")
    return db


def bitmap(count):
    tail = bytes([(0xff << (8 - count % 8)) & 0xff]) if count % 8 else b""
    return b"\xff" * (count // 8) + tail + bytes(EXTENT // 8 - (count + 7) // 8)


def record(db, torrent, start, count, guard):
    db.execute(HEADER, (torrent, "{}", bitmap(start + count)))
    db.executemany(PIECE, ((torrent, i, guard) for i in range(start, start + count)))
    db.execute("UPDATE remote_piece SET temporary_root=NULL WHERE torrent_id=? AND temporary_root IS NOT NULL", (torrent,))


def seed_torrent(db, torrent):
    db.execute("""INSERT INTO torrents (id,magnet,output_dir,intent,settings,resume,added_at,completed_announces,v1,remote)
                  VALUES (?, ?, '/', 'paused', '{}', X'', 0, '[]', ?, 1)""",
               (torrent, "magnet:?xt=urn:btih:" + torrent, torrent))


def crash_worker(path, torrent, committed):
    db = connect(path)
    db.execute("BEGIN IMMEDIATE")
    db.execute(HEADER, (torrent, "{}", bitmap(1025)))
    count = 1024 if committed else 512
    db.executemany(PIECE, ((torrent, i, '"new"') for i in range(1, 1 + count)))
    if committed:
        db.commit()
    print("ready", flush=True)
    signal.pause()


def crash_check(path, db, torrent):
    with db:
        seed_torrent(db, torrent)
        record(db, torrent, 0, 1, '"old"')
    for committed, expected in [(False, 1), (True, 1025)]:
        with subprocess.Popen([sys.executable, __file__, "--crash-worker", str(path), torrent, str(int(committed))],
                              stdout=subprocess.PIPE, text=True) as worker:
            try:
                assert worker.stdout.readline().strip() == "ready"
            finally:
                worker.kill()
                assert worker.wait() == -signal.SIGKILL
        with connect(path) as reopened:
            verify(reopened, torrent, expected)
    with db:
        db.execute("DELETE FROM torrents WHERE id=?", (torrent,))


def verify(db, torrent, expected=None):
    bits, = db.execute("SELECT verified FROM remote_checkpoint WHERE torrent_id=?", (torrent,)).fetchone()
    count, last = db.execute("SELECT count(*), max(piece_index) FROM remote_piece WHERE torrent_id=?", (torrent,)).fetchone()
    assert count > 0 and last == count - 1 and bits == bitmap(count)
    if expected is not None:
        assert count == expected
    return count


def summary(times):
    times = sorted(t * 1000 for t in times)
    return {"samples": len(times), "p50_ms": round(times[len(times) // 2], 3),
            "p95_ms": round(times[(95 * len(times) + 99) // 100 - 1], 3), "max_ms": round(times[-1], 3)}


def benchmark(binary, root, pieces):
    state = root / "state"
    state.mkdir()
    path = state / "catalog.sqlite"
    db = connect(path)
    for migration in sorted(MIGRATIONS.glob("*.sql")):
        db.executescript(migration.read_text())
    db.execute(f"PRAGMA user_version={len(list(MIGRATIONS.glob('*.sql')))}")
    crash_check(path, db, "f" * 40)
    # JSON Version guard with an 80-byte opaque value. Repeated within each
    # torrent: SQLite stores the complete string per record either way.
    guard = json.dumps({"Version": "v" * 80}, separators=(",", ":"))
    started = time.monotonic()
    for offset in range(0, pieces, SHARD):
        torrent = f"{offset:040x}"
        with db:
            seed_torrent(db, torrent)
            record(db, torrent, 0, min(SHARD, pieces - offset), guard)
    populate_seconds = time.monotonic() - started
    db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    catalog_bytes = path.stat().st_size
    db.close()

    socket = root / "control.sock"
    config = root / "spill.toml"
    config.write_text(f'state_dir = "{state}"\ndownload_dir = "{root}/downloads"\ncontrol_socket = "{socket}"\n'
                      'listen = "127.0.0.1:0"\nweb_listen = ""\nport_mapping = false\ndht_bootstrap = []\n')
    timings = {64: [], 1024: []}
    finished = threading.Event()
    ingest_done = threading.Event()
    counts = []
    errors = []
    snapshot = root / "snapshot.sqlite"
    torrent = "e" * 40

    def ingest():
        try:
            with connect(path) as writer:
                with writer:
                    seed_torrent(writer, torrent)
                count = 0
                while not finished.is_set():
                    n = 64 if len(timings[64]) == len(timings[1024]) else 1024
                    before = time.monotonic()
                    with writer:
                        record(writer, torrent, count, n, guard)
                    timings[n].append(time.monotonic() - before)
                    count += n
                    counts.append(count)
                    if min(map(len, timings.values())) >= 20:
                        ingest_done.set()
                    finished.wait(0.02)
        except Exception as error:
            errors.append(error)
            ingest_done.set()

    with (root / "daemon.log").open("w") as log, subprocess.Popen(
            [str(binary), "serve", "--config", str(config)], stdout=log, stderr=log) as daemon:
        try:
            wait_for("daemon readiness", lambda: control(socket, "health"), 10)
            writer = threading.Thread(target=ingest)
            writer.start()
            try:
                assert ingest_done.wait(10) and not errors, errors
                n = len(counts)
                before = time.monotonic()
                subprocess.run([str(binary), "--socket", str(socket), "export-catalog", str(snapshot)],
                               check=True, stdout=subprocess.DEVNULL, timeout=65)
                export_seconds = time.monotonic() - before
                during = len(counts) - n
                assert during > 0
            finally:
                finished.set()
                writer.join()
            assert not errors, errors
            saved = sqlite3.connect(f"file:{snapshot}?mode=ro", uri=True)
            try:
                snap_count = verify(saved, torrent)
                assert counts[n - 1] <= snap_count <= counts[-1]
                assert saved.execute("SELECT count(*) FROM remote_piece").fetchone()[0] == pieces + snap_count
            finally:
                saved.close()
        finally:
            if daemon.poll() is None:
                try:
                    control(socket, "shutdown")
                    daemon.wait(10)
                finally:
                    if daemon.poll() is None:
                        daemon.kill()
    return {"fixture_pieces": pieces, "guard_bytes": len(guard), "sqlite": sqlite3.sqlite_version,
            "populate_seconds": round(populate_seconds, 3), "catalog_bytes": catalog_bytes,
            "checkpoint": {n: summary(values) for n, values in timings.items()},
            "export_seconds": round(export_seconds, 3), "snapshot_bytes": snapshot.stat().st_size,
            "commits_during_export": during, "crash_atomicity": True}


def main():
    if len(sys.argv) == 5 and sys.argv[1] == "--crash-worker":
        crash_worker(sys.argv[2], sys.argv[3], bool(int(sys.argv[4])))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--daemon", type=pathlib.Path, default=pathlib.Path("target/debug/spill"))
    parser.add_argument("--pieces", type=int, nargs="+", default=[1_000_000, 12_582_912])
    parser.add_argument("--scratch", type=pathlib.Path, default=pathlib.Path("target"))
    args = parser.parse_args()
    for pieces in args.pieces:
        with tempfile.TemporaryDirectory(prefix="catalog-", dir=args.scratch.resolve()) as root:
            print(json.dumps(benchmark(args.daemon.resolve(), pathlib.Path(root), pieces)), flush=True)


if __name__ == "__main__":
    main()
