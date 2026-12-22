#!/usr/bin/env python3
"""Local reproducible large-piece swarm benchmark (fast seeders + slow/stalled stragglers).

Runs entirely on loopback against the real `spill` binary with zero public network
access, measuring verified throughput, network vs verification stalls, per-peer
delivery/starvation/cancellation stats, duplicate bytes, writer queue occupancy,
CPU per MiB, and peak RSS across multiple repetitions.
"""
import argparse
import asyncio
import base64
import collections
import hashlib
import http.server
import json
import os
import pathlib
import shutil
import socket
import statistics
import struct
import subprocess
import tempfile
import threading
import time
import urllib.parse

from transmission_smoke import bencode, byte_size, control, wait_for, write_config

BLOCK_LEN = 16384


def opt_byte_size(value: str) -> int:
    return 0 if value == "0" else byte_size(value)


def piece_byte(index: int) -> int:
    return ((index * 37 + 17) & 0xFF) or 1


def make_info_bytes(size: int, piece_length: int) -> tuple[bytes, bytes, int]:
    """Build v1 info dictionary without keeping the full payload resident in Python memory."""
    hashes = bytearray()
    remaining = size
    index = 0
    chunk_buf = 1024 * 1024
    while remaining > 0:
        plen = min(piece_length, remaining)
        fill = bytes([piece_byte(index)])
        h = hashlib.sha1()
        left = plen
        while left > 0:
            step = min(chunk_buf, left)
            h.update(fill * step)
            left -= step
        hashes.extend(h.digest())
        remaining -= plen
        index += 1
    info = {
        b"length": size,
        b"name": b"bench.bin",
        b"piece length": piece_length,
        b"pieces": bytes(hashes),
    }
    info_bencoded = bencode(info)
    info_hash = hashlib.sha1(info_bencoded).digest()
    return info_bencoded, info_hash, index


class PeerMetrics:
    def __init__(self, kind: str, rate_bps: int):
        self.kind = kind
        self.rate_bps = rate_bps
        self.requests_received = 0
        self.cancels_received = 0
        self.cancelled_before_send = 0
        self.blocks_sent = 0
        self.bytes_sent = 0
        self.active_time_s = 0.0
        self.starved_time_s = 0.0
        self.state_active = False
        self.state_since: float | None = None
        self.queue_sum = 0
        self.queue_count = 0
        self.max_queue = 0

    def transition(self, active: bool, now: float) -> None:
        if self.state_since is not None and now > self.state_since:
            dt = now - self.state_since
            if self.state_active:
                self.active_time_s += dt
            else:
                self.starved_time_s += dt
        self.state_active = active
        self.state_since = now

    def finalize(self, cutoff: float) -> None:
        if self.state_since is not None and cutoff > self.state_since:
            dt = cutoff - self.state_since
            if self.state_active:
                self.active_time_s += dt
            else:
                self.starved_time_s += dt
            self.state_since = cutoff


class SeederSwarm:
    def __init__(
        self,
        info_hash: bytes,
        piece_count: int,
        piece_length: int,
        fast_peers: int,
        slow_peers: int,
        fast_rate: int,
        slow_rate: int,
        rtt_ms: float,
        stalled_peers: int = 0,
        stall_mode: str = "full",
        stall_after: int = 4,
    ):
        self.info_hash = info_hash
        self.piece_count = piece_count
        self.piece_length = piece_length
        self.fast_peers = fast_peers
        self.slow_peers = slow_peers
        self.fast_rate = fast_rate
        self.slow_rate = slow_rate
        self.rtt_s = rtt_ms / 1000.0
        self.stalled_peers = stalled_peers
        self.stall_mode = stall_mode
        self.stall_after = stall_after
        self.ports: list[int] = []
        self.metrics: list[PeerMetrics] = []
        self._loop = asyncio.new_event_loop()
        self._ready = threading.Event()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> list[int]:
        self._thread.start()
        self._ready.wait(10)
        return list(self.ports)

    def finalize_metrics(self, cutoff: float) -> None:
        done = threading.Event()

        def _finish() -> None:
            for m in self.metrics:
                m.finalize(cutoff)
            done.set()

        self._loop.call_soon_threadsafe(_finish)
        done.wait(timeout=5)

    def stop(self) -> None:
        self._stop.set()
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=5)

    def _run(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_until_complete(self._bind_all())
        self._ready.set()
        try:
            self._loop.run_forever()
        finally:
            pending = asyncio.all_tasks(self._loop)
            for task in pending:
                task.cancel()
            if pending:
                self._loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            self._loop.close()

    async def _bind_all(self) -> None:
        configs: list[tuple[str, int]] = []
        for _ in range(self.fast_peers):
            configs.append(("fast", self.fast_rate))
        for _ in range(self.slow_peers):
            configs.append(("slow", self.slow_rate))
        for _ in range(self.stalled_peers):
            configs.append((f"stall_{self.stall_mode}", self.fast_rate))

        for global_idx, (kind, rate_bps) in enumerate(configs):
            peer_id = f"-BN0001-{global_idx:012d}".encode()[:20]
            metric = PeerMetrics(kind, rate_bps)
            self.metrics.append(metric)

            async def handle(
                reader: asyncio.StreamReader,
                writer: asyncio.StreamWriter,
                pid=peer_id,
                k=kind,
                rate=rate_bps,
                m=metric,
            ):
                await self._serve_peer(reader, writer, pid, k, rate, m)

            server = await asyncio.start_server(handle, "127.0.0.1", 0, backlog=16)
            self.ports.append(server.sockets[0].getsockname()[1])

    async def _serve_peer(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        peer_id: bytes,
        kind: str,
        rate_bps: int,
        m: PeerMetrics,
    ) -> None:
        try:
            hello = await reader.readexactly(68)
            if hello[28:48] != self.info_hash:
                return
            reserved = bytearray(8)
            reserved[7] = 0x04  # BEP 6 Fast extension
            writer.write(b"\x13BitTorrent protocol" + bytes(reserved) + self.info_hash + peer_id)
            # HaveAll (14) + Unchoke (1)
            writer.write(struct.pack("!IBIB", 1, 14, 1, 1))
            await writer.drain()

            # Each entry is [deliver_at, index, begin, req_len, cancelled].
            # Kept in-place while waiting so Cancel can mark an outstanding request
            # without affecting future requests or dropping BEP 6 Reject replies.
            pending_deque: collections.deque[list] = collections.deque()
            has_work = asyncio.Event()
            stalled_full = False
            dropped_one_block = False
            m.transition(False, time.monotonic())

            async def send_reject(index: int, begin: int, req_len: int) -> None:
                writer.write(struct.pack("!IBIII", 13, 16, index, begin, req_len))
                await writer.drain()

            async def sender() -> None:
                # Token bucket preserving balance across idle periods so intermittent
                # requests never exceed rate_bps, capped at 1-2 blocks to prevent bursts.
                max_credit = float(2 * BLOCK_LEN if rate_bps >= 2 * BLOCK_LEN else BLOCK_LEN)
                tokens = float(BLOCK_LEN)
                last_token_t = time.monotonic()

                while not self._stop.is_set():
                    if not pending_deque:
                        m.transition(False, time.monotonic())
                        has_work.clear()
                        await has_work.wait()
                        m.transition(True, time.monotonic())
                        continue

                    m.transition(True, time.monotonic())
                    item = pending_deque[0]
                    deliver_at, index, begin, req_len = item[0], item[1], item[2], item[3]

                    if item[4]:
                        pending_deque.popleft()
                        m.cancelled_before_send += 1
                        await send_reject(index, begin, req_len)
                        continue

                    now = time.monotonic()
                    if deliver_at > now:
                        await asyncio.sleep(deliver_at - now)
                        if item[4]:
                            pending_deque.popleft()
                            m.cancelled_before_send += 1
                            await send_reject(index, begin, req_len)
                            continue

                    if rate_bps > 0:
                        while True:
                            now = time.monotonic()
                            tokens = min(max_credit, tokens + (now - last_token_t) * rate_bps)
                            last_token_t = now
                            if item[4]:
                                break
                            if tokens >= req_len:
                                tokens -= req_len
                                break
                            await asyncio.sleep((req_len - tokens) / rate_bps)
                        if item[4]:
                            pending_deque.popleft()
                            m.cancelled_before_send += 1
                            await send_reject(index, begin, req_len)
                            continue

                    pending_deque.popleft()
                    block = bytes([piece_byte(index)]) * req_len
                    header = struct.pack("!IBII", 9 + req_len, 7, index, begin)
                    writer.write(header)
                    writer.write(block)
                    await writer.drain()
                    m.blocks_sent += 1
                    m.bytes_sent += req_len

            send_task = asyncio.create_task(sender())
            try:
                while not self._stop.is_set():
                    prefix = await reader.readexactly(4)
                    (length,) = struct.unpack("!I", prefix)
                    if length == 0:
                        continue
                    body = await reader.readexactly(length)
                    msg_id = body[0]
                    if msg_id == 6 and length == 13:  # Request
                        index, begin, req_len = struct.unpack("!III", body[1:13])
                        if index >= self.piece_count:
                            continue
                        m.requests_received += 1
                        if kind == "stall_full":
                            if m.requests_received > self.stall_after:
                                stalled_full = True
                            if stalled_full:
                                continue
                        elif kind == "stall_one_block":
                            if not dropped_one_block and m.requests_received == self.stall_after + 1:
                                dropped_one_block = True
                                continue
                        deliver_at = time.monotonic() + self.rtt_s
                        pending_deque.append([deliver_at, index, begin, req_len, False])
                        qlen = len(pending_deque)
                        m.queue_sum += qlen
                        m.queue_count += 1
                        if qlen > m.max_queue:
                            m.max_queue = qlen
                        has_work.set()
                    elif msg_id == 8 and length == 13:  # Cancel (BEP 6: reject if still pending)
                        index, begin, req_len = struct.unpack("!III", body[1:13])
                        m.cancels_received += 1
                        for item in pending_deque:
                            if not item[4] and item[1] == index and item[2] == begin and item[3] == req_len:
                                item[4] = True
                                break
            finally:
                m.finalize(time.monotonic())
                send_task.cancel()
                try:
                    await send_task
                except (asyncio.CancelledError, ConnectionError, OSError):
                    pass
        except (asyncio.IncompleteReadError, ConnectionError, asyncio.CancelledError, OSError):
            pass
        finally:
            m.finalize(time.monotonic())
            try:
                writer.close()
            except OSError:
                pass


def proc_stats(pid: int) -> tuple[float, int]:
    """Return (cpu_seconds, vm_hwm_kib) from /proc/<pid>."""
    ticks = os.sysconf(os.sysconf_names["SC_CLK_TCK"])
    stat = pathlib.Path(f"/proc/{pid}/stat").read_text()
    fields = stat[stat.rfind(")") + 2 :].split()
    cpu_s = (int(fields[11]) + int(fields[12])) / ticks
    hwm_kib = 0
    for line in pathlib.Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmHWM:"):
            hwm_kib = int(line.split()[1])
            break
    return cpu_s, hwm_kib


def run_once(args, info_bytes: bytes, info_hash: bytes, piece_count: int) -> dict:
    root = pathlib.Path(tempfile.mkdtemp(prefix="spill-bench-"))
    ports: list[int] = []

    class TrackerHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            parsed = urllib.parse.urlsplit(self.path)
            if parsed.path != "/announce":
                self.send_error(404)
                return
            compact = b"".join(socket.inet_aton("127.0.0.1") + struct.pack("!H", p) for p in ports)
            body = bencode({b"interval": 5, b"complete": len(ports), b"incomplete": 1, b"peers": compact})
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *unused):
            pass

    tracker = http.server.ThreadingHTTPServer(("127.0.0.1", 0), TrackerHandler)
    tracker_port = tracker.server_address[1]
    threading.Thread(target=tracker.serve_forever, daemon=True).start()
    tracker_url = f"http://127.0.0.1:{tracker_port}/announce"
    torrent_bytes = (
        b"d8:announce" + f"{len(tracker_url)}:{tracker_url}".encode() + b"4:info" + info_bytes + b"e"
    )
    (root / "bench.torrent").write_bytes(torrent_bytes)

    swarm = SeederSwarm(
        info_hash,
        piece_count,
        args.piece_length,
        args.fast_peers,
        args.slow_peers,
        args.fast_rate,
        args.slow_rate,
        args.rtt_ms,
        stalled_peers=args.stalled_peers,
        stall_mode=args.stall_mode,
        stall_after=args.stall_after,
    )
    ports.extend(swarm.start())

    state_dir = root / "state"
    download_dir = root / "downloads"
    socket_path = root / "control.sock"
    config_path = root / "spill.toml"
    state_dir.mkdir()
    download_dir.mkdir()
    write_config(
        config_path,
        state=state_dir,
        destination=download_dir,
        control_socket=socket_path,
        host="127.0.0.1",
        trackers=True,
        dht=False,
        pex=False,
        web_seeds=False,
        utp=not args.no_utp,
        peer_encryption="allowed",
    )

    stderr_log = (root / "daemon.log").open("wb")
    proc = subprocess.Popen(
        [str(args.daemon), "serve", "--config", str(config_path)],
        stdout=subprocess.DEVNULL,
        stderr=stderr_log,
    )
    try:
        wait_for("daemon socket", lambda: socket_path.exists(), 10)
        wait_for("daemon health", lambda: control(socket_path, "health"), 10)
        t0 = time.monotonic()
        added = control(
            socket_path,
            "add",
            metainfo=base64.b64encode(torrent_bytes).decode(),
        )
        tid = added["id"]

        samples = []
        last_verify_at = t0
        last_verified = 0
        max_verify_stall_s = 0.0
        last_net_at = t0
        last_downloaded = 0
        max_net_stall_s = 0.0
        min_free_slots = None
        max_busy_peers = 0
        busy_counts = []
        endgame_start_t = None
        endgame_start_cpu = None
        endgame_start_verified = None

        while True:
            now = time.monotonic()
            if now - t0 > args.timeout:
                raise TimeoutError(
                    f"benchmark timed out after {args.timeout}s (verified={last_verified}/{args.size})"
                )
            row = control(socket_path, "get", id=tid)
            verified = row["verified_bytes"]
            downloaded = row["downloaded_bytes"]
            transfer = row.get("transfer") or {}
            peers = transfer.get("peers") or []
            unchoked = [p for p in peers if not p["detail"]["remote_choking"]]
            busy = [p for p in unchoked if p["detail"]["assigned_requests"] > 0]
            assigned = sum(p["detail"]["assigned_requests"] for p in peers)
            authorized = sum(p["detail"]["authorized_requests"] for p in peers)
            if endgame_start_t is None and (
                authorized > assigned or downloaded + assigned * BLOCK_LEN >= args.size
            ):
                endgame_start_t = now
                endgame_start_cpu, _ = proc_stats(proc.pid)
                endgame_start_verified = verified
            free_slots = transfer.get("writer_free_slots")
            if free_slots is not None:
                min_free_slots = free_slots if min_free_slots is None else min(min_free_slots, free_slots)
            max_busy_peers = max(max_busy_peers, len(busy))
            if unchoked:
                busy_counts.append((len(busy), len(unchoked)))

            if downloaded > last_downloaded:
                last_downloaded = downloaded
                last_net_at = now
            else:
                max_net_stall_s = max(max_net_stall_s, now - last_net_at)

            if verified > last_verified:
                last_verified = verified
                last_verify_at = now
            else:
                max_verify_stall_s = max(max_verify_stall_s, now - last_verify_at)

            samples.append({
                "t": round(now - t0, 3),
                "verified_bytes": verified,
                "downloaded_bytes": downloaded,
                "rate_bps": transfer.get("download_bytes_per_second", 0.0),
                "unchoked": len(unchoked),
                "busy": len(busy),
                "free_slots": free_slots,
            })
            if row["completed"] or row["state"] == "seeding":
                done_at = now
                elapsed = done_at - t0
                break
            time.sleep(args.poll_ms / 1000.0)

        swarm.finalize_metrics(done_at)
        cpu_s, hwm_kib = proc_stats(proc.pid)
        final = control(socket_path, "get", id=tid)
        mib = args.size / (1024 * 1024)
        verified_mib_s = mib / elapsed
        dup_bytes = max(0, final["downloaded_bytes"] - args.size)
        median_busy = sorted(b for b, _ in busy_counts)[len(busy_counts) // 2] if busy_counts else 0
        steady_elapsed = (endgame_start_t - t0) if endgame_start_t is not None else elapsed
        steady_cpu = endgame_start_cpu if endgame_start_cpu is not None else cpu_s
        steady_mib = (endgame_start_verified / (1024 * 1024)) if endgame_start_verified is not None else mib
        endgame_elapsed = max(0.0, elapsed - steady_elapsed)
        endgame_cpu = max(0.0, cpu_s - steady_cpu)

        per_kind: dict[str, dict] = {}
        for m in swarm.metrics:
            d = per_kind.setdefault(
                m.kind,
                {
                    "count": 0,
                    "bytes_sent": 0,
                    "cancels": 0,
                    "cancelled_before_send": 0,
                    "active_s": 0.0,
                    "starved_s": 0.0,
                    "q_sum": 0,
                    "q_count": 0,
                    "max_q": 0,
                },
            )
            d["count"] += 1
            d["bytes_sent"] += m.bytes_sent
            d["cancels"] += m.cancels_received
            d["cancelled_before_send"] += m.cancelled_before_send
            d["active_s"] += m.active_time_s
            d["starved_s"] += m.starved_time_s
            d["q_sum"] += m.queue_sum
            d["q_count"] += m.queue_count
            d["max_q"] = max(d["max_q"], m.max_queue)

        peer_summary = {}
        for k, d in per_kind.items():
            total_t = d["active_s"] + d["starved_s"]
            peer_summary[k] = {
                "count": d["count"],
                "mib_sent": round(d["bytes_sent"] / (1024 * 1024), 2),
                "agg_mib_s": round(d["bytes_sent"] / (1024 * 1024) / elapsed, 2),
                "per_peer_active_mib_s": round(
                    (d["bytes_sent"] / (1024 * 1024)) / d["active_s"], 2
                )
                if d["active_s"] > 0
                else 0.0,
                "starved_pct": round(100.0 * d["starved_s"] / total_t, 1) if total_t > 0 else 0.0,
                "req_weighted_avg_queue": round(d["q_sum"] / d["q_count"], 1) if d["q_count"] > 0 else 0.0,
                "max_queue": d["max_q"],
                "cancels": d["cancels"],
                "cancelled_before_send": d["cancelled_before_send"],
            }

        summary = {
            "size_mib": round(mib, 1),
            "piece_length_mib": round(args.piece_length / (1024 * 1024), 2),
            "fast_peers": args.fast_peers,
            "slow_peers": args.slow_peers,
            "stalled_peers": args.stalled_peers,
            "elapsed_s": round(elapsed, 3),
            "steady_elapsed_s": round(steady_elapsed, 3),
            "endgame_elapsed_s": round(endgame_elapsed, 3),
            "verified_mib_s": round(verified_mib_s, 2),
            "max_net_stall_s": round(max_net_stall_s, 2),
            "max_verify_stall_s": round(max_verify_stall_s, 2),
            "median_busy_peers": median_busy,
            "max_busy_peers": max_busy_peers,
            "duplicate_bytes": dup_bytes,
            "duplicate_pct": round(100.0 * dup_bytes / args.size, 3),
            "hash_failed_pieces": final["hash_failed_pieces"],
            "min_writer_free_slots": min_free_slots,
            "cpu_seconds": round(cpu_s, 3),
            "steady_cpu_seconds": round(steady_cpu, 3),
            "steady_cpu_ms_per_mib": round(1000.0 * steady_cpu / steady_mib, 2) if steady_mib > 0 else 0.0,
            "endgame_cpu_seconds": round(endgame_cpu, 3),
            "cpu_ms_per_mib": round(1000.0 * cpu_s / mib, 2),
            "peak_rss_mib": round(hwm_kib / 1024.0, 1),
            "peers": peer_summary,
        }
        if args.keep:
            (root / "result.json").write_text(json.dumps({"summary": summary, "samples": samples}, indent=2))
            summary["artifacts"] = str(root)
        return summary
    finally:
        try:
            control(socket_path, "shutdown")
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
        stderr_log.close()
        swarm.stop()
        tracker.shutdown()
        if not args.keep:
            shutil.rmtree(root, ignore_errors=True)


def summarize_runs(runs: list[dict], include_runs: bool) -> dict:
    def stat(vals: list[float]) -> dict:
        return {
            "median": round(statistics.median(vals), 3),
            "min": round(min(vals), 3),
            "max": round(max(vals), 3),
        }

    def field_stat(key: str) -> dict:
        return stat([r[key] for r in runs])

    free_slots = [r["min_writer_free_slots"] for r in runs if r["min_writer_free_slots"] is not None]
    peer_kinds = sorted({k for r in runs for k in r["peers"]})
    peers_agg = {}
    for kind in peer_kinds:
        kind_runs = [r["peers"][kind] for r in runs if kind in r["peers"]]
        peers_agg[kind] = {
            "count": kind_runs[0]["count"],
            "agg_mib_s": stat([p["agg_mib_s"] for p in kind_runs]),
            "per_peer_active_mib_s": stat([p["per_peer_active_mib_s"] for p in kind_runs]),
            "starved_pct": stat([p["starved_pct"] for p in kind_runs]),
            "req_weighted_avg_queue": stat([p["req_weighted_avg_queue"] for p in kind_runs]),
            "cancels": stat([p["cancels"] for p in kind_runs]),
            "cancelled_before_send": stat([p["cancelled_before_send"] for p in kind_runs]),
        }

    out = {
        "reps": len(runs),
        "size_mib": runs[0]["size_mib"],
        "piece_length_mib": runs[0]["piece_length_mib"],
        "fast_peers": runs[0]["fast_peers"],
        "slow_peers": runs[0]["slow_peers"],
        "stalled_peers": runs[0]["stalled_peers"],
        "verified_mib_s": field_stat("verified_mib_s"),
        "elapsed_s": field_stat("elapsed_s"),
        "endgame_elapsed_s": field_stat("endgame_elapsed_s"),
        "max_net_stall_s": field_stat("max_net_stall_s"),
        "max_verify_stall_s": field_stat("max_verify_stall_s"),
        "duplicate_pct": field_stat("duplicate_pct"),
        "hash_failed_pieces_total": sum(r["hash_failed_pieces"] for r in runs),
        "min_writer_free_slots": stat(free_slots) if free_slots else None,
        "median_busy_peers": field_stat("median_busy_peers"),
        "max_busy_peers": field_stat("max_busy_peers"),
        "steady_cpu_ms_per_mib": field_stat("steady_cpu_ms_per_mib"),
        "cpu_ms_per_mib": field_stat("cpu_ms_per_mib"),
        "peak_rss_mib": field_stat("peak_rss_mib"),
        "peers": peers_agg,
    }
    if include_runs:
        out["runs"] = runs
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--size", type=byte_size, default=2 * 1024**3, help="total payload size (default 2GiB)")
    parser.add_argument("--piece-length", type=byte_size, default=16 * 1024**2, help="piece length (default 16MiB)")
    parser.add_argument("--fast-peers", type=int, default=8, help="number of fast seeder peers")
    parser.add_argument("--slow-peers", type=int, default=2, help="number of slow straggler peers")
    parser.add_argument("--stalled-peers", type=int, default=0, help="number of stalling peers")
    parser.add_argument("--stall-mode", choices=["full", "one_block"], default="full", help="stall pattern")
    parser.add_argument("--stall-after", type=int, default=4, help="blocks served before stalling")
    parser.add_argument("--fast-rate", type=opt_byte_size, default=0, help="per-fast-peer byte/s cap (0 = unlimited)")
    parser.add_argument("--slow-rate", type=opt_byte_size, default=24 * 1024, help="per-slow-peer byte/s cap (default 24KiB)")
    parser.add_argument("--rtt-ms", type=float, default=0.0, help="simulated pipelined RTT latency in ms")
    parser.add_argument("--poll-ms", type=float, default=100.0, help="control socket polling interval in ms")
    parser.add_argument("--reps", type=int, default=1, help="repetitions to run (reports median/range if > 1)")
    parser.add_argument("--timeout", type=float, default=120.0, help="timeout in seconds")
    parser.add_argument("--no-utp", action="store_true", help="disable uTP in daemon config")
    parser.add_argument("--release", action="store_true", help="build target/release/spill first")
    parser.add_argument("--daemon", type=pathlib.Path, default=pathlib.Path("target/release/spill"))
    parser.add_argument("--keep", action="store_true", help="keep temporary directory and include per-run results")
    args = parser.parse_args()

    if args.release:
        subprocess.run(["cargo", "build", "--release", "--locked"], check=True)
        args.daemon = pathlib.Path("target/release/spill")
    if not args.daemon.exists():
        raise SystemExit(f"daemon binary not found: {args.daemon} (pass --release or --daemon PATH)")

    info_bytes, info_hash, piece_count = make_info_bytes(args.size, args.piece_length)
    runs = [run_once(args, info_bytes, info_hash, piece_count) for _ in range(args.reps)]
    output = runs[0] if args.reps == 1 else summarize_runs(runs, include_runs=args.keep)
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
