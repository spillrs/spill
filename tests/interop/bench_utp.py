#!/usr/bin/env python3
"""Local reproducible spill-to-spill uTP benchmark over a FIFO UDP delay/loss relay.

Supports symmetric and asymmetric (--seed-daemon / --leech-daemon) A/B runs,
simulated RTT, deterministic random loss, multiple concurrent uTP seeds, and
download-throttled memory sampling.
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
import random
import shutil
import socket
import statistics
import struct
import subprocess
import tempfile
import threading
import time

from transmission_smoke import bencode, byte_size, control, wait_for, write_config


def proc_stats(pid: int) -> tuple[float, int, int]:
    """Return (cpu_seconds, vm_rss_kib, vm_hwm_kib) from /proc/<pid>."""
    ticks = os.sysconf(os.sysconf_names["SC_CLK_TCK"])
    stat = pathlib.Path(f"/proc/{pid}/stat").read_text()
    fields = stat[stat.rfind(")") + 2 :].split()
    cpu_s = (int(fields[11]) + int(fields[12])) / ticks
    rss_kib = 0
    hwm_kib = 0
    for line in pathlib.Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            rss_kib = int(line.split()[1])
        elif line.startswith("VmHWM:"):
            hwm_kib = int(line.split()[1])
    return cpu_s, rss_kib, hwm_kib


def make_seed_file_and_info(path: pathlib.Path, size: int, piece_length: int) -> bytes:
    chunk = os.urandom(1024 * 1024)
    hashes = bytearray()
    with path.open("wb") as f:
        remaining = size
        while remaining > 0:
            plen = min(piece_length, remaining)
            h = hashlib.sha1()
            left = plen
            while left > 0:
                step = min(len(chunk), left)
                buf = chunk[:step]
                f.write(buf)
                h.update(buf)
                left -= step
            hashes.extend(h.digest())
            remaining -= plen
    info = {
        b"length": size,
        b"name": path.name.encode(),
        b"piece length": piece_length,
        b"pieces": bytes(hashes),
    }
    return bencode({b"info": info})


class UdpRelay:
    """UDP-only FIFO delay/loss relay (forces TCP-first spill dials onto uTP)."""

    def __init__(self, targets: list[tuple[str, int]], rtt_ms: float, loss_rate: float = 0.0, seed: int = 42):
        self.targets = targets
        self.one_way_s = (rtt_ms / 1000.0) / 2.0
        self.loss_rate = loss_rate
        self.rng = random.Random(seed)
        self.ports: list[int] = []
        self._loop = asyncio.new_event_loop()
        self._ready = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

        self.first_data_t: float | None = None
        self.buckets: dict[int, int] = {}
        self.max_sequence_span_packets = 0
        self.dropped_pkts = 0
        self._seq_by_idx: dict[int, int] = {}
        self._ack_by_idx: dict[int, int] = {}

    def start(self) -> list[int]:
        self._thread.start()
        self._ready.wait(10)
        return list(self.ports)

    def stop(self) -> None:
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=5)

    def _inspect(self, idx: int, data: bytes, from_seed: bool, now: float) -> bool:
        if len(data) < 20 or (data[0] & 0x0F) != 1:
            return True
        kind = data[0] >> 4
        _tv, ext, _cid, _ts, _ts_diff, _wnd, seq, ack = struct.unpack("!BBHIIIHH", data[:20])
        pos = 20
        cur_ext = ext
        while cur_ext != 0 and pos + 2 <= len(data):
            cur_ext = data[pos]
            pos += 2 + data[pos + 1]
        payload_len = max(0, len(data) - pos)

        if from_seed and kind == 0 and payload_len > 0:
            if self.loss_rate > 0.0 and self.rng.random() < self.loss_rate:
                self.dropped_pkts += 1
                return False
            if self.first_data_t is None:
                self.first_data_t = now
            prev = self._seq_by_idx.get(idx)
            if prev is None or ((seq - prev) & 0xFFFF) < 32768:
                self._seq_by_idx[idx] = seq
            b = int(now - self.first_data_t)
            self.buckets[b] = self.buckets.get(b, 0) + payload_len
            if idx in self._ack_by_idx:
                span = (self._seq_by_idx[idx] - self._ack_by_idx[idx]) & 0xFFFF
                if span < 32768 and span > self.max_sequence_span_packets:
                    self.max_sequence_span_packets = span
        elif not from_seed and kind in (0, 2):
            self._ack_by_idx[idx] = ack
        return True

    def _run(self) -> None:
        asyncio.set_event_loop(self._loop)
        loop = self._loop
        relay = self

        async def bind_all() -> None:
            for idx, target in enumerate(relay.targets):
                class Proto(asyncio.DatagramProtocol):
                    def __init__(self, i=idx, tgt=target):
                        self.i = i
                        self.tgt = tgt
                        self.transport = None
                        self.leech_addr = None
                        self.queue = collections.deque()
                        self.scheduled = False

                    def connection_made(self, transport):
                        self.transport = transport
                        sock = transport.get_extra_info("socket")
                        for opt in (socket.SO_RCVBUF, socket.SO_SNDBUF):
                            try:
                                sock.setsockopt(socket.SOL_SOCKET, opt, 4 * 1024 * 1024)
                            except OSError:
                                pass

                    def _flush(self):
                        self.scheduled = False
                        now = loop.time()
                        while self.queue and self.queue[0][0] <= now:
                            _, data, dst = self.queue.popleft()
                            self.transport.sendto(data, dst)
                        if self.queue:
                            self.scheduled = True
                            loop.call_at(self.queue[0][0], self._flush)

                    def datagram_received(self, data, addr):
                        now = time.monotonic()
                        from_seed = addr == self.tgt
                        if from_seed:
                            if self.leech_addr is None:
                                return
                            dst = self.leech_addr
                        else:
                            self.leech_addr = addr
                            dst = self.tgt
                        if not relay._inspect(self.i, data, from_seed, now):
                            return
                        if relay.one_way_s <= 0.0:
                            self.transport.sendto(data, dst)
                        else:
                            due = loop.time() + relay.one_way_s
                            self.queue.append((due, data, dst))
                            if not self.scheduled:
                                self.scheduled = True
                                loop.call_at(due, self._flush)

                t, _ = await loop.create_datagram_endpoint(Proto, local_addr=("127.0.0.1", 0))
                relay.ports.append(t.get_extra_info("sockname")[1])

        loop.run_until_complete(bind_all())
        self._ready.set()
        try:
            loop.run_forever()
        finally:
            loop.close()


def run_once(args, seed_meta: bytes, payload_master: pathlib.Path, rep: int) -> dict:
    root = pathlib.Path(tempfile.mkdtemp(prefix="spill-utp-bench-"))
    seed_procs = []
    seed_socks = []
    seed_ids = []
    seed_addrs = []

    leech_root = root / "leech"
    (leech_root / "state").mkdir(parents=True)
    (leech_root / "downloads").mkdir(parents=True)
    leech_cfg = leech_root / "spill.toml"
    leech_sock = leech_root / "control.sock"
    write_config(
        leech_cfg, state=leech_root / "state", destination=leech_root / "downloads", control_socket=leech_sock,
        host="127.0.0.1", trackers=True, dht=False, pex=False, web_seeds=False,
        utp=True, peer_encryption="allowed",
    )

    for i in range(args.seeds):
        sr = root / f"seed_{i}"
        (sr / "state").mkdir(parents=True)
        (sr / "downloads").mkdir(parents=True)
        os.link(payload_master, sr / "downloads/payload.bin")
        scfg = sr / "spill.toml"
        ssock = sr / "control.sock"
        write_config(
            scfg, state=sr / "state", destination=sr / "downloads", control_socket=ssock,
            host="127.0.0.1", trackers=True, dht=False, pex=False, web_seeds=False,
            utp=True, peer_encryption="allowed",
        )
        seed_procs.append(subprocess.Popen(
            [str(args.seed_daemon), "serve", "--config", str(scfg)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        ))
        seed_socks.append(ssock)

    leech_proc = subprocess.Popen(
        [str(args.leech_daemon), "serve", "--config", str(leech_cfg)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    relay = None
    tracker = None
    try:
        for ssock in seed_socks:
            wait_for("seed", lambda s=ssock: s.exists() and control(s, "health"), 15)
            _, port_s = control(ssock, "health")["listen"].rsplit(":", 1)
            seed_addrs.append(("127.0.0.1", int(port_s)))
            sid = control(ssock, "add", metainfo=base64.b64encode(seed_meta).decode())["id"]
            seed_ids.append(sid)
            wait_for("seeding", lambda s=ssock, tid=sid: control(s, "get", id=tid)["state"] == "seeding", 60)

        wait_for("leech", lambda: leech_sock.exists() and control(leech_sock, "health"), 15)
        relay = UdpRelay(seed_addrs, args.rtt_ms, loss_rate=args.loss, seed=42 + rep)
        relay_ports = relay.start()

        class TrackerHandler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                compact = b"".join(socket.inet_aton("127.0.0.1") + struct.pack("!H", pt) for pt in relay_ports)
                body = bencode({b"interval": 5, b"complete": len(relay_ports), b"incomplete": 1, b"peers": compact})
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
        leech_meta = b"d8:announce" + f"{len(tracker_url)}:{tracker_url}".encode() + seed_meta[1:]

        if args.download_limit > 0:
            control(leech_sock, "set_bandwidth", download_limit=args.download_limit)

        t0 = time.monotonic()
        lid = control(leech_sock, "add", metainfo=base64.b64encode(leech_meta).decode())["id"]
        max_utp_peers = 0
        throttled_rss_mib = None
        throttle_lifted = False

        while True:
            now = time.monotonic()
            row = control(leech_sock, "get", id=lid)
            peers = (row.get("transfer") or {}).get("peers") or []
            utp_peers = sum(1 for p in peers if p.get("transport") == "utp")
            if utp_peers > max_utp_peers:
                max_utp_peers = utp_peers
            if args.download_limit > 0 and not throttle_lifted and now - t0 >= args.download_limit_secs:
                _, rss_kib, _ = proc_stats(leech_proc.pid)
                throttled_rss_mib = round(rss_kib / 1024.0, 1)
                control(leech_sock, "set_bandwidth", download_limit=0)
                throttle_lifted = True
            if row["completed"] or row["state"] == "seeding":
                done_at = now
                elapsed = done_at - t0
                break
            if now - t0 > args.timeout:
                raise TimeoutError(f"timed out at {row['verified_bytes']}/{args.size}")
            time.sleep(0.1)

        cpu_s, end_rss_kib, hwm_kib = proc_stats(leech_proc.pid)
        leech_final = control(leech_sock, "get", id=lid)
        seed_retrans = 0
        for ssock, sid in zip(seed_socks, seed_ids):
            srow = control(ssock, "get", id=sid)
            seed_retrans += ((srow.get("transfer") or {}).get("utp_retransmits") or 0)

        mib = args.size / (1024 * 1024)
        # Preserve zero-throughput seconds across the full transfer window.
        if relay.first_data_t is not None:
            last_sec = max(max(relay.buckets, default=0), int(max(0.0, done_at - relay.first_data_t)))
            timeline = [
                round(relay.buckets.get(sec, 0) / (1024 * 1024), 2)
                for sec in range(last_sec + 1)
            ]
        else:
            timeline = []

        # Final-period median over complete 1 s buckets (tail throughput, not proven steady state).
        full = timeline[:-1] if len(timeline) > 2 else timeline
        tail = full[max(0, int(len(full) * 0.6)) :] if full else [round(mib / elapsed, 2)]
        tail_mib_s = round(statistics.median(tail), 2)
        ramp_s = next((i for i, v in enumerate(timeline) if v >= tail_mib_s * 0.85), len(timeline))
        out = {
            "avg_mib_s": round(mib / elapsed, 2),
            "tail_mib_s": tail_mib_s,
            "ramp_to_85pct_tail_s": ramp_s,
            "elapsed_s": round(elapsed, 2),
            "max_sequence_span_packets": relay.max_sequence_span_packets,
            "cpu_ms_per_mib": round(1000.0 * cpu_s / mib, 2),
            "leech_end_rss_mib": round(end_rss_kib / 1024.0, 1),
            "leech_peak_rss_mib": round(hwm_kib / 1024.0, 1),
            "max_utp_peers": max_utp_peers,
            "seed_retrans": seed_retrans,
            "leech_retrans": (leech_final.get("transfer") or {}).get("utp_retransmits") or 0,
            "dropped_pkts": relay.dropped_pkts,
            "timeline_mib_s": timeline,
        }
        if throttled_rss_mib is not None:
            out["throttled_rss_mib"] = throttled_rss_mib
        return out
    finally:
        for ssock, p in list(zip(seed_socks, seed_procs)) + [(leech_sock, leech_proc)]:
            try:
                control(ssock, "shutdown")
                p.wait(timeout=5)
            except Exception:
                p.kill()
        if relay:
            relay.stop()
        if tracker:
            tracker.shutdown()
        shutil.rmtree(root, ignore_errors=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--size", type=byte_size, default=64 * 1024**2, help="payload size (default 64MiB)")
    parser.add_argument("--piece-length", type=byte_size, default=256 * 1024, help="piece length (default 256KiB)")
    parser.add_argument("--rtt-ms", type=float, default=50.0, help="simulated RTT in ms (default 50)")
    parser.add_argument("--loss", type=float, default=0.0, help="random data-packet drop probability (0..1)")
    parser.add_argument("--seeds", type=int, default=1, help="number of concurrent uTP seeds (default 1)")
    parser.add_argument("--reps", type=int, default=1, help="repetitions to run")
    parser.add_argument(
        "--download-limit", type=byte_size, default=0,
        help="throttle leecher download rate initially (download throttling, not full transport backpressure)",
    )
    parser.add_argument("--download-limit-secs", type=float, default=5.0, help="seconds to hold download throttling")
    parser.add_argument("--timeout", type=float, default=180.0, help="per-run timeout in seconds")
    parser.add_argument("--daemon", type=pathlib.Path, default=pathlib.Path("target/release/spill"))
    parser.add_argument("--seed-daemon", type=pathlib.Path, default=None, help="override seed binary for asymmetric A/B")
    parser.add_argument("--leech-daemon", type=pathlib.Path, default=None, help="override leech binary for asymmetric A/B")
    args = parser.parse_args()

    args.seed_daemon = args.seed_daemon or args.daemon
    args.leech_daemon = args.leech_daemon or args.daemon
    for path in (args.seed_daemon, args.leech_daemon):
        if not path.exists():
            raise SystemExit(f"daemon binary not found: {path}")

    master_dir = pathlib.Path(tempfile.mkdtemp(prefix="spill-utp-master-"))
    try:
        payload_master = master_dir / "payload.bin"
        seed_meta = make_seed_file_and_info(payload_master, args.size, args.piece_length)
        runs = [run_once(args, seed_meta, payload_master, rep) for rep in range(args.reps)]
    finally:
        shutil.rmtree(master_dir, ignore_errors=True)

    if args.reps == 1:
        print(json.dumps(runs[0], indent=2))
        return

    def stat(key: str) -> dict:
        vals = [r[key] for r in runs]
        return {"median": round(statistics.median(vals), 2), "min": min(vals), "max": max(vals)}

    summary = {
        "reps": args.reps,
        "size_mib": round(args.size / (1024 * 1024), 1),
        "rtt_ms": args.rtt_ms,
        "loss": args.loss,
        "seeds": args.seeds,
        "avg_mib_s": stat("avg_mib_s"),
        "tail_mib_s": stat("tail_mib_s"),
        "ramp_to_85pct_tail_s": stat("ramp_to_85pct_tail_s"),
        "max_sequence_span_packets": stat("max_sequence_span_packets"),
        "cpu_ms_per_mib": stat("cpu_ms_per_mib"),
        "leech_end_rss_mib": stat("leech_end_rss_mib"),
        "leech_peak_rss_mib": stat("leech_peak_rss_mib"),
        "seed_retrans": stat("seed_retrans"),
        "leech_retrans": stat("leech_retrans"),
        "max_utp_peers": max(r["max_utp_peers"] for r in runs),
        "runs": runs,
    }
    if "throttled_rss_mib" in runs[0]:
        summary["throttled_rss_mib"] = stat("throttled_rss_mib")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
