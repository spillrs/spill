#!/usr/bin/env python3
"""Dev-machine tier 2 BEP 44/46 interoperability checks against libtorrent 2.1+.

Only this machine's LAN address is used. No public DHT bootstrap, tracker, LPD,
uTP, encryption or port mapping. Requires libtorrent 2.1+ Python bindings and
libtorrent-rasterbar C++ headers (pkg-config + c++); installs nothing.
"""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import shlex
import socket
import subprocess
import time

import libtorrent_v2 as wire
from libtorrent_discovery import Daemon, DhtRelay, register_dht
from transmission_smoke import control


def compile_put_helper(source, output):
    if output.exists() and output.stat().st_mtime >= source.stat().st_mtime:
        return output
    flags = subprocess.check_output(
        ["pkg-config", "--cflags", "--libs", "libtorrent-rasterbar"], text=True
    )
    cmd = ["c++", "-std=c++17", "-O2", str(source), "-o", str(output), *shlex.split(flags)]
    subprocess.run(cmd, check=True)
    return output


def make_v1_torrent(lt, source_file, out_torrent):
    fs = lt.file_storage()
    lt.add_files(fs, str(source_file))
    creator = lt.create_torrent(fs, piece_size=32768)
    lt.set_piece_hashes(creator, str(source_file.parent))
    raw = lt.bencode(creator.generate())
    out_torrent.write_bytes(raw)
    ti = lt.torrent_info(str(out_torrent))
    return ti.info_hashes().v1.to_bytes()


def start_lt_node(lt, host):
    settings = {
        "listen_interfaces": f"{host}:0",
        "enable_dht": True,
        "enable_lsd": False,
        "enable_upnp": False,
        "enable_natpmp": False,
        "enable_outgoing_utp": False,
        "enable_incoming_utp": False,
        "dht_bootstrap_nodes": "",
        "dht_ignore_dark_internet": False,
        "dht_restrict_routing_ips": False,
        "dht_restrict_search_ips": False,
        "dht_block_ratelimit": 1000,
        "allow_multiple_connections_per_ip": True,
        "out_enc_policy": int(lt.enc_policy.pe_enabled),
        "in_enc_policy": int(lt.enc_policy.pe_enabled),
        "alert_mask": (
            lt.alert.category_t.dht_notification
            | lt.alert.category_t.status_notification
            | lt.alert.category_t.error_notification
        ),
    }
    session = lt.session(settings)
    port = session.listen_port()
    return session, (host, port)


def probe_node_id(lt, host, target):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind((host, 0))
        sock.settimeout(5)
        query = {b"t": b"id", b"y": b"q", b"q": b"ping", b"a": {b"id": b"\x05" * 20}}
        sock.sendto(lt.bencode(query), target)
        reply = lt.bdecode(sock.recv(65535))
        assert reply[b"y"] == b"r" and b"id" in reply[b"r"], reply
        return reply[b"r"][b"id"]


def wait_lt_mutable_item(lt, reader_session, pubkey, salt, expected_seq, timeout):
    """Query an independent libtorrent session over the DHT wire and verify its alert."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        reader_session.dht_get_mutable_item(pubkey, salt)
        step_end = time.monotonic() + 2.0
        while time.monotonic() < step_end:
            reader_session.wait_for_alert(200)
            for alert in reader_session.pop_alerts():
                if isinstance(alert, lt.dht_mutable_item_alert):
                    if (
                        alert.authoritative
                        and alert.key == pubkey
                        and alert.salt == salt
                        and alert.seq >= expected_seq
                        and isinstance(alert.item, dict)
                        and b"ih" in alert.item
                    ):
                        return alert
    raise TimeoutError(
        f"timed out waiting for authoritative libtorrent dht_mutable_item_alert seq>={expected_seq}"
    )


def lt_cpp_put_mutable(helper, host, store_addr, seed_hex, salt, seq, ih_bytes, name, timeout):
    proc = subprocess.run(
        [
            str(helper),
            host,
            store_addr[0],
            str(store_addr[1]),
            seed_hex,
            salt.hex(),
            str(seq),
            ih_bytes.hex(),
            name,
        ],
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"lt_bep46_put exited {proc.returncode}: stdout={proc.stdout!r} stderr={proc.stderr!r}"
        )
    info = json.loads(proc.stdout)
    assert info["num_success"] >= 1 and info["seq"] == seq, info
    return bytes.fromhex(info["pubkey"])


def run_lt_to_spill(lt, args, binary, helper, root, salt):
    label = f"lt_to_spill_{salt.decode() or 'unsalted'}"
    case_dir = root / label
    case_dir.mkdir()
    seed_dir = case_dir / "seed"
    seed_dir.mkdir()
    p1 = seed_dir / "release-v1.bin"
    p2 = seed_dir / "release-v2.bin"
    p1.write_bytes(b"bep46-v1-" + os.urandom(4096))
    p2.write_bytes(b"bep46-v2-" + os.urandom(4096))
    ih1 = make_v1_torrent(lt, p1, case_dir / "v1.torrent")
    ih2 = make_v1_torrent(lt, p2, case_dir / "v2.torrent")

    lt_store, store_addr = start_lt_node(lt, args.host)
    lt_reader, _ = start_lt_node(lt, args.host)
    lt_reader.add_dht_node(store_addr)

    for torrent_path in (case_dir / "v1.torrent", case_dir / "v2.torrent"):
        h = lt_store.add_torrent(
            {"ti": lt.torrent_info(str(torrent_path)), "save_path": str(seed_dir)}
        )
        wire.wait_for("lt seed", lambda h=h: h.status().is_seeding, args.timeout)

    store_id = register_dht(lt, args.host, store_addr, ih1, store_addr)
    register_dht(lt, args.host, store_addr, ih2, store_addr)
    relay = DhtRelay(lt, args.host, store_addr, store_id)
    daemon = None
    try:
        seed_hex = os.urandom(32).hex()
        pubkey = lt_cpp_put_mutable(
            helper, args.host, store_addr, seed_hex, salt, 1, ih1, "release-v1", args.timeout
        )
        # Confirm an independent libtorrent session retrieves seq=1 over the DHT wire.
        alert1 = wait_lt_mutable_item(lt, lt_reader, pubkey, salt, 1, args.timeout)
        assert alert1.item[b"ih"] == ih1, alert1.item

        uri = f"magnet:?xs=urn:btpk:{pubkey.hex()}"
        if salt:
            uri += f"&s={salt.hex()}"
        target = hashlib.sha1(pubkey + salt).hexdigest()

        # Verify standalone spill download resolves the libtorrent-published mutable item.
        dl_dir = case_dir / "oneshot"
        dl_dir.mkdir()
        proc = subprocess.run(
            [
                str(binary),
                "--json",
                "download",
                "--allow-local-network",
                "--no-port-mapping",
                "--dht-bootstrap",
                f"{relay.bootstrap[0]}:{relay.bootstrap[1]}",
                "--output",
                str(dl_dir),
                uri,
            ],
            capture_output=True,
            text=True,
            timeout=args.timeout,
            check=True,
        )
        dl_json = json.loads(proc.stdout)
        assert dl_json["completed"] and dl_json["info_hash"] == ih1.hex(), dl_json
        assert (dl_dir / "release-v1.bin").read_bytes() == p1.read_bytes()

        # Verify spill daemon subscribes, downloads v1, then picks up libtorrent's seq=2 update.
        daemon = Daemon(
            binary,
            case_dir / "daemon",
            args.host,
            trackers=False,
            dht=True,
            active_downloads=4,
            active_seeds=4,
            bootstrap=[f"{relay.bootstrap[0]}:{relay.bootstrap[1]}"],
        )
        control(daemon.socket, "subscribe", uri=uri, retention="keep")
        wire.wait_for(
            "spill subscribe seq 1",
            lambda: next(
                (
                    s
                    for s in control(daemon.socket, "subscriptions")["subscriptions"]
                    if s["target"] == target and s["seq"] == 1
                ),
                None,
            ),
            args.timeout,
        )
        daemon.wait(ih1.hex(), lambda r: r["state"] == "seeding", args.timeout)

        lt_cpp_put_mutable(
            helper, args.host, store_addr, seed_hex, salt, 2, ih2, "release-v2", args.timeout
        )
        alert2 = wait_lt_mutable_item(lt, lt_reader, pubkey, salt, 2, args.timeout)
        assert alert2.item[b"ih"] == ih2, alert2.item
        refreshed = control(daemon.socket, "refresh_subscription", id=target)
        assert refreshed["seq"] == 2 and refreshed["current_torrent_id"] == ih2.hex(), refreshed
        daemon.wait(ih2.hex(), lambda r: r["state"] == "seeding", args.timeout)
        return {"case": label, "target": target, "seq_v1": ih1.hex(), "seq_v2": ih2.hex()}
    finally:
        if daemon is not None:
            daemon.close()
        relay.close()


def run_spill_to_lt(lt, args, binary, root, salt):
    label = f"spill_to_lt_{salt.decode() or 'unsalted'}"
    case_dir = root / label
    case_dir.mkdir()
    seed_dir = case_dir / "seed"
    seed_dir.mkdir()
    p1 = seed_dir / "pub-v1.bin"
    p2 = seed_dir / "pub-v2.bin"
    p1.write_bytes(b"spill-pub-v1-" + os.urandom(4096))
    p2.write_bytes(b"spill-pub-v2-" + os.urandom(4096))
    ih1 = make_v1_torrent(lt, p1, case_dir / "v1.torrent")
    ih2 = make_v1_torrent(lt, p2, case_dir / "v2.torrent")

    # Separate DHT storage node and independent reader session so libtorrent must fetch
    # and verify spill's signed items over the UDP DHT wire rather than from local storage.
    lt_store, store_addr = start_lt_node(lt, args.host)
    lt_reader, _ = start_lt_node(lt, args.host)
    lt_reader.add_dht_node(store_addr)

    store_id = probe_node_id(lt, args.host, store_addr)
    relay = DhtRelay(lt, args.host, store_addr, store_id)
    daemon = None
    try:
        daemon = Daemon(
            binary,
            case_dir / "daemon",
            args.host,
            trackers=False,
            dht=True,
            active_downloads=4,
            active_seeds=4,
            bootstrap=[f"{relay.bootstrap[0]}:{relay.bootstrap[1]}"],
        )
        id1 = control(
            daemon.socket,
            "add",
            metainfo=base64.b64encode((case_dir / "v1.torrent").read_bytes()).decode(),
            output_dir=str(seed_dir),
        )["id"]
        id2 = control(
            daemon.socket,
            "add",
            metainfo=base64.b64encode((case_dir / "v2.torrent").read_bytes()).decode(),
            output_dir=str(seed_dir),
        )["id"]
        daemon.wait(id1, lambda r: r["state"] == "seeding", args.timeout)
        daemon.wait(id2, lambda r: r["state"] == "seeding", args.timeout)

        pub_args = {"torrent_id": id1, "name": "spill-v1"}
        if salt:
            pub_args["salt"] = salt.hex()
        pub1 = control(daemon.socket, "publish", **pub_args)
        assert pub1["state"] == "published" and pub1["seq"] == 1, pub1
        pubkey = bytes.fromhex(pub1["public_key"])

        alert1 = wait_lt_mutable_item(lt, lt_reader, pubkey, salt, 1, args.timeout)
        assert alert1.seq == 1 and alert1.item[b"ih"] == ih1, (alert1.seq, alert1.item)

        pub2 = control(
            daemon.socket,
            "publish",
            torrent_id=id2,
            update=pub1["target"],
            name="spill-v2",
        )
        assert pub2["state"] == "published" and pub2["seq"] == 2, pub2
        alert2 = wait_lt_mutable_item(lt, lt_reader, pubkey, salt, 2, args.timeout)
        assert alert2.seq == 2 and alert2.item[b"ih"] == ih2, (alert2.seq, alert2.item)
        return {"case": label, "target": pub1["target"], "seq1_ih": ih1.hex(), "seq2_ih": ih2.hex()}
    finally:
        if daemon is not None:
            daemon.close()
        relay.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--allow-network",
        action="store_true",
        required=True,
        help="Acknowledge local LAN network sockets for tier 2 interop.",
    )
    parser.add_argument("--host", required=True, help="Local LAN IPv4 address.")
    parser.add_argument("--release", action="store_true", help="Use target/release/spill.")
    parser.add_argument("--timeout", type=float, default=60.0)
    parser.add_argument("--artifacts", type=Path, default=None)
    args = parser.parse_args()

    import libtorrent as lt

    repo = Path(__file__).resolve().parents[2]
    profile = "release" if args.release else "debug"
    binary = repo / "target" / profile / "spill"
    assert binary.exists(), f"missing binary {binary}; build spill first"

    root = args.artifacts or (repo / "target" / "interop" / f"libtorrent-bep46-{int(time.time())}")
    root.mkdir(parents=True, exist_ok=True)
    helper = compile_put_helper(
        Path(__file__).resolve().with_name("libtorrent_bep46_put.cpp"),
        root / "lt_bep46_put",
    )

    results = []
    for salt in (b"", b"channel"):
        results.append(run_lt_to_spill(lt, args, binary, helper, root, salt))
        results.append(run_spill_to_lt(lt, args, binary, root, salt))

    (root / "result.json").write_text(
        json.dumps({"libtorrent": lt.__version__, "checks": results}, indent=2)
    )
    print(f"OK ({len(results)} BEP 46 interop checks) -> {root / 'result.json'}")


if __name__ == "__main__":
    main()
