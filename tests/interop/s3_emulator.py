#!/usr/bin/env python3
"""Probe S3 wire behavior against the pinned, disposable loopback AWS Emulator."""

import argparse
import base64
import configparser
from datetime import datetime, timezone
import hashlib
import hmac
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import ssl
import subprocess
import tempfile
import time
from threading import Thread


REVISION = "616e510b6c9fc5a742ae081415d2f4cf49efcb62"  # v1.0.583
BUCKET = "spill-storage-smoke"
KEY = "pieces/v1/smoke/0"


def startup(process, log):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline and process.poll() is None:
        for line in log.read_text().splitlines():
            try:
                record = json.loads(line).get("fields", {})
            except json.JSONDecodeError:
                continue
            if record.get("message") == "emulator server information":
                return record
        time.sleep(0.05)
    raise RuntimeError(f"emulator did not start:\n{log.read_text()}")


def delayed_put_proxy(endpoint, ca, directory):
    cert, key = directory / "proxy.pem", directory / "proxy.key"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                    "-days", "1", "-subj", "/CN=127.0.0.1", "-addext",
                    "subjectAltName=IP:127.0.0.1", "-addext", "basicConstraints=critical,CA:FALSE",
                    "-keyout", key, "-out", cert],
                   check=True, capture_output=True, timeout=10)
    upstream = ssl.create_default_context(cafile=str(ca))

    class Forward(BaseHTTPRequestHandler):
        def forward(self):
            with (directory / "requests").open("a") as journal:
                journal.write(f"{self.command} {self.headers.get('Range', '')}\n")
            if self.command == "GET" and (directory / "retry-get").exists():
                (directory / "retry-get").unlink()
                self.send_response_only(503)
                self.send_header("Retry-After", "0")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            # Forward the signed Host and range unchanged. Only the successful
            # response for piece B waits; other requests use independent threads.
            with_headers = dict(self.headers.items())
            length = int(self.headers.get("Content-Length", "0"))
            started = time.monotonic()
            conn = http.client.HTTPSConnection(endpoint.removeprefix("https://"),
                                               context=upstream, timeout=10)
            try:
                conn.request(self.command, self.path, self.rfile.read(length), with_headers)
                response = conn.getresponse()
                body = response.read()
                measure = self.command == "GET" and (directory / "measure").exists()
                if measure:
                    time.sleep(float((directory / "measure").read_text()))
                else:
                    self.log_request(response.status)
                if self.command == "PUT" and self.path.partition("?")[0].endswith("/1") and response.status == 200:
                    (directory / "held").touch()
                    deadline = time.monotonic() + 15
                    while not (directory / "release").exists():
                        if time.monotonic() >= deadline:
                            self.send_error(504)
                            return
                        time.sleep(0.01)
                self.send_response_only(response.status)
                for name, value in response.getheaders():
                    if name.lower() not in ("connection", "content-length", "transfer-encoding"):
                        self.send_header(name, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                if measure:
                    with (directory / "timing").open("a") as timing:
                        timing.write(f"{started} {time.monotonic()} {len(body)}\n")
            except (BrokenPipeError, ConnectionResetError, ssl.SSLEOFError):
                # The crash test kills the client before releasing the response.
                pass
            finally:
                conn.close()

        do_GET = do_PUT = do_HEAD = do_DELETE = forward

    class Proxy(ThreadingHTTPServer):
        request_queue_size = 128

    server = Proxy(("127.0.0.1", 0), Forward)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    server.socket = context.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
    return server, cert


def s3_request(host, ca, access_key, secret_key, method, path, query="", body=b"", extra_headers=None):
    now = datetime.now(timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(body).hexdigest()
    headers = {
        "host": host,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    if extra_headers:
        for name, value in extra_headers.items():
            headers[name.lower()] = value
    signed_keys = sorted(headers)
    canonical_headers = "".join(f"{name}:{headers[name]}\n" for name in signed_keys)
    signed_headers = ";".join(signed_keys)
    canonical_query = "&".join(
        f"{k}={v}" for k, v in sorted(
            (part.partition("=")[0], part.partition("=")[2])
            for part in query.split("&") if part
        )
    )
    canonical_request = (
        f"{method}\n{path}\n{canonical_query}\n{canonical_headers}\n"
        f"{signed_headers}\n{payload_hash}"
    )
    scope = f"{date_stamp}/us-east-1/s3/aws4_request"
    string_to_sign = (
        f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n"
        f"{hashlib.sha256(canonical_request.encode()).hexdigest()}"
    )

    def sign(key, message):
        return hmac.new(key, message.encode(), hashlib.sha256).digest()

    signing_key = sign(
        sign(sign(sign(f"AWS4{secret_key}".encode(), date_stamp), "us-east-1"), "s3"),
        "aws4_request",
    )
    signature = hmac.new(signing_key, string_to_sign.encode(), hashlib.sha256).hexdigest()
    req_headers = dict(headers)
    req_headers["authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    if body:
        req_headers["content-length"] = str(len(body))
    target = f"{path}?{query}" if query else path
    conn = http.client.HTTPSConnection(
        host, context=ssl.create_default_context(cafile=str(ca)), timeout=15
    )
    try:
        conn.request(method, target, body, req_headers)
        response = conn.getresponse()
        return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read()
    finally:
        conn.close()


def probe(endpoint, ca, credentials, directory, rust_probe, daemon_probe, benchmark):
    if not re.fullmatch(r"https://127\.0\.0\.1:[1-9][0-9]{0,4}", endpoint):
        raise RuntimeError(f"expected an HTTPS IPv4 loopback endpoint, got {endpoint!r}")
    host = endpoint.removeprefix("https://")
    profile = configparser.ConfigParser()
    profile.read(credentials)
    access_key = profile["default"]["aws_access_key_id"]
    secret_key = profile["default"]["aws_secret_access_key"]
    env = {
        "PATH": os.environ["PATH"],
        "HOME": str(directory),
    }

    def s3(method, path, *, query="", body=b"", headers=None, error=None):
        status, resp_headers, resp_body = s3_request(
            host, ca, access_key, secret_key, method, path, query, body, headers
        )
        if error is not None:
            if 200 <= status < 300 or f"<Code>{error}</Code>" not in resp_body.decode(errors="replace"):
                raise RuntimeError(
                    f"{method} {path}: expected {error}, got {status} {resp_body.decode(errors='replace')}"
                )
            return None, None
        if not 200 <= status < 300:
            raise RuntimeError(f"{method} {path}: {status} {resp_body.decode(errors='replace')}")
        return resp_headers, resp_body

    def put(data, *, checksum_for=None, error=None):
        checksum = base64.b64encode(hashlib.sha256(
            data if checksum_for is None else checksum_for
        ).digest()).decode()
        return s3(
            "PUT", f"/{BUCKET}/{KEY}", body=data,
            headers={"x-amz-checksum-sha256": checksum}, error=error,
        )

    s3("PUT", f"/{BUCKET}")
    data = b"0123456789"
    etag = put(data)[0]["etag"]
    if not re.fullmatch(r'"[^"\s]+"', etag) or put(data)[0]["etag"] != etag:
        raise RuntimeError("identical PUT did not return a stable strong ETag")
    replacement = b"abcdefghij"
    put(replacement, checksum_for=data, error="BadDigest")

    get_headers = {"if-match": etag, "range": "bytes=2-5"}
    resp_headers, resp_body = s3("GET", f"/{BUCKET}/{KEY}", headers=get_headers)
    if (resp_headers.get("content-range"), int(resp_headers.get("content-length", -1)), resp_body) != (
        "bytes 2-5/10", 4, b"2345"
    ):
        raise RuntimeError("unexpected ranged GET response")
    put(replacement)
    s3("GET", f"/{BUCKET}/{KEY}", headers=get_headers, error="PreconditionFailed")
    print("S3 smoke passed: checksum rejection, stable ETag, exact range, stale guard rejection", flush=True)

    if rust_probe is not None or daemon_probe is not None:
        server, cert = delayed_put_proxy(endpoint, ca, directory)
        env.update(
            AWS_ENDPOINT_URL=f"https://127.0.0.1:{server.server_port}",
            AWS_CA_BUNDLE=str(cert),
            SPILL_TEST_S3_GATE=str(directory),
            AWS_REGION="us-east-1",
            AWS_ACCESS_KEY_ID=access_key,
            AWS_SECRET_ACCESS_KEY=secret_key,
        )
        env["SPILL_TEST_S3_BUCKET"] = BUCKET
        with server:
            thread = Thread(target=server.serve_forever)
            thread.start()
            try:
                if benchmark:
                    env["SPILL_TEST_S3_GUARD"] = "etag"
                    (directory / "release").touch()
                    benchmark_reads(daemon_probe, env, directory)
                    return
                for mode in ("etag", "version"):
                    if mode == "version":
                        versioning = (
                            b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                            b"<Status>Enabled</Status></VersioningConfiguration>"
                        )
                        s3("PUT", f"/{BUCKET}", query="versioning=", body=versioning)
                    env["SPILL_TEST_S3_GUARD"] = mode
                    for binary, scenario in (
                        (rust_probe, "download_seed_and_restore_v1"),
                        (daemon_probe, "restore_and_seed_from_exported_catalog"),
                        (daemon_probe, "crash_replays_only_uncheckpointed_put"),
                        (daemon_probe, "v2_and_hybrid_proofs_after_restart"),
                    ):
                        if binary is not None:
                            for marker in ("held", "release"):
                                (directory / marker).unlink(missing_ok=True)
                            subprocess.run([binary, "--ignored", "--exact",
                                            f"remote_storage::{scenario}"],
                                           env=env, check=True, timeout=25)
            finally:
                (directory / "release").touch()
                server.shutdown()
                thread.join()


def benchmark_reads(binary, env, directory):
    measure, timing = directory / "measure", directory / "timing"
    for trace in ("dense", "duplex", "sparse"):
        for window, delay in [(0, 0), *((w, d) for d in (0, 100) for w in (4, 16, 32))]:
            timing.unlink(missing_ok=True)
            measure.write_text(str(delay / 1000))
            env.update(SPILL_BENCH_WINDOW=str(window), SPILL_BENCH_TRACE=trace)
            subprocess.run([binary, "--ignored", "--exact", "--nocapture",
                            "remote_storage::benchmark_upload_reads"],
                           env=env, check=True, timeout=45)
            rows = [line.split() for line in timing.read_text().splitlines()] if timing.exists() else []
            events = sorted((float(row[i]), step) for row in rows for i, step in ((0, 1), (1, -1)))
            current = peak = 0
            for _, step in events:
                current += step
                peak = max(current, peak)
            print(json.dumps(dict(trace=trace, window=window, delay_ms=delay,
                                  gets=len(rows), peak_get_overlap=peak,
                                  fetched_bytes=sum(int(row[2]) for row in rows))), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--emulator", default="aws-emulator", help="path to pinned prebuilt binary")
    parser.add_argument("--rust-probe", type=Path, help="path to the engine test executable")
    parser.add_argument("--daemon-probe", type=Path, help="path to the daemon test executable")
    parser.add_argument("--benchmark", action="store_true", help="run the daemon read matrix instead of recovery probes")
    args = parser.parse_args()
    if args.benchmark and not args.daemon_probe:
        parser.error("--benchmark requires --daemon-probe")
    version = subprocess.check_output([args.emulator, "--version"], text=True, timeout=5)
    if REVISION not in version:
        parser.error(f"expected AWS Emulator v1.0.583 ({REVISION}), got {version.strip()}")
    with tempfile.TemporaryDirectory(prefix="spill-s3-") as home:
        directory = Path(home)
        log = directory / "emulator.log"
        with log.open("w") as stream, subprocess.Popen(
            [args.emulator, "--bind", "127.0.0.1", "--port", "0", "--telemetry", "off"],
            env={"PATH": os.environ["PATH"], "HOME": home},
            stdout=stream, stderr=subprocess.STDOUT,
        ) as process:
            try:
                record = startup(process, log)
                ca = Path(record["ca_file"])
                probe(record["endpoint_url"], ca, ca.with_name("emulator_credentials"), directory,
                      args.rust_probe.resolve() if args.rust_probe else None,
                      args.daemon_probe.resolve() if args.daemon_probe else None, args.benchmark)
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()


if __name__ == "__main__":
    main()
