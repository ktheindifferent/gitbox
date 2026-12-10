"""Check external resume against Git protocol v0 advertisements on loopback."""
from collections import deque
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from gitbox_parity import forge


def packet(payload):
    return f"{len(payload) + 4:04x}".encode() + payload


def start_server(stack, handler, tls=None):
    server = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), handler))
    if tls is not None:
        server.socket = tls.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    stack.callback(thread.join)
    stack.callback(server.shutdown)
    scheme = "https" if tls is not None else "http"
    return f"{scheme}://127.0.0.1:{server.server_port}"


programs = [Path(sys.argv[1]).resolve()]
if reference := os.environ.get("GITBOX_REFERENCE_CLI"):
    programs.append(Path(reference).resolve())

with tempfile.TemporaryDirectory() as temp, ExitStack() as servers:
    root = Path(temp)
    cert, key = root / "tls.pem", root / "tls.key"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-subj", "/CN=fixture", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", key, "-out", cert], check=True, capture_output=True)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    source = root / "source"
    target = root / "mirror"
    subprocess.run(["git", "init", "-q", "-b", "main", source], check=True)
    (source / "readme.txt").write_text("resume fixture\n")
    subprocess.run(["git", "-C", source, "add", "readme.txt"], check=True)
    subprocess.run(["git", "-C", source, "-c", "user.name=Test", "-c", "user.email=test@example.test",
                    "commit", "-qm", "fixture"], check=True)
    subprocess.run(["git", "clone", "--bare", "-q", source, root / "fixture.git"], check=True)
    oid = subprocess.check_output(["git", "-C", source, "rev-parse", "HEAD"]).strip()
    start = packet(b"# service=git-upload-pack\n") + b"0000"
    head = packet(oid.upper() + b" HEAD\x00multi_ack symref=HEAD:refs/heads/main\n")
    other = packet(oid + b" refs/heads/legacy-\xff\n")
    body = start + head + other + b"0000"
    accepts = []
    script = deque()
    probes = []
    packs = []

    class Redirected(BaseHTTPRequestHandler):
        def do_GET(self):
            accepts.append((self.path, self.headers.get("Accept"), self.headers.get("Authorization"),
                            self.headers.get("Cookie")))
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    cdn = start_server(servers, Redirected, tls)
    insecure = start_server(servers, Redirected)

    class Handler(forge(root)):
        def do_GET(self):
            path = urlsplit(self.path).path
            if path == "/api/v1/repos/search":
                data = {"ok": True, "data": [{"id": 1, "private": False, "full_name": "team/demo",
                                               "clone_url": base + "/fixture.git", "size": 1}]}
                return self.send_body(200, json.dumps(data).encode())
            if path == "/relative":
                return self.send_body(307, b"", [("Location", cdn + "/served")])
            if path != "/fixture.git/info/refs" or not script:
                return super().do_GET()
            step = script.popleft()
            probes.append((step, time.monotonic(), self.headers.get("Accept")))
            if isinstance(step, bytes):
                return self.send_body(200, step)
            if step == "redirect":
                return self.send_body(302, b"", [("Location", "/relative"), ("Set-Cookie", "ignored=1")])
            if step == "non-http":
                return self.send_body(302, b"", [("Location", "file:///unused")])
            if step == "downgrade":
                return self.send_body(302, b"", [("Location", insecure + "/blocked")])
            if step == "unavailable":
                return self.send_body(503, b"busy", [("Retry-After", "300")])
            # Abandon a response whose declared length crosses the byte cap, or
            # close mid-transfer after sending what looks like a complete HEAD.
            partial = body if step == "partial" else b""
            size = len(partial) + 1 if step == "partial" else 16 * 1024 * 1024 + 1
            self.send_response(200)
            self.send_header("Content-Length", str(size))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(partial)

        def do_POST(self):
            packs.append(self.path)
            super().do_POST()

    base = start_server(servers, Handler, tls)

    def sync(program):
        env = {"HOME": temp, "PATH": "" if program == programs[0] else os.defpath,
               "GIT_CONFIG_NOSYSTEM": "1", "NO_PROXY": "127.0.0.1", "LC_ALL": "C",
               "SSL_CERT_FILE": str(cert), "CURL_CA_BUNDLE": str(cert), "GIT_SSL_CAINFO": str(cert)}
        run = subprocess.run([program, "sync", "gitea", "--external", "--all", base, target,
                              "--archive", "--delete-after-export", "--json"],
                             env=env, capture_output=True, timeout=25)
        assert run.returncode == 0, (program, run.stdout, run.stderr)
        return [json.loads(line) for line in run.stdout.splitlines()], run.stdout, run.stderr

    assert sync(programs[0])[0][-1]["checkouts_deleted"] == 1
    archive = target / ".gitbox/archives/team/demo.tar.zst"
    original = archive.stat()
    cases = [
        ("binary", [body], True),
        ("anonymous redirects", ["redirect"], True),
        ("HTTPS downgrade", ["downgrade", body], True),
        ("fresh buffer", ["partial", body], True),
        ("failed attempts", ["oversized", "non-http", "unavailable", body], True),
        ("no HEAD", [start + other + b"0000"], False),
        ("malformed", [start + head + head + b"0000",
                       start + packet(b"a" * 64 + b" HEAD\n") + b"0000",
                       start + head + b"0000" + head, start + head], False),
    ]
    for name, responses, reuse in cases:
        compared = []
        for program in programs:
            accepts.clear()
            packs.clear()
            probes.clear()
            script.extend(responses)
            events, stdout, stderr = sync(program)
            assert not script and [row[0] for row in probes] == responses, (program, name, probes)
            assert all(row[2] == "application/x-git-upload-pack-advertisement" for row in probes)
            assert all(b[1] - a[1] >= 1.8 for a, b in zip(probes, probes[1:])), (name, probes)
            if name == "anonymous redirects":
                assert accepts == [("/served", "application/x-git-upload-pack-advertisement", None, None)]
            else:
                assert not accepts, accepts
            summary = events[-1]
            if reuse:
                assert not packs and summary["skipped"] == 1 and summary["cloned"] == 0, events
                assert any(e.get("status") == "already_exported" for e in events), events
            else:
                assert packs and summary["cloned"] == 1 and summary["checkouts_deleted"] == 1, events
            assert not (target / "team/demo").exists()
            assert (archive.stat().st_ino, archive.stat().st_mtime_ns) == (original.st_ino, original.st_mtime_ns)
            compared.append((stdout, stderr))
        if len(compared) == 2:
            assert compared[0] == compared[1], name
