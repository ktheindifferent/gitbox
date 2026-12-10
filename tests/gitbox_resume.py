"""Compare Gitbox's bounded external resume pipeline on a real loopback Git remote."""
from collections import Counter
import difflib
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import ssl
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit

binary = Path(sys.argv[1]).resolve()
names = [f"team/r{i:02d}" for i in range(1, 11)]


class ProbeBatch:
    """Hold eight advertisements at once, then release them in reverse order."""

    def __init__(self, damage=None, slow=False):
        self.damage = damage
        self.slow = slow
        self.condition = threading.Condition()
        self.arrived = set()
        self.finished = []
        self.errors = []

    def reply(self, name, send):
        with self.condition:
            if name in self.arrived:
                return False  # Normal clone after a fallback.
            self.arrived.add(name)
            self.condition.notify_all()
            if name in names[:8]:
                sequence = list(reversed(names[:8]))
                ready = self.condition.wait_for(
                    lambda: set(sequence) <= self.arrived
                    and len(self.finished) == sequence.index(name), timeout=6)
                if not ready:
                    self.errors.append(f"barrier timed out at {name}: {self.arrived}, {self.finished}")
                if name == names[0]:
                    # The changed repository's HEAD was already sent. Its export
                    # is still watched until this last worker completes.
                    if self.damage:
                        with self.damage.open("r+b") as archive:
                            archive.write(b"xxxx")
                    if self.slow:
                        time.sleep(11)
            elif len(self.finished) < 8:
                self.errors.append(f"second batch started too early: {name}")
            send()
            self.finished.append(name)
            self.condition.notify_all()
            return True


class FixtureServer(ThreadingHTTPServer):
    request_queue_size = 32


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == "/api/v1/repos/search":
            records = [dict(id=i, full_name=name, private=False, clone_url=f"{base}/{name}.git")
                       for i, name in enumerate(names, 1)]
            self.respond(json.dumps(dict(ok=True, data=records)).encode(), [])
        else:
            self.git_http(url)

    def do_POST(self):
        url = urlsplit(self.path)
        self.server.packs.append(url.path.split(".git/")[0][1:])
        self.git_http(url)

    def git_http(self, url):
        name, method = url.path[1:].split(".git/", 1)
        assert name in names
        if method == "info/refs":
            self.server.advertisements[name] += 1
        env = dict(PATH=os.defpath, GIT_PROJECT_ROOT=str(work), GIT_HTTP_EXPORT_ALL="1",
                   PATH_INFO="/seed.git/" + method, QUERY_STRING=url.query,
                   REQUEST_METHOD=self.command, CONTENT_TYPE=self.headers.get("Content-Type", ""))
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        response = subprocess.check_output(["git", "http-backend"], env=env, input=body)
        headers, data = response.split(b"\r\n\r\n", 1)
        headers = [line.split(": ", 1) for line in headers.decode().splitlines()]
        def send():
            self.respond(data, headers)
        if self.server.batch and method == "info/refs" and self.server.batch.reply(name, send):
            return
        send()

    def respond(self, body, headers):
        self.send_response(200)
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


with tempfile.TemporaryDirectory() as tmp, FixtureServer(("127.0.0.1", 0), Handler) as server:
    work = Path(tmp)
    mirror = work / "mirror"
    source = work / "source"
    base = f"https://127.0.0.1:{server.server_port}"
    cert, key = work / "tls.pem", work / "tls.key"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-subj", "/CN=fixture", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", key, "-out", cert], check=True, capture_output=True)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    server.socket = tls.wrap_socket(server.socket, server_side=True)
    source.mkdir()
    def git(*args):
        subprocess.run(["git", "-C", source, *args], check=True, capture_output=True)
    git("init", "-qb", "main")
    git("config", "user.email", "fixture@example.test")
    git("config", "user.name", "fixture")
    git("config", "core.hooksPath", "/dev/null")
    (source / "main.rs").write_text("fn main() {}\n")
    git("add", ".")
    git("commit", "-qm", "fixture")
    git("clone", "--bare", source, work / "seed.git")
    server.batch = None
    server.packs = []
    server.advertisements = Counter()
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def sync(program, *flags):
        proc = subprocess.run([program, "sync", "gitea", "--external", "--all", base, mirror,
                               "--delete-after-export", "--archive", *flags],
                              env=dict(PATH="" if program == binary else os.defpath,
                                       HOME=tmp, NO_PROXY="127.0.0.1", SSL_CERT_FILE=str(cert),
                                       GIT_SSL_CAINFO=str(cert), CURL_CA_BUNDLE=str(cert)),
                              capture_output=True, timeout=45)
        assert proc.returncode == 0, (proc.stdout, proc.stderr)
        return proc.stdout, proc.stderr

    def archive(name):
        return mirror / ".gitbox" / "archives" / (name + ".tar.zst")

    def digest(path):
        return hashlib.sha256(path.read_bytes()).digest()

    def event_rows(output):
        return [json.loads(line) for line in output.splitlines()]

    stdout, _ = sync(binary, "--json")
    assert event_rows(stdout)[-1]["checkouts_deleted"] == 10
    initial = [digest(archive(name)) for name in names]
    # Counter and schema fields are informational in historical manifests.
    # The pinned binary can reuse a sidecar containing only the stored identity.
    legacy = archive(names[2]).with_name(".r03.tar.zst.manifest.json")
    manifest = json.loads(legacy.read_bytes())
    legacy.write_text(json.dumps({key: manifest[key] for key in
                                   ("fingerprint", "commit_id", "output_size", "output_sha1")}))
    programs = [binary]
    if reference := os.getenv("GITBOX_REFERENCE_CLI"):
        programs.append(Path(reference).resolve())
    results = []
    for program in programs:
        # A plain warm run also exercises the ten-second idle heartbeat.
        server.batch = ProbeBatch(slow=True)
        server.packs.clear()
        plain = sync(program)
        assert not server.batch.errors, server.batch.errors
        assert server.batch.finished[:8] == names[7::-1] and not server.packs
        assert b"resume remote HEAD probes: 7/8 complete for repositories 1-8 of 10\n" in plain[0], plain
        assert b"repositories 9-10 of 10: 2 locally verified export set(s)" in plain[0], plain

        changed = names[3]
        miss = names[-1]
        archive(miss).unlink()
        server.batch = ProbeBatch(damage=archive(changed))
        server.packs.clear()
        server.advertisements.clear()
        mixed = sync(program, "--json")
        assert not server.batch.errors, server.batch.errors
        # The last repository is a cold miss, so its only GET precedes a pack.
        assert server.batch.finished == names[7::-1] + names[8:], server.batch.finished
        assert server.packs == [changed, miss], server.packs
        assert server.advertisements == Counter([*names, changed]), server.advertisements
        rows = event_rows(mixed[0])
        repo_events = [(row["repo"], row["status"]) for row in rows if row["event"] == "repo"]
        assert repo_events == ([(name, "already_exported") for name in names[:8] if name != changed]
                               + [(changed, status) for status in ("resume_fallback", "cloning", "cloned")]
                               + [(names[8], "already_exported"), (miss, "cloning"), (miss, "cloned")]), repo_events
        reason, = [row["message"] for row in rows if row.get("status") == "resume_fallback"]
        assert reason == "verified loose archive export changed before the branch probe completed; syncing normally"
        assert rows[-1]["checkouts_deleted"] == 2 and rows[-1]["skipped"] == 8
        assert all(not (mirror / name).exists() for name in names)
        assert [digest(archive(name)) for name in names] == initial
        results.append((plain, mixed))
    server.batch = None
    policy = ("--parquet", "--include-repo", names[0], "--skip-bytes-less-than")
    trained = event_rows(sync(binary, *policy, "100", "--json")[0])
    assert trained[-1]["parquet_filtered"] == 1, trained
    receipt = mirror / ".gitbox" / "parquet-filtered" / (names[0] + ".json")
    original = receipt.read_bytes()
    for i, program in enumerate(programs):
        receipt.write_bytes(original)
        server.packs.clear()
        hit = sync(program, *policy, "100", "--json")
        assert any(row.get("status") == "filtered_unchanged" for row in event_rows(hit[0]))
        assert not server.packs
        server.advertisements.clear()
        stale = sync(program, *policy, "200", "--json")
        rows = event_rows(stale[0])
        assert all(row.get("status") != "resume_fallback" for row in rows)
        assert rows[-1]["cloned"] == rows[-1]["parquet_filtered"] == 1 and server.packs == names[:1]
        assert server.advertisements == Counter(names[:1]), server.advertisements
        results[i] += (hit, stale)
    if len(results) == 2:
        for rustv, rust in zip(results[0], results[1]):
            for actual, expected in zip(rustv, rust):
                assert actual == expected, "\n".join(difflib.unified_diff(
                    expected.decode().splitlines(), actual.decode().splitlines(),
                    fromfile="Rust", tofile="RustV"))
    server.shutdown()
