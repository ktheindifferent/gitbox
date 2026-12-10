"""Exercise Gitbox's public TLS smart-HTTP transfer against local SHA-1 and SHA-256 remotes."""
import argparse
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import ssl
import subprocess
import tempfile
import threading
from urllib.parse import urlsplit


class Reply(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, status, body, headers=()):
        self.send_response(status)
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class Discovery(Reply):
    def do_GET(self):
        assert urlsplit(self.path).path == "/api/v1/repos/search"
        row = dict(id=1, private=False, full_name="team/demo", size=1, clone_url=remote)
        self.reply(200, json.dumps(dict(ok=True, data=[row])).encode(), [("Content-Type", "application/json")])


class SmartHTTP(Reply):
    def request_git(self):
        url = urlsplit(self.path)
        assert url.path.startswith("/demo.git/")
        assert "Authorization" not in self.headers and "Cookie" not in self.headers
        if url.path.endswith("/info/refs"):
            self.server.advertisements.append(self.headers.get("User-Agent", ""))
            if self.server.failures:
                self.server.failures -= 1
                return self.reply(503, b"temporarily unavailable")
        else:
            assert url.path.endswith("/git-upload-pack")
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        env = dict(PATH=os.defpath, HOME=str(work), GIT_CONFIG_NOSYSTEM="1",
                   GIT_PROJECT_ROOT=str(self.server.repos), GIT_HTTP_EXPORT_ALL="1",
                   PATH_INFO=url.path, REQUEST_METHOD=self.command, QUERY_STRING=url.query,
                   CONTENT_TYPE=self.headers.get("Content-Type", ""),
                   GIT_PROTOCOL=self.headers.get("Git-Protocol", ""))
        reply = subprocess.check_output(["git", "http-backend"], env=env, input=body)
        header, data = reply.split(b"\r\n\r\n", 1)
        fields = [line.split(": ", 1) for line in header.decode().splitlines()]
        status = int(next((value.split()[0] for name, value in fields if name == "Status"), "200"))
        self.reply(status, data, [(name, value) for name, value in fields if name not in {"Status", "Content-Length"}])

    do_GET = request_git
    do_POST = request_git


class TLSServer(ThreadingHTTPServer):
    def get_request(self):
        raw, address = super().get_request()
        self.handshakes += 1
        return self.context.wrap_socket(raw, server_side=True), address


def serve(stack, server):
    stack.enter_context(server)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    stack.callback(thread.join)
    stack.callback(server.shutdown)
    return server


def git(cwd, *args):
    return subprocess.check_output(["git", "-C", cwd, *args], env=git_env, stderr=subprocess.PIPE).decode().strip()


def history(fmt):
    root = work / fmt
    root.mkdir()
    source = root / "source"
    git(root, "init", "-q", "--object-format=" + fmt, "-b", "main", source)
    commits = []
    for content in ["base", "tip"]:
        (source / "tracked").write_text(content + "\n")
        git(source, "add", "tracked")
        git(source, "-c", "user.name=fixture", "-c", "user.email=test@example.org", "commit", "-qm", content)
        commits.append(git(source, "rev-parse", "HEAD"))
    git(root, "clone", "-q", "--bare", source, root / "demo.git")
    return commits


def exercise(binary, candidate):
    home = work / ("rustv-home" if candidate else "rust-home")
    home.mkdir()
    env = dict(HOME=str(home), PATH="" if candidate else os.defpath, GIT_CONFIG_NOSYSTEM="1",
               LC_ALL="C", NO_PROXY="127.0.0.1", SSL_CERT_FILE=str(certificate),
               CURL_CA_BUNDLE=str(certificate), GIT_SSL_CAINFO=str(certificate))
    if candidate:
        env["RUSTV_SDK"] = str(args.sdk.resolve())
    def sync(mirror, *flags, code=0, trusted=True):
        selected = env if trusted else {**env, "SSL_CERT_FILE": str(untrusted),
                                        "CURL_CA_BUNDLE": str(untrusted), "GIT_SSL_CAINFO": str(untrusted)}
        result = subprocess.run([binary, "sync", "gitea", "--external", "--all", api_url, mirror, "--json", *flags],
                                cwd=home, env=selected, capture_output=True, text=True, timeout=55)
        assert result.returncode == code, (binary, flags, result.stdout, result.stderr, service.advertisements)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        statuses = [row["status"] for row in rows if row.get("event") == "repo"]
        return statuses, rows

    service.repos = work / "sha256"
    initial, tip = commits["sha256"]
    git(service.repos/"demo.git", "update-ref", "refs/heads/main", initial)
    target = home / "sha256"
    checkout = target / "team/demo"
    status, _ = sync(target)
    assert "cloned" in status and git(checkout, "rev-parse", "HEAD") == initial and len(initial) == 64
    git(service.repos/"demo.git", "update-ref", "refs/heads/main", tip)
    (checkout/"tracked").write_text("unsaved\n")
    status, rows = sync(target)
    assert "skipped" in status and any(row.get("message") == "uncommitted changes" for row in rows), rows
    assert git(checkout, "rev-parse", "HEAD") == initial and (checkout/"tracked").read_text() == "unsaved\n"
    git(checkout, "restore", "tracked")
    if candidate:
        status, _ = sync(target)
        assert "pulled" in status and git(checkout, "rev-parse", "HEAD") == tip
        status, _ = sync(target)
        assert "up_to_date" in status, status
    else:
        # ff387de retries the remote format error, but fails to recognize the
        # local libgit2 error when opening an existing SHA-256 checkout.
        _, rows = sync(target, code=1)
        assert any("unknown object format 'sha256'" in row.get("message", "") for row in rows), rows
        assert git(checkout, "rev-parse", "HEAD") == initial
        print("Pinned Rust Gitbox reproduced its existing SHA-256 checkout failure.")
    failed = home / "cannot-export"
    _, rows = sync(failed, "--archive", code=1)
    assert any("SHA-256" in row.get("message", "") and "export" in row["message"] for row in rows), rows
    assert not (failed/"team/demo").exists()

    service.repos = work / "sha1"
    initial, tip = commits["sha1"]
    git(service.repos/"demo.git", "update-ref", "refs/heads/main", initial)
    for failures in (1, 3):
        target = home / f"sha1-retries-{failures}"
        service.failures = failures
        service.advertisements.clear()
        status, _ = sync(target)
        assert "cloned" in status and git(target/"team/demo", "rev-parse", "HEAD") == initial
        agents = service.advertisements[:]
        assert len(agents) >= failures + 1 and service.failures == 0, (failures, agents)
        if failures == 3:
            assert agents[0] != agents[-1], agents
        else:
            assert agents[0] == agents[-1], agents
    git(service.repos/"demo.git", "update-ref", "refs/heads/main", tip)
    service.failures = 3
    service.advertisements.clear()
    status, _ = sync(target)
    assert "pulled" in status and git(target/"team/demo", "rev-parse", "HEAD") == tip
    assert len(service.advertisements) >= 4 and service.advertisements[0] != service.advertisements[-1], service.advertisements

    before = service.handshakes
    service.advertisements.clear()
    target = home / "untrusted"
    _, rows = sync(target, code=1, trusted=False)
    assert any("certificat" in row.get("message", "").lower() for row in rows), rows
    assert service.handshakes == before + 1 and not service.advertisements and not (target/"team/demo").exists()
    print(f"{binary.name} covered both object formats, dirty checks, export refusal, retries, fallback and certificate rejection.")


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("candidate", type=Path, nargs="?")
parser.add_argument("--sdk", type=Path, default=os.environ.get("RUSTV_SDK"))
parser.add_argument("--reference", type=Path, default=os.environ.get("GITBOX_REFERENCE_CLI"))
args = parser.parse_args()
if not args.candidate and not args.reference: parser.error("provide a candidate or --reference")
if args.candidate and not args.sdk: parser.error("the candidate requires --sdk or RUSTV_SDK")
with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
    work = Path(tmp)
    git_env = dict(PATH=os.defpath, HOME=str(work), GIT_CONFIG_NOSYSTEM="1",
                   GIT_AUTHOR_DATE="2001-02-03T04:05:06Z", GIT_COMMITTER_DATE="2001-02-03T04:05:06Z")
    certificate, key = work/"ca.pem", work/"ca.key"
    untrusted = work/"wrong.pem"
    for cert, private in [(certificate,key),(untrusted,work/"wrong.key")]:
        subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1","-subj","/CN=fixture",
                        "-addext","subjectAltName=IP:127.0.0.1","-keyout",private,"-out",cert],
                       env=git_env, capture_output=True, check=True)
    commits = {fmt: history(fmt) for fmt in ("sha1", "sha256")}
    service = TLSServer(("127.0.0.1", 0), SmartHTTP)
    service.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    service.context.load_cert_chain(certificate, key)
    service.handshakes = 0
    service.advertisements = []
    service.failures = 0
    serve(stack, service)
    remote = f"https://127.0.0.1:{service.server_port}/demo.git"
    api = serve(stack, ThreadingHTTPServer(("127.0.0.1", 0), Discovery))
    api_url = f"http://127.0.0.1:{api.server_port}"
    if args.reference:
        exercise(args.reference.resolve(), False)
    if args.candidate:
        exercise(args.candidate.resolve(), True)
