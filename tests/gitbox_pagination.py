"""Compare public discovery on a loopback forge, including completion order."""
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
from urllib.parse import parse_qs, urlsplit


class Forge(ThreadingHTTPServer):
    request_queue_size = 32

    def reset(self, case):
        self.case = case
        self.requests = []
        self.lock = threading.Lock()
        self.active = self.peak = 0
        self.release = {n: threading.Event() for n in range(2, 14)}
        self.fixture_errors = []


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        forge = self.server
        query = parse_qs(urlsplit(self.path).query)
        page = int(query.get("page", ["2" if "since" in query else "1"])[0])
        base = f"http://127.0.0.1:{forge.server_port}"
        headers = {}
        case = forge.case
        with forge.lock:
            forge.active += 1
            forge.peak = max(forge.peak, forge.active)
            forge.requests.append(self.path)
            if case == "window" and len(forge.requests) == 9:
                # No response from pages 2..9 until all eight have begun.
                forge.release[3].set()
        if case == "window" and page > 1 and not forge.release[page].wait(10):
            forge.fixture_errors.append(f"timeout on page {page}")
        name = f"org/r{page}"
        if case in {"duplicate", "short", "repeated"} and page == 2:
            name = "org/r1"

        def repo(full_name, private=False):
            return {"full_name": full_name, "clone_url": f"{base}/{full_name}.git", "private": private}

        rows = [repo(name)]
        if case == "repeated":
            rows = ([repo(name), repo("org/other")] if page == 1
                    else [repo("org/other"), repo(name), repo(name)])
        if page == 1 and case == "window":
            rows += [repo("org/hidden", True), repo(name)]
        if case in {"window", "duplicate", "oversize", "broken"} and page == 1:
            last = {"window": 13, "duplicate": 3, "oversize": 100001, "broken": 2}[case]
            headers["Link"] = f'</api/v1/repos/search?page=2>; rel="next", </api/v1/repos/search?page={last}>; rel="last"'
            headers["X-Total-Count"] = str(last)
        if case == "cursor" and page == 1:
            headers["Link"] = f'<{base}/api/v3/repositories?since=token-a%2Cb>; rel="next", <{base}/api/v3/repositories?page=40>; rel="last"'
        if case == "owner-last" and page == 1:
            headers["Link"] = '</api/v1/orgs/org/repos?page=2>; rel="last"'
        if case in {"short", "repeated"} and page == 1:
            headers["X-Total-Count"] = "3"
            headers["Link"] = '</api/v1/repos/search?page=2>; rel="next"'
        if case == "short" and page == 2:
            rows += [repo("org/r2")]
        if case in {"private-count", "rising-total"}:
            if page == 1:
                headers["Link"] = '</api/v1/repos/search?page=2>; rel="last"'
                headers["X-Total-Count"] = "2"
                rows = [repo("org/hidden", True)]
            elif case == "rising-total":
                headers["X-Total-Count"] = "3"
        successful = case != "oversize" and (case != "broken" or page == 1)
        payload = rows if case in {"cursor", "owner-last"} else {"ok": successful, "data": rows}
        self.send_response(200)
        for key, value in headers.items():
            self.send_header(key, value)
        self.end_headers()
        with forge.lock:
            forge.active -= 1
        self.wfile.write(json.dumps(payload).encode())

    def log_message(self, *args):
        pass


def evaluate(executable, is_port, case, forge, home):
    forge.reset(case)
    base = f"http://127.0.0.1:{forge.server_port}"
    progress_order = [1, 3, 10, 2, 4, 5, 6, 7, 8, 9, 11, 12, 13]
    scope = ["--owner", "org"] if case == "owner-last" else ["--all"]
    args = [executable, "sync", "github" if case == "cursor" else "gitea",
            "--external", *scope, base, home / "mirror", "--dry-run", "--json"]
    env = {"PATH": "" if is_port else os.defpath, "HOME": str(home), "NO_PROXY": "127.0.0.1"}
    result = []
    if case == "window":
        lines = []
        with subprocess.Popen(args, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as cli:
            deadline = threading.Timer(25, cli.kill)
            deadline.start()
            try:
                for line in cli.stdout:
                    lines.append(line)
                    event = json.loads(line)
                    result.append(event)
                    if event["event"] == "discovery":
                        i = event["completed_pages"]
                        if 2 <= i < len(progress_order):
                            forge.release[progress_order[i]].set()
                code = cli.wait(timeout=10)
                stderr = cli.stderr.read().decode()
            finally:
                deadline.cancel()
        stdout = b"".join(lines)
    else:
        cli = subprocess.run(args, env=env, capture_output=True, timeout=15)
        stdout = cli.stdout
        result = [json.loads(line) for line in cli.stdout.splitlines()]
        code, stderr = cli.returncode, cli.stderr.decode()
    progress = [e for e in result if e["event"] == "discovery"]
    rows = [e["repo"] for e in result if e["event"] == "repo"]
    if case == "window":
        assert not forge.fixture_errors, forge.fixture_errors
        assert forge.peak == 8, forge.peak
        assert [(e["latest_page"], e["completed_pages"], e["discovered"], e["total"], e["pages"])
                for e in progress] == [(page, i, i+1, 13, 13) for i, page in enumerate(progress_order, 1)], progress
        assert rows == [f"org/r{n}" for n in range(1, 14)], rows
        assert code == 0 and not stderr, (code, stderr)
        assert Counter(int(parse_qs(urlsplit(url).query)["page"][0]) for url in forge.requests) == Counter(range(1, 14))
    elif case == "private-count":
        assert code == 0 and rows == ["org/r2"] and len(forge.requests) == 2, (code, rows, stderr)
    elif case == "rising-total":
        assert code and not rows and "2 unique repositories, fewer than the API-reported total of 3" in stderr, (code, rows, stderr)
    elif case == "cursor":
        assert code == 0 and rows == ["org/r1", "org/r2"], (code, stderr, rows)
        assert len(forge.requests) == 2 and forge.requests[1] == "/api/v3/repositories?since=token-a%2Cb", forge.requests
    elif case == "owner-last":
        assert code == 0 and rows == ["org/r1", "org/r2"], (code, stderr, rows)
        assert [urlsplit(path).path for path in forge.requests] == ["/api/v1/orgs/org/repos"] * 2
        assert [event["pages"] for event in progress] == [2, 2]
    else:
        expected = {"oversize": "API reported 100001 repository pages, exceeding the safety limit of 100000",
                    "duplicate": "repository discovery failed on page 2: repository discovery received a repeated page at page 2",
                    "short": "2 unique repositories, fewer than the API-reported total of 3",
                    "repeated": "repository discovery received a repeated page at page 2",
                    "broken": "repository discovery failed on page 2: Gitea repository search response did not report success"}[case]
        assert code and expected in stderr and not rows, (case, code, stderr, rows)
        assert len(forge.requests) == {"oversize": 1, "duplicate": 3, "short": 2, "repeated": 2, "broken": 2}[case]
    return (code, rows, progress, stdout, stderr)


with tempfile.TemporaryDirectory() as tmp, Forge(("127.0.0.1", 0), Handler) as forge:
    thread = threading.Thread(target=forge.serve_forever, daemon=True)
    thread.start()
    try:
        for case in ("window", "cursor", "owner-last", "oversize", "duplicate", "short", "repeated", "broken", "private-count", "rising-total"):
            actual = evaluate(Path(sys.argv[1]).resolve(), True, case, forge, Path(tmp))
            if reference := os.environ.get("GITBOX_REFERENCE_CLI"):
                expected = evaluate(Path(reference).resolve(), False, case, forge, Path(tmp))
                # Parallel failures can arrive in either order.
                if case == "duplicate":
                    assert actual[:2] == expected[:2]
                else:
                    assert actual == expected, (case, actual, expected)
    finally:
        forge.shutdown()
        thread.join()
