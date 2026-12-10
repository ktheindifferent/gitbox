"""Compare account discovery against local forge fixtures, without installed CLI tools."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from concurrent.futures import ThreadPoolExecutor
from email.utils import formatdate
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
from urllib.parse import urlsplit, parse_qs
import tempfile
import time

binary = Path(sys.argv[1]).resolve()
requests = []
scenario = "pages"
provider = "github"


class Forge(BaseHTTPRequestHandler):
    def do_GET(self):
        requests.append((self.path, self.headers.get("Authorization"), self.headers.get("Private-Token")))
        page = parse_qs(urlsplit(self.path).query)["page"][0]
        name_key, clone_key, ssh_key = ("path_with_namespace", "http_url_to_repo", "ssh_url_to_repo") if provider == "gitlab" else ("full_name", "clone_url", "ssh_url")
        first = {name_key: "team/one", clone_key: "https://host/one", ssh_key: "git@host:one"}
        other = {name_key: "team/two", clone_key: "https://host/two"}
        body = [first, {name_key: "team/archive", "archived": True}] if page == "1" else [first, other]
        self.send_response(200)
        if scenario == "cross":
            self.send_header("Link", '<http://127.0.0.1:1/unused>; rel="next"')
        elif scenario == "scope":
            self.send_header("Link", '</outside/next?page=2>; rel="next"')
        elif scenario == "loop":
            self.send_header("Link", f'<{self.path}>; rel="next"')
        elif scenario == "invalid":
            body = [{"id": 1}]
        elif scenario in {"total", "inflated"}:
            self.send_header("X-Total-Count", "3" if scenario == "total" else "4")
        elif scenario == "overfull":
            body = [first] * 101 if page == "1" else [other]
        elif page == "1":
            self.send_header("Link", f'<{self.path.replace("&page=1", "&page=2")}&cursor=a,b>; rel="next"')
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def log_message(self, *args):
        pass


with tempfile.TemporaryDirectory() as tmp, ThreadingHTTPServer(("127.0.0.1", 0), Forge) as server:
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_port}/forge"
    env = {"PATH": "", "HOME": tmp, "EXAMPLE_TOKEN": "fixture", "NO_PROXY": "127.0.0.1"}
    for provider in ["github", "gitea", "gitlab"]:
        flags = ["list", "--no-default-config", "--api-url", base, "--token-env", "EXAMPLE_TOKEN", "--provider", provider, "--json"]
        for scenario in ["pages", "total", "overfull", "cross", "scope", "loop", "invalid"]:
            requests.clear()
            result = subprocess.run([binary, *flags], env=env, capture_output=True, text=True, timeout=10)
            if scenario in {"pages", "total", "overfull"}:
                assert result.returncode == 0, result.stderr
                rows = json.loads(result.stdout)
                assert [(row["full_name"], row["preferred_url"]) for row in rows] == [("team/one", "git@host:one"), ("team/two", "https://host/two")]
                assert len(requests) == 2
                for _, auth, private in requests:
                    assert (auth, private) == {"github": ("Bearer fixture", None), "gitea": ("token fixture", None), "gitlab": (None, "fixture")}[provider]
                if upstream := os.environ.get("GITBOX_REFERENCE_CLI"):
                    reference = subprocess.check_output([upstream, *flags], env={**env, "PATH": os.defpath}, text=True)
                    assert reference == result.stdout, (reference, result.stdout)
            else:
                assert result.returncode and result.stdout == "" and len(requests) == 1, result
    scenario = "inflated"
    requests.clear()
    repeated = subprocess.run([binary, *flags], env=env, capture_output=True)
    assert repeated.returncode == 1 and b"repeated page at page 3" in repeated.stderr
    assert len(requests) == 3
    for token in ("bad\tvalue", "bad\n", "bad\x7f"):
        requests.clear()
        bad = subprocess.run([binary, *flags], env={**env, "EXAMPLE_TOKEN": token}, capture_output=True)
        assert bad.returncode == 1 and not requests and b"invalid control character" in bad.stderr, bad
    provider, scenario = "github", "pages"
    doctor=["doctor","--no-default-config","--api-url",base,"--token-env","EXAMPLE_TOKEN"]
    requests.clear()
    check=subprocess.run([binary,*doctor],env=env,capture_output=True,text=True)
    assert check.returncode==0 and "parsed 2 repository record(s)" in check.stdout and len(requests)==1
    requests.clear()
    check=subprocess.run([binary,*doctor],env={**env,"EXAMPLE_TOKEN":""},capture_output=True,text=True)
    assert check.returncode==1 and "fail token" in check.stdout and not requests
    scenario = "invalid"
    for exe in [binary] + ([os.environ["GITBOX_REFERENCE_CLI"]] if os.getenv("GITBOX_REFERENCE_CLI") else []):
        tested = subprocess.run([exe,*doctor],env={**env,"PATH": os.defpath if exe != binary else ""},capture_output=True,text=True)
        assert tested.returncode and "fail API response: API response contained 1 repository record(s), but 0 could be parsed" in tested.stdout, tested
    scenario = "pages"
    config=Path(tmp)/"sources"
    config.write_text(f"[source personal]\nprovider=github\napi_url={base}\ntoken_env=EXAMPLE_TOKEN\nhttps=true\n")
    command=["list","--config",config,"--json"]
    actual=subprocess.check_output([binary,*command],env=env,text=True)
    assert [(r["source"],r["preferred_url"]) for r in json.loads(actual)]==[("personal","https://host/one"),("personal","https://host/two")]
    if upstream := os.environ.get("GITBOX_REFERENCE_CLI"):
        assert actual==subprocess.check_output([upstream,*command],env={**env,"PATH":os.defpath},text=True)
    template = config.read_text()
    for name in ["'TOKEN#single'", '"TOKEN#double"', r"TOKEN\#plain", '"TOKEN雪#quoted"']:
        config.write_text(template.replace("token_env=EXAMPLE_TOKEN", f"token_env={name} # ignored"))
        for exe in [binary] + ([os.environ["GITBOX_REFERENCE_CLI"]] if os.getenv("GITBOX_REFERENCE_CLI") else []):
            tested = subprocess.run([exe,*command], env={**env,name:"fixture","PATH":os.defpath if exe!=binary else ""},capture_output=True)
            assert tested.returncode == 0 and json.loads(tested.stdout)[0]["full_name"] == "team/one", tested
    config.write_text(template)
    config.write_text(config.read_text()+"include_repo=t*\nexclude_repo=team/one\n")
    output=json.loads(subprocess.check_output([binary,*command],env=env,text=True))
    assert [row["full_name"] for row in output]==["team/two"]
    config.write_text(config.read_text()+config.read_text())
    assert subprocess.run([binary,*command],env=env,capture_output=True).returncode
    server.shutdown()


def exercise_retries(executable, provider, statuses, after, min_gap, owner_probe, home):
    calls = []

    class RetryForge(BaseHTTPRequestHandler):
        def do_GET(self):
            status = statuses[min(len(calls), len(statuses) - 1)]
            calls.append((self.path, time.monotonic(), self.headers))
            if status is None:
                # Drop the first request before sending a status line.
                self.close_connection = True
                return
            self.send_response(status)
            if after == "future date":
                self.send_header("Retry-After", formatdate(time.time() + 4, usegmt=True))
            elif after is not None:
                self.send_header("Retry-After", after)
            if status == 403:
                self.send_header("X-RateLimit-Remaining", "0")
                self.send_header("X-RateLimit-Reset", str(int(time.time()) + 900))
            if status == 302:
                self.send_header("Location", "/unexpected-redirect")
            self.end_headers()
            self.wfile.write(b"[]" if status == 200 else b"error\xff" if status >= 400 else b"redirect")

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), RetryForge) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        site = f"http://127.0.0.1:{server.server_port}"
        if owner_probe:
            args = ["sync", provider, "--external", "--owner", "team", site, Path(home)/"mirror", "--dry-run", "--json"]
        else:
            args = ["list", "--no-default-config", "--provider", provider, "--api-url", site, "--token-env", "TEST_TOKEN", "--json"]
        env = {
            "PATH": "" if executable == binary else os.defpath,
            "HOME": home, "NO_PROXY": "127.0.0.1", "TEST_TOKEN": "fixture",
        }
        try:
            run = subprocess.run([executable, *args], env=env, capture_output=True, timeout=15)
        finally:
            server.shutdown()
            worker.join()
    assert len(calls) == len(statuses), (statuses, calls, run)
    assert run.returncode == (0 if statuses[-1] == 200 else 1), (statuses, run)
    if run.returncode:
        assert str(statuses[-1]).encode() in run.stderr, run
    for first, second in zip(calls, calls[1:]):
        if first[0] == second[0]:
            assert second[1] - first[1] >= min_gap, (statuses, calls)
    for _, _, headers in calls:
        assert headers.get("X-GitHub-Api-Version") == ("2022-11-28" if provider == "github" else None)
        if provider == "github":
            assert headers["User-Agent"] == "gitbox"
    if owner_probe and len(calls) == 2:
        assert "/orgs/team/" in calls[0][0] and "/users/team/" in calls[1][0], calls
    return run.returncode, run.stdout


with tempfile.TemporaryDirectory() as home, ThreadPoolExecutor(max_workers=6) as pool:
    cases = [
        ("github", [429, 200], "future date", 2.8, False),
        ("gitlab", [429, 200], "0", 1.8, False),
        ("gitea", [503, 200], "invalid", 1.8, False),
        ("github", [403, 200], "90", 1.8, False),
        ("gitlab", [None, 200], None, 1.8, False),
        ("gitea", [302], None, 0, False),
        ("gitlab", [503] * 4, None, 1.8, False),
        ("github", [503], "90", 0, True),
        ("github", [404, 200], None, 0, True),
    ]
    for_port = [pool.submit(exercise_retries, binary, *case, home) for case in cases]
    if upstream := os.getenv("GITBOX_REFERENCE_CLI"):
        for_reference = [pool.submit(exercise_retries, Path(upstream).resolve(), *case, home) for case in cases]
        for port, reference in zip(for_port, for_reference):
            assert port.result() == reference.result()
    else:
        for result in for_port:
            result.result()
