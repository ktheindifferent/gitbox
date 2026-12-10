"""Exercise the SDK timer and authenticated vault in a disposable home."""

import concurrent.futures
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time

binary = Path(sys.argv[1]).resolve()
with tempfile.TemporaryDirectory() as temp:
    work = Path(temp)
    env = {
        "HOME": temp,
        "PATH": "",
        "FIXTURE_TOKEN": "local-fixture",
        "XDG_DATA_HOME": str(work / "data"),
    }

    def cli(*args, data=None, code=0):
        result = subprocess.run(
            [binary, *args],
            env=env,
            cwd=work,
            input=data,
            text=True,
            capture_output=True,
            timeout=15,
        )
        assert result.returncode == code, (args, result)
        return result.stdout

    config = work / "custom folder/config"

    def cred(*args, **kwargs):
        return cli("credential", *args, "--config", config, **kwargs)

    assert cred("list") == ""
    assert "stored" in cred("store", "fixture.token", data="first fixture value\n")
    assert cred("get", "fixture.token") == "first fixture value\n"

    def store(n):
        cred("store", f"other.{n}", data=f"fixture {n}\n")

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(store, range(4)))
    assert cred("list").splitlines() == [
        "fixture.token",
        *(f"other.{n}" for n in range(4)),
    ]
    assert "deleted" in cred("delete", "other.1")
    assert "did not exist" in cred("delete", "other.1")
    assert cli("credential", "list") == ""
    folder = config.parent / "credentials.rustv"
    ciphertext = (folder / "entries").read_bytes()
    key = work / "data/rustv/vault/master.key"
    assert key.stat().st_mode & 0o077 == 0 and key.stat().st_size == 32
    assert (
        folder.stat().st_mode & 0o077 == 0
        and (folder / "entries").stat().st_mode & 0o077 == 0
    )
    assert b"fixture" not in ciphertext
    (folder / "entries").write_bytes(ciphertext[:-1] + bytes([ciphertext[-1] ^ 128]))
    cred("get", "fixture.token", code=1)
    cred("store", "test", data="test\n", code=1)
    (folder / "entries").write_bytes(ciphertext)
    assert cred("get", "fixture.token") == "first fixture value\n"

    assert cred("import") == "imported 0 credential(s)\n"
    env.update(GITHUB_TOKEN="github fixture", GITEA_TOKEN="gitea fixture", GITLAB_TOKEN="  ")
    assert cred("import") == "imported 2 credential(s)\n"
    env["GITHUB_TOKEN"] = "replacement"
    assert cred("import") == "imported 0 credential(s)\n"
    assert cred("get", "github.token") == "replacement\n"
    assert "gitlab.token" not in cred("list").splitlines()
    del env["GITHUB_TOKEN"], env["GITEA_TOKEN"], env["GITLAB_TOKEN"]
    assert cred("import", "--github-token-stdin", data="selected gh fixture\n").endswith("imported 0 credential(s)\n")
    assert cred("get", "github.token") == "selected gh fixture\n"

    ssh = work / "fixture keys"
    ssh.mkdir()
    private = ssh / "id_ed25519"
    public = ssh / "id_ed25519.pub"
    private.write_text("synthetic private fixture\n")
    public.write_text("synthetic public fixture\n")
    assert cred("import", "--ssh-key", private, "--ssh-key", public) == "imported 2 credential(s)\n"
    assert cred("get", "github.ssh.id_ed25519.private") == private.read_text() + "\n"
    assert cred("get", "github.ssh.id_ed25519.public") == public.read_text() + "\n"
    alias = ssh / "link"
    alias.symlink_to(private)
    cred("import", "--ssh-key", alias, code=1)
    assert "github.ssh.link.private" not in cred("list")

    # Independently encrypted fixture for upstream's AES-256-GCM/tab-escaped v1 format.
    legacy = config.parent / "credentials.enc"
    prefix = "v1:000102030405060708090a0b:"
    sealed = (
        "2b67b17aa69c9e47e320faeeb89c1604e0b9e351d0183e1afbceb9f16f0677ee6f72cf9fc49d4eeb"
        "18c50c85d4f5225e872114f828b38dae50fc4f77118d9099d04aa716a6b42c57777a1e82fb5d443396b1ec66c1f3a8"
    )
    key_line = bytes(range(32)).hex() + "\n"
    legacy.write_text(prefix + sealed)
    legacy.chmod(0o600)
    before = (folder / "entries").read_bytes()
    for wrong in (None, "00\n", "q" * 64 + "\n", "00" * 32 + "\n"):
        cred("import", "--legacy", data=wrong if wrong is not None else "", code=1)
        assert (folder / "entries").read_bytes() == before
    assert cred("import", "--legacy", data=key_line).endswith("imported 1 credential(s)\n")
    assert cred("get", "legacy\\name") == "unicode café\trow\nback\\slash\n"
    assert cred("get", "fixture.token") == "new value\n"
    before = (folder / "entries").read_bytes()
    assert cred("import", "--legacy", data=key_line).endswith("imported 0 credential(s)\n")
    assert (folder / "entries").read_bytes() == before
    assert legacy.read_text() == prefix + sealed
    for malformed in (
        prefix + sealed[:-2] + "00",
        "v9:00:00",
        prefix + "3163ba72a1cba775f933ee82c7881404e7dce5469f103a1218028bf16f101d735cce875b674105ce625670aeb85a",
    ):
        legacy.write_text(malformed)
        cred("import", "--legacy", data=key_line, code=1)
        assert (folder / "entries").read_bytes() == before
    assert b"new value" not in before and b"fixture" not in before
    assert cred("store", "trimmed", data="trailing Unicode whitespace  \u2002\n").endswith("stored trimmed\n")
    assert cred("get", "trimmed") == "trailing Unicode whitespace\n"
    assert cred("store", "empty", data="").endswith("stored empty\n")
    assert cred("get", "empty") == "\n"
    raw = subprocess.check_output([binary, "credential", "get", "legacy\\name", "--config", config], env=env)
    assert raw == "unicode café\trow\nback\\slash\r\n".encode()
    assert "not installed" in cli("service", "status", code=3)
    cli("service", "install", "output", "--parquet-shard", code=1)
    event = threading.Event()

    class Forge(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"[]")
            event.set()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Forge)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    state = work / "data/rustv/services/gitbox-sync"
    autostart = work / ".config/autostart/rustv-gitbox-sync.desktop"
    installed = work / 'Gitbox SDK "test" $100%=cli'
    try:
        os.link(binary, installed)
    except OSError:
        shutil.copy2(binary, installed)
    binary = installed
    try:
        autostart.parent.mkdir(parents=True)
        autostart.write_text("[Desktop Entry]\nType=Application\nName=User entry\n")
        cli("service", "install", "output", "--no-default-config", code=1)
        assert autostart.read_text().endswith("Name=User entry\n") and not (state / "schedule.json").exists()
        autostart.unlink()
        assert "installed" in cli(
            "service",
            "install",
            "output folder",
            "--no-default-config",
            "--provider",
            "github",
            "--api-url",
            f"http://127.0.0.1:{server.server_port}",
            "--dry-run",
            "--token-env",
            "FIXTURE_TOKEN",
        )
        assert "active (every 300 seconds)" in cli("service", "status")
        assert "started" in cli("service", "start")
        schedule = state / "schedule.json"
        entry = dict(line.split("=", 1) for line in autostart.read_text().splitlines() if "=" in line)
        assert entry["Type"] == "Application" and entry["X-RustV-Timer"] == "gitbox-sync"
        invocation = shlex.split(entry["Exec"])
        assert Path(invocation[0]).samefile(binary) and invocation[1:] == ["service", "start"]
        # End this isolated worker, restore its saved schedule and simulate a new desktop login.
        saved = state / "before-login"
        schedule.rename(saved)
        deadline = time.monotonic() + 5
        with (state / "worker.lock").open() as lease:
            while True:
                try:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    assert time.monotonic() < deadline, "test worker failed to exit"
                    time.sleep(0.05)
        saved.rename(schedule)
        assert "stopped" in cli("service", "status", code=3)
        gio = shutil.which("gio", path=os.defpath)
        if gio:
            subprocess.run([gio, "launch", autostart], env={**env, "XDG_RUNTIME_DIR": temp,
                           "DBUS_SESSION_BUS_ADDRESS": "unix:path=" + str(work / "unused-bus")},
                           cwd=work, check=True, capture_output=True, timeout=15)
        else:
            subprocess.run(invocation, env=env, cwd=work, check=True, capture_output=True, timeout=15)
        deadline = time.monotonic() + 5
        while not (state / "worker.lock").is_file() or "active" not in subprocess.run(
            [binary, "service", "status"], env=env, capture_output=True, text=True, timeout=5
        ).stdout:
            assert time.monotonic() < deadline, "desktop login did not resume the SDK scheduler"
            time.sleep(0.05)
        job = json.loads(schedule.read_text())
        assert (
            job["first"] == 60
            and job["interval"] == 300
            and "output folder" in job["args"]
        )
        # Shorten the first delay only in this private test installation.
        job["first"] = 1
        replacement = state / "pending"
        replacement.write_text(json.dumps(job))
        replacement.replace(schedule)
        assert event.wait(5), "timer failed to run sync against fixture"
        deadline = time.monotonic() + 5
        while not (state / "last-run").exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert (state / "last-run").read_text() == "exit status: 0"
    finally:
        cli("service", "remove")
        server.shutdown()
        server.server_close()
    assert "not installed" in cli("service", "status", code=3)
    assert not autostart.exists()
    assert not (state / "login-program").is_symlink()
    deadline = time.monotonic() + 5
    with (state / "worker.lock").open() as lease:
        while True:
            try:
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                assert time.monotonic() < deadline, "removed timer worker still running"
                time.sleep(0.05)
