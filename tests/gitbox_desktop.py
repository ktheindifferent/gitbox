"""Drive the private SDK display through a Unix socket with a loopback forge."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import select
import shutil
import struct
from gitbox_rfb import Screen
import subprocess
import sys
import tempfile
import threading
import time

binary, sdk = (Path(p).resolve() for p in sys.argv[1:3])


class Forge(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(
            b'[{"full_name":"team/desktop-test","clone_url":"https://example.invalid/repo"}]'
        )
        listed.set()

    def log_message(self, *args):
        pass


with tempfile.TemporaryDirectory() as tmp, ThreadingHTTPServer(
    ("127.0.0.1", 0), Forge
) as server:
    root = Path(tmp)
    listed = threading.Event()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    env = {"PATH": "", "HOME": tmp, "RUSTV_SDK": str(sdk), "UI_TOKEN": "fixture"}
    config = root / ".config/gitbox/config"
    config.parent.mkdir(parents=True)
    config.write_text(
        f"[source fixture]\nprovider=github\napi_url=http://127.0.0.1:{server.server_port}\ntoken_env=UI_TOKEN\n"
    )
    session = root / "display session"
    stderr = root / "display.log"
    command = [binary, "desktop", "--session", session]
    if "--isolated" in sys.argv[3:]:
        # Preserve the installed loader path and the loopback fixture. Only the
        # SDK, disposable home and kernel interfaces exist in this filesystem.
        if not binary.is_relative_to(sdk):
            raise ValueError(
                "isolated desktop test requires the executable inside the installed SDK"
            )
        command = [
            shutil.which("bwrap"),
            "--die-with-parent",
            "--unshare-all",
            "--share-net",
            "--dev",
            "/dev",
            "--proc",
            "/proc",
            "--tmpfs",
            "/tmp",
            "--ro-bind",
            sdk,
            sdk,
            "--bind",
            root,
            root,
            "--chdir",
            root,
            "--",
            *command,
        ]
    with stderr.open("w") as log:
        gui = subprocess.Popen(
            command, env=env, stdout=subprocess.PIPE, stderr=log, text=True
        )
    try:
        assert select.select([gui.stdout], [], [], 20)[0], stderr.read_text()
        assert gui.stdout.readline().strip() == str(
            session / "display.sock"
        ), stderr.read_text()
        assert session.stat().st_mode & 0o077 == 0
        assert (session / "display.sock").stat().st_mode & 0o077 == 0
        display = Screen(session / "display.sock")
        try:
            assert (display.width, display.height) == (1040, 720)
            time.sleep(0.25)
            blank = display.region(14, 143, 380, 24)
            # Open the folder chooser and confirm the selected directory.
            # The top-level dialog changes pixels in the middle of the display.
            center = display.region(500, 518, 74, 17)
            display.click(987, 22)
            deadline = time.monotonic() + 5
            while display.region(500, 518, 74, 17) == center:
                assert time.monotonic() < deadline, "folder chooser did not open"
                time.sleep(0.1)
            display.click(548, 526)
            display.sock.sendall(struct.pack(">BBHH", 5, 0, 100, 620))
            deadline = time.monotonic() + 5
            while display.region(500, 518, 74, 17) != center:
                assert time.monotonic() < deadline, "folder chooser did not close"
                time.sleep(0.1)
            display.click(198, 104)
            assert listed.wait(8), "List button did not contact the fixture"
            deadline = time.monotonic() + 5
            while display.region(14, 143, 380, 24) == blank:
                assert time.monotonic() < deadline, "repository table did not update"
                time.sleep(0.1)
            display.click(969, 104)
            assert gui.wait(timeout=8) == 0, stderr.read_text()
        finally:
            display.close()
    finally:
        if gui.poll() is None:
            gui.kill()
            gui.wait()
        server.shutdown()
    assert not session.exists(), "session directory was not released"
