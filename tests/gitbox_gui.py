"""Exercise the standalone RustV desktop, SDK tray bus and reusable vault."""
import json
import os
from pathlib import Path
import select
import shutil
import socket
import subprocess
import sys
import tempfile
import time

from gitbox_rfb import Screen


def wait_until(check, message, timeout=8):
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() >= deadline:
            raise AssertionError(message)
        time.sleep(.08)


def main():
    binary, sdk = (Path(p).resolve() for p in sys.argv[1:3])
    with tempfile.TemporaryDirectory(prefix="rv-gui-") as temp:
        home = Path(temp)
        viewer = home / "gitbox-gtk"
        shutil.copy2(binary, viewer)
        fixture = home / "gitbox"
        fixture.write_text("#!" + sys.executable + "\n" + """
import json, os, sys, time
from pathlib import Path
home=Path(os.environ['HOME'])
args=sys.argv[1:]
with (home/'calls.jsonl').open('a') as out:
    print(json.dumps(args), file=out)
if args == ['--stream']:
    os.write(1, b'bad \\xff output\\nbefore\\x00after\\ncaf\\xc3\\xa9\\nnext line\\n')
elif args[:2] == ['credential', 'list']:
    print("github.token\\nssh.public")
elif args[:2] == ['credential', 'import']:
    print("imported 1 credential(s)")
elif args[0] == 'list':
    time.sleep(.4)
    print('{"event":"repo","repo":"team/fixture","status":"pulled","path":"/checkout"}')
    print('{"event":"summary","cloned":0,"pulled":1,"up_to_date":2,"skipped":3,"failed":0}')
    sys.stdout.flush()
    os.write(1,b'bad \\xff output\\nbefore\\x00after\\ncaf\\xc3\\xa9\\nnext line\\n')
""")
        fixture.chmod(0o700)
        env = {"HOME": temp, "PATH": "", "RUSTV_SDK": str(sdk), "XDG_RUNTIME_DIR": temp}
        tests = Path(__file__).resolve().parent
        compiler = sdk / "rustv1"
        if not compiler.exists():
            compiler = tests.parent / "build/rustv1"
        probe = home / "stream-probe"
        subprocess.run([compiler, "build", tests / "gitbox_gui_lines.rv", "-o", probe], check=True)
        actual = subprocess.check_output([probe, fixture], env=env).decode("utf-8")
        assert actual == "bad � output\nbefore�after\ncafé\nnext line\n", repr(actual)
        session = home / "display"
        snapshot = home / "snapshot.png"
        subprocess.run([viewer, "--snapshot", snapshot], env=env, check=True, timeout=10)
        assert snapshot.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
        # A process killed by the kernel can leave the old sockets behind.
        session.mkdir(mode=0o700)
        for name in ("bus.sock", "display.sock"):
            with socket.socket(socket.AF_UNIX) as stale:
                stale.bind(str(session / name))
        unexpected = session / "keep"
        unexpected.write_text("user data")
        rejected = subprocess.run([viewer, "--session", session], env=env, capture_output=True, timeout=8)
        assert rejected.returncode and unexpected.read_text() == "user data"
        unexpected.unlink()
        errors = home / "errors.log"
        with errors.open("w") as log:
            gui = subprocess.Popen([viewer, "--session", session], env=env, stdout=subprocess.PIPE, stderr=log, text=True)
        def calls():
            path = home / "calls.jsonl"
            return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
        def bus(face, method, *args, watcher=False):
            target = "org.kde.StatusNotifierWatcher" if watcher else "dev.gitbox.Gitbox"
            path = "/StatusNotifierWatcher" if watcher else "/StatusNotifierItem"
            return subprocess.check_output(["gdbus", "call", "--address", "unix:path=" + str(session/"bus.sock"),
                "--dest", target, "--object-path", path, "--method", face + "." + method, *args], text=True, timeout=5)
        def activate():
            return subprocess.check_output([viewer], env=env, text=True, timeout=6).strip()
        driver = None
        try:
            assert select.select([gui.stdout], [], [], 20)[0], errors.read_text()
            assert gui.stdout.readline().strip() == str(session/"display.sock"), errors.read_text()
            for child in (session, session/"bus.sock", session/"display.sock"):
                assert child.stat().st_mode & 0o077 == 0
            face = "org.kde.StatusNotifierItem"
            props = "org.freedesktop.DBus.Properties"
            assert "'ApplicationStatus'" in bus(props, "GetAll", face)
            assert "dev.gitbox.Gitbox/StatusNotifierItem" in bus(props, "Get", "org.kde.StatusNotifierWatcher", "RegisteredStatusNotifierItems", watcher=True)
            driver = Screen(session/"display.sock")
            region = lambda: driver.region(70, 143, 300, 27)
            initial = region()
            bus(face, "Activate", "0", "0")
            wait_until(lambda: region() != initial, "StatusNotifierItem.Activate did not show Gitbox")
            bus(face, "SecondaryActivate", "0", "0")
            wait_until(lambda: region() == initial, "SecondaryActivate did not hide Gitbox")
            assert activate() == str(session/"display.sock")
            wait_until(lambda: region() != initial, "process reactivation failed")
            bus(face, "Scroll", "1", "vertical")
            assert region() != initial
            # Main view buttons and list/summary updates after invalid bytes in child output.
            driver.click(257, 104)
            wait_until(lambda: ["list", "--json"] in calls(), "Refresh did not start its CLI child")
            driver.click(93, 104)
            wait_until(lambda: ["doctor"] in calls(), "Check did not run alongside Refresh")
            driver.click(602, 104)
            wait_until(lambda: calls().count(["credential","list"]) == 1, "Vault did not open")
            driver.click(345, 132)
            wait_until(lambda: ["credential","import"] in calls(), "Import Detected did not run")
            wait_until(lambda: calls().count(["credential","list"]) == 2, "Vault did not refresh after import")
            driver.click(678, 132)
            driver.click(602, 104)
            wait_until(lambda: calls().count(["credential","list"]) == 3, "Vault did not reopen")
            driver.click(678, 132)
            driver.click(253, 76)
            wait_until(lambda: ["service","install",temp] in calls(), "background service was not installed")
            driver.click(253, 76)
            wait_until(lambda: ["service","remove"] in calls(), "background service was not removed")
            driver.click(949, 104)
            wait_until(lambda: region() == initial, "main window did not hide on close")
            assert activate() == str(session/"display.sock")
            wait_until(lambda: region() != initial, "hidden window did not reopen")
            bus(face, "ContextMenu", "0", "0")
            wait_until(lambda: region() == initial, "ContextMenu did not toggle visibility")
            subprocess.run([viewer, "--quit"], env=env, check=True, timeout=5)
            assert gui.wait(timeout=10) == 0, errors.read_text()
            assert not session.exists(), "session sockets survived orderly exit"
        finally:
            if driver:
                driver.close()
            if gui.poll() is None:
                gui.kill()
                gui.wait()
    print("Standalone Gitbox window, SDK tray, activation, vault and service controls passed")


if __name__ == "__main__":
    main()
