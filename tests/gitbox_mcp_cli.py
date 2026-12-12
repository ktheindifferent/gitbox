"""Exercise Gitbox MCP CLI argument handling, collection creation, logs and local daemon control."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("candidate", type=Path)
parser.add_argument("--reference", type=Path, default=os.getenv("GITBOX_REFERENCE_CLI"))
args = parser.parse_args()
candidate = args.candidate.resolve()
reference = args.reference.resolve() if args.reference else None


def run():
    with tempfile.TemporaryDirectory() as directory:
        home = Path(directory)
        env = {"HOME": str(home), "PATH": "", "XDG_CACHE_HOME": str(home / "cache")}
        target = home / "target"
        target.mkdir()

        def call(exe, *argv):
            proc = subprocess.run([exe, "mcp", *argv], env=env, capture_output=True, timeout=10)
            return proc.returncode, proc.stdout, proc.stderr

        def compare(*argv):
            got = call(candidate, *argv)
            if reference:
                assert got == call(reference, *argv), (argv, got, call(reference, *argv))
            return got

        assert compare("--help")[0] == 0
        assert compare("status", "--unknown", "-h")[0] == 0
        invalid = [
            (), ("--name", "bad/name"), ("--scope", "group"), ("--name",),
            ("--project",), ("--scope",), ("--profile",), ("--profile", "unsupported"),
            ("a", "b"), ("--invalid",), ("serve",), ("serve", "m", "--profile"),
            ("bridge", "m", "--profile", "bogus"), ("serve", "m", "context"),
            ("daemon",), ("hook", "a", "b"), ("init",), ("init", "--root"), ("init", "a", "b"),
            ("init", "-x"), ("watch", "m", "--interval", "0"), ("watch", "--interval", "3601", "m"),
            ("logs", "m", "--lines", "abc"), ("logs", "--lines"), ("logs", "m", "--lines", "10001"),
            ("eval", "m"), ("eval", "m", "q", "--limit", "21"), ("dashboard", "--html"),
            ("index", "m", "--json"), ("top", "m", "n"), ("status", "--force"), ("daemon-stop", "a", "b"),
        ]
        for argv in invalid:
            assert compare(*argv)[0] != 0

        collection = target / ".gitbox-mcp.toml"
        (target / "inside space").mkdir()
        (target / "repo-2").mkdir()
        for root_args in [[], ["--root", ".", "--root", "."],
                          ["--root", "inside space", "--root", "repo-2", "--root", "repo-2"]]:
            if reference:
                expected = call(reference, "init", target, *root_args)
                data = collection.read_bytes()
                collection.unlink()
            got = call(candidate, "init", target, *root_args)
            assert got[0] == 0 and b"0 repositories" in got[1], (root_args, got)
            if reference:
                assert got == expected and collection.read_bytes() == data, (root_args, got, expected)
            collection.chmod(0o640)
            assert compare("init", target)[0] != 0
            assert compare("init", target, "--force", *root_args)[0] == 0
            assert collection.stat().st_mode & 0o777 == 0o640
            collection.unlink()
        sink = home / "sink"
        sink.write_text("preserve")
        collection.symlink_to(sink)
        assert compare("init", "--force", target)[0] != 0
        assert sink.read_text() == "preserve"
        collection.unlink()
        assert compare("init", target, "--root", "absent")[0] != 0
        assert not collection.exists()

        key = hashlib.sha1(b"gitbox-mcp-target-v1\0" + bytes(target)).hexdigest()
        runtime = home / "cache/gitbox/mcp/runtime"
        runtime.mkdir(parents=True)
        sock = runtime / (key + ".sock")
        log = runtime / (key + ".log")
        pid = runtime / (key + ".pid")
        assert compare("logs", target)[0] != 0
        assert compare("daemon-stop", target)[0] != 0
        assert compare("daemon-status", target)[0] == 0
        pid.write_text("384\n")
        rc, out, _ = compare("daemon-status", "--json", target)
        assert rc == 0 and json.loads(out) == dict(running=False, socket=str(sock), pid=384, log=str(log))
        log.write_bytes(b"first\r\nsecond\nthird")
        assert compare("logs", target, "--lines", "2")[1] == b"second\nthird\n"

        follow = subprocess.Popen([candidate, "mcp", "logs", target, "--follow", "--lines", "1"],
                                  env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            import select
            assert select.select([follow.stdout], [], [], 10)[0]
            assert follow.stdout.readline() == b"third\n"
            with log.open("ab") as output:
                output.write(b" appended")
            assert select.select([follow.stdout], [], [], 10)[0]
            assert os.read(follow.stdout.fileno(), 9) == b" appended"
        finally:
            follow.terminate()
            follow.wait(timeout=10)

        # The responsive Unix socket checks the exact upstream daemon shutdown RPC.
        with socket.socket(socket.AF_UNIX) as server:
            server.bind(str(sock))
            server.listen()
            server.settimeout(10)
            assert compare("daemon-status", target)[1].startswith(b"Gitbox MCP daemon: running\n")
            for _ in range(2 if reference else 1):
                conn, _ = server.accept()
                conn.close()

            errors = []
            def stop_reply():
                try:
                    conn, _ = server.accept()
                    with conn, conn.makefile("rwb") as stream:
                        request = json.loads(stream.readline())
                        assert request == {"jsonrpc":"2.0", "id":1, "method":"gitbox/daemonShutdown"}, request
                        stream.write(b'{"jsonrpc":"2.0","id":1,"result":{"stopping":true}}\n')
                        stream.flush()
                    sock.unlink()
                except Exception as error:
                    errors.append(error)

            thread = threading.Thread(target=stop_reply)
            thread.start()
            stopped = call(candidate, "daemon-stop", target)
            thread.join(10)
            assert not thread.is_alive() and not errors, errors
            assert stopped == (0, b"Gitbox MCP daemon stopped.\n", b""), stopped
        print(f"Verified MCP help, {len(invalid)} argument errors, collection files, daemon status, shutdown and log following.")


if __name__ == "__main__":
    run()
