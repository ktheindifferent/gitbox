"""Check Gitbox memory discovery, expiry and persistence across Rust and RustV."""
import argparse
from contextlib import ExitStack
from hashlib import sha1
import json
import os
from pathlib import Path
from stat import S_IMODE
import subprocess
import tempfile

from gitbox_mcp_protocol import Server, call


def git(repo, *args):
    return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()


def verify(binary, reference, root):
    home = root / "home"
    repo = root / "sample"
    repo.mkdir()
    git(repo, "init", "-q")
    (repo / "README.md").write_text("A fixture repository.\n")
    git(repo, "add", ".")
    identity = ["-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid"]
    git(repo, *identity, "commit", "-qm", "first revision")
    head = git(repo, "rev-parse", "HEAD")
    env = {**os.environ, "HOME": str(home), "XDG_DATA_HOME": str(root / "data"),
           "XDG_CACHE_HOME": str(root / "cache"), "XDG_CONFIG_HOME": str(root / "config"),
           "XDG_STATE_HOME": str(root / "state"), "XDG_RUNTIME_DIR": str(root / "run")}
    with ExitStack() as cleanup:
        def start(program):
            server = Server([program, "mcp", "serve", repo, "--profile", "full"], env)
            cleanup.callback(server.close)
            return server
        candidate = start(binary)
        other = start(reference or binary)
        def query(server, tool, **args):
            _, response = server.request(call(1, "tools/call", name=tool, arguments=args))
            return response["result"]
        def compare(tool, **args):
            got = query(candidate, tool, **args)
            expected = query(other, tool, **args)
            assert got == expected, (tool, args, got, expected)
            return got

        listing = "list_project_memory"
        remember = "remember_project_fact"
        forget = "forget_project_fact"
        assert compare(listing)["structuredContent"]["entries"] == []
        for args in [{"fact": ""}, {"fact": "a\nb"}, {"fact": "ghp_pretendtestABCD"},
                     {"fact": "hello", "source_revision": "HEAD"}, {"fact": "x", "expires_unix_seconds": -1},
                     {"fact": "x", "id": "/"}, {"fact": "x", "confidence": "maybe"},
                     {"fact": "x", "citations": [{"repository": "sample", "path": ".env"}]}]:
            assert compare(remember, **args)["isError"], args
        fact = "Use the manifest for build metadata."
        result = query(candidate, remember, fact=fact, repository="sample", confidence="inferred",
                       source_revision="HEAD", citations=[{"repository": "sample", "path": "README.md", "line": 1}])
        assert not result["isError"], result
        record = result["structuredContent"]["entry"]
        ident = "memory:" + sha1(b"gitbox-project-memory\0sample\0" + fact.encode()).hexdigest()
        assert record["id"] == ident and record["recorded_head"] == head, record
        store = Path(result["structuredContent"]["path"])
        assert store.is_relative_to(root / "data") and S_IMODE(store.stat().st_mode) == 0o600
        assert json.loads(store.read_bytes())["entries"] == [record]
        assert compare(listing, repository="sample", query="Manifest")["structuredContent"]["entries"] == [
            {"entry": record, "stale": False}]
        modified = query(other, remember, id=ident, fact="Use the updated manifest.", repository="sample")
        assert modified["structuredContent"]["entry"]["created_unix_seconds"] == record["created_unix_seconds"]
        expired = query(other, remember, id="z", fact="A past release", expires_unix_seconds=1)
        assert not expired["isError"], expired
        assert len(compare(listing)["structuredContent"]["entries"]) == 1
        assert len(compare(listing, include_stale=True)["structuredContent"]["entries"]) == 2
        git(repo, *identity, "commit", "-q", "--allow-empty", "-m", "new head")
        assert compare(listing)["structuredContent"]["entries"] == []
        assert all(item["stale"] for item in compare(listing, include_stale=True)["structuredContent"]["entries"])
        assert not query(candidate, forget, id=ident)["isError"]
        assert compare(forget, id=ident)["isError"]
        assert not query(other, forget, id="z")["isError"]
        assert compare(listing, include_stale=True)["structuredContent"]["entries"] == []


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--reference", type=Path, default=os.getenv("GITBOX_REFERENCE_CLI"))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.binary.resolve(), args.reference.resolve() if args.reference else None, Path(tmp))
    print("Gitbox project memory passed cross-process create, update, read, stale and delete checks.")
