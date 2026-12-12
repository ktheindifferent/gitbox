"""Check that prune enumerates the entire mirror before changing any checkout."""
from contextlib import ExitStack
from http.server import ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from gitbox_parity import forge


def check(program, home, api, *, rustv):
    mirror = home / "mirror"
    mirror.mkdir(parents=True)

    def checkout(name, *, worktree=False):
        path = mirror / name
        path.mkdir(parents=True)
        if worktree:
            (path / ".git").write_text("gitdir: /unused\n")
        else:
            (path / ".git").mkdir()
        (path / "sentinel").write_text("keep")
        return path

    def sync(*options, success=True):
        result = subprocess.run(
            [program, "sync", mirror, "--no-default-config", "--api-url", api,
             "--token-env", "PARITY_TOKEN", "--https", "--prune-local",
             "--include-repo", "unmatched", "--json", *options],
            env=dict(HOME=str(home), PATH="" if rustv else os.defpath,
                     PARITY_TOKEN="fixture", NO_PROXY="127.0.0.1"),
            capture_output=True, timeout=30)
        assert (result.returncode == 0) == success, result
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        events = [e for e in rows if e["event"] == "prune" and "repo" in e]
        for event in events:
            assert Path(event["path"]) == mirror / event["repo"]
        return [(e["repo"], e["status"]) for e in events]

    keep = [checkout("ktheindifferent/gitbox"), checkout(".GitBox/cache"),
            checkout(".Git/hidden"), checkout("group/.gitbox-clone-tmp.partial")]
    outside = checkout("../outside")
    (mirror / "linked").symlink_to(outside, target_is_directory=True)
    keep.append(outside)
    if rustv:
        # An interrupted quarantine belongs to recovery, never to a new scan.
        keep.append(checkout("group/.gitbox-prune-old/checkout"))

    names = ["a/worktree", "group/sub/雪", "z/first"]
    candidates = [checkout(name, worktree=name == "a/worktree") for name in reversed(names)]
    checkout("z/first/nested")
    result = []
    for flags, status in [((), "candidate"), (("--confirm-prune", "--dry-run"), "would_prune")]:
        events = sync(*flags)
        assert events == [(n, status) for n in names], events
        result.append(events)

    # One malformed directory invalidates the entire inventory.
    broken = mirror / "zz" / "broken"
    broken.mkdir(parents=True)
    (broken / ".git").symlink_to(outside / ".git")
    assert not sync("--confirm-prune", success=False)
    shutil.rmtree(broken.parent)
    deep = mirror.joinpath(*(["sub"] * 128))
    deep.mkdir(parents=True)
    assert not sync("--confirm-prune", success=False)
    shutil.rmtree(mirror / "sub")
    bad = os.fsencode(mirror) + b"/\xff"
    os.mkdir(bad)
    assert not sync("--confirm-prune", success=False)
    os.rmdir(bad)
    if rustv:
        # A backslash is legal on Linux, but cannot be a portable Gitbox
        # path component. Validate every candidate before the first removal.
        invalid = checkout(r"zz/bad\name")
        assert not sync("--confirm-prune", success=False)
        shutil.rmtree(invalid.parent)
    for repo in candidates:
        assert (repo / "sentinel").read_text() == "keep"

    removed = sync("--confirm-prune")
    assert removed == [(n, "pruned") for n in names], removed
    assert not any(p.exists() for p in candidates)
    assert not sync("--confirm-prune")
    for repo in keep:
        assert (repo / "sentinel").read_text() == "keep"
    assert (mirror / "linked").is_symlink()
    return [*result, removed]


with tempfile.TemporaryDirectory() as temp, ExitStack() as stack:
    root = Path(temp)
    server = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), forge(root)))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    stack.callback(thread.join)
    stack.callback(server.shutdown)
    api = f"http://127.0.0.1:{server.server_port}"
    actual = check(Path(sys.argv[1]).resolve(), root / "rustv", api, rustv=True)
    if reference := os.environ.get("GITBOX_REFERENCE_CLI"):
        assert check(reference, root / "rust", api, rustv=False) == actual

print("Prune inventory, protected checkouts, scan failures and quarantine passed.")
