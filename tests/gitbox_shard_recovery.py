"""Recover interrupted immutable shard rewrites via the public Gitbox sync CLI."""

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

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from gitbox_parity import forge, snapshot, stable_index_stderr


def git(root, *args):
    return subprocess.check_output(
        ["git", "-C", root, *args], stderr=subprocess.PIPE
    ).strip()


def sidecar(part):
    return part.with_name(f".{part.name}.manifest.json")


def interrupted_state(parts, replacements, phase):
    # Reproduce the directory structure, schema and write ordering in
    # parquet_shard.rs::execute_rewrite_plan / finish_rewrite_transaction.
    tx = parts / ".gitbox-shard-rewrite-12345-1-0"
    staged = tx / "new"
    retired = tx / "old"
    staged.mkdir(parents=True)
    retired.mkdir()
    old = parts / "part-00000.parquet"
    new = staged / "part-00001.parquet"
    journal = {
        "schema_version": "gitbox.parquet-shard-rewrite.v1",
        "phase": phase,
        "old_parts": [old.name],
        "new_parts": [new.name],
    }
    (tx / "journal.json").write_text(json.dumps(journal, sort_keys=True, indent=2))
    shutil.copy2(replacements / new.name, new)
    shutil.copy2(replacements / sidecar(new).name, sidecar(new))
    if phase == "ready":
        # Both verified replacement files are already visible. The old part
        # was renamed to the retirement directory immediately before its sidecar.
        os.link(sidecar(new), parts / sidecar(new).name)
        os.link(new, parts / new.name)
        old.rename(retired / old.name)
    return tx


program = Path(sys.argv[1]).resolve()
reference = os.getenv("GITBOX_REFERENCE_CLI")
programs = [("rustv", program)]
if reference:
    programs.insert(0, ("upstream", Path(reference).resolve()))

with tempfile.TemporaryDirectory() as temp, ExitStack() as stack:
    root = Path(temp)
    source = root / "repository"
    mirror = root / "mirror"
    parts = mirror / ".gitbox/parquet-shards"
    loose = mirror / ".gitbox/parquet/ktheindifferent/gitbox.parquet"
    source.mkdir()
    git(source, "init", "-q", "-b", "main")
    git(source, "config", "user.name", "Test")
    git(source, "config", "user.email", "test@example.test")
    (source / "main.rs").write_text("one\n")
    git(source, "add", "main.rs")
    git(source, "commit", "-qm", "first")
    remote = root / "fixture.git"
    git(root, "clone", "--bare", "-q", source, remote)
    server = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), forge(root)))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    stack.callback(thread.join)
    stack.callback(server.shutdown)

    def sync(candidate, shard=True, cache=None):
        name, binary = candidate
        cmd = [
            binary,
            "sync",
            mirror,
            "--no-default-config",
            "--https",
            "--api-url",
            f"http://127.0.0.1:{server.server_port}",
            "--token-env",
            "PARITY_TOKEN",
            "--parquet",
            "--json",
        ]
        if shard:
            cmd.append("--parquet-shard")
        env = {
            "HOME": str(root),
            "PATH": os.defpath if name == "upstream" else "",
            "GIT_CONFIG_NOSYSTEM": "1",
            "NO_PROXY": "127.0.0.1",
            "PARITY_TOKEN": "fixture",
        }
        if cache:
            env["XDG_CACHE_HOME"] = str(cache)
        proc = subprocess.run(cmd, env=env, capture_output=True, timeout=120)
        assert proc.returncode == 0, (name, proc.stdout, proc.stderr)
        summary = json.loads(proc.stdout.splitlines()[-1])
        assert summary["event"] == "summary" and summary["failed"] == 0, summary
        return proc.stdout, proc.stderr, summary

    # Use real exports and manifests for both commits. An uninterrupted run
    # provides the expected bytes, without depending on Arrow's writer details.
    producer = programs[0]
    sync(producer)
    old = parts / "part-00000.parquet"
    assert old.is_file() and sidecar(old).is_file()
    (source / "main.rs").write_text("two\n")
    git(source, "commit", "-qam", "second")
    git(source, "push", "-q", remote, "main")
    commit = git(source, "rev-parse", "HEAD").decode()
    sync(producer, shard=False)
    assert loose.is_file() and sidecar(loose).is_file() and old.is_file()
    before = root / "old-part-and-new-input"
    shutil.copytree(mirror, before, symlinks=True)
    sync(producer)
    new = parts / "part-00001.parquet"
    assert new.is_file() and not old.exists() and not loose.exists()
    assert pq.read_table(new, columns=["commit_id"]).column(0).to_pylist() == [commit]
    expected = snapshot(mirror / ".gitbox")
    replacements = root / "completed-shards"
    shutil.copytree(parts, replacements)

    for phase in ("preparing", "ready"):
        traces = []
        for candidate in programs:
            shutil.rmtree(mirror)
            shutil.copytree(before, mirror, symlinks=True)
            tx = interrupted_state(parts, replacements, phase)
            cache = root / f"cache-{phase}-{candidate[0]}"
            output, errors, recovery = sync(candidate, cache=cache)
            assert recovery["parquet_inputs_removed"] == 1, recovery
            # The preparing transaction rolls back and the loose row must be
            # repacked. The ready transaction already published it durably.
            rewrites = 1 if phase == "preparing" else 0
            assert recovery["parquet_parts_rewritten"] == rewrites, recovery
            assert recovery["parquet_rows_superseded"] == rewrites, recovery
            assert (
                not tx.exists() and not loose.exists() and not sidecar(loose).exists()
            )
            assert snapshot(mirror / ".gitbox") == expected, (candidate, phase)
            # A repeat run cannot republish or rewrite the already verified part.
            stamps = [
                (p.stat().st_ino, p.stat().st_mtime_ns) for p in (new, sidecar(new))
            ]
            repeated, repeat_errors, again = sync(candidate, cache=cache)
            assert (
                again["parquet_inputs_removed"] == again["parquet_shards_written"] == 0
            )
            assert stamps == [
                (p.stat().st_ino, p.stat().st_mtime_ns) for p in (new, sidecar(new))
            ]
            assert snapshot(mirror / ".gitbox") == expected
            traces.append((output, stable_index_stderr(errors), repeated, stable_index_stderr(repeat_errors)))
        assert all(trace == traces[0] for trace in traces), (phase, traces)
