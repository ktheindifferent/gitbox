"""Read and verify context packs created by the released Rust implementation."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

from gitbox_mcp_protocol import Server, call


def verify(binary, reference, root):
    repo = root / "demo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", repo], check=True)
    source = repo / "README.md"
    source.write_text("# Gamma routing\nThe routing table selects a project.\n")
    subprocess.run(["git", "-C", repo, "add", "."], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                    "commit", "-qm", "fixture"], check=True)
    config = root / "collection.toml"
    config.write_text('version=1\nroots=["demo"]\n[repositories.demo]\nalias="api"\nweight=2\n')
    env = {**os.environ, "HOME": str(root), "XDG_CACHE_HOME": str(root / "cache"),
           "XDG_DATA_HOME": str(root / "data"), "XDG_RUNTIME_DIR": str(root / "run")}
    def serve(exe):
        return Server([exe, "mcp", "serve", config, "--profile", "full"], env)
    def query(server, tool, **args):
        _, response = server.request(call(1, "tools/call", name=tool, arguments=args))
        return response["result"]
    with_remote = reference is not None
    other = serve(reference) if with_remote else None
    candidate = serve(binary)
    try:
        def check(tool, **args):
            actual = query(candidate, tool, **args)
            if with_remote:
                expected = query(other, tool, **args)
                assert actual == expected, (tool, args, actual, expected)
            return actual
        for args in [{}, {"context_id": "missing"}, {"session_id": "demo", "verify": 1}]:
            assert check("context_status", **args)["isError"]
        assert check("close_context")["isError"]
        if with_remote:
            created = query(other, "get_context", query="routing", session_id="test", repository="api")
            assert not created["isError"], created
        else:
            identity = hashlib.sha1(b"gitbox-mcp-target-v1\0" + os.fsencode(config)).hexdigest()
            destination = root / "data/gitbox/mcp" / identity / "contexts.json"
            destination.parent.mkdir(parents=True, exist_ok=True)
            citation = {"repository":"api", "path":"README.md", "start_line":1, "end_line":1,
                        "content_sha1":hashlib.sha1(b"     1 | # Gamma routing").hexdigest(), "recorded_head":None}
            entry = {"id":"ctx_fixture", "session_id":"test", "workspace_identity":"previous",
                     "queries":["routing"], "citations":[citation], "created_unix_seconds":1,
                     "updated_unix_seconds":2, "expires_unix_seconds":int(time.time())+1000}
            destination.write_text(json.dumps({"version":1, "entries":[entry]}))
        selected = {"session_id": "test"}
        saved = check("context_status", **selected)["structuredContent"]["contexts"][0]
        assert saved["citation_count"] > 0 and saved["current_citations"] == saved["citation_count"], saved
        if with_remote:
            assert saved["configuration_current"]
        check("context_status", **selected, verify=False)
        source.write_text("Modified citation.\n")
        result = check("context_status", **selected)["structuredContent"]["contexts"][0]
        assert result["stale_citations"] > 0
        result = query(candidate, "close_context", **selected)
        assert result["structuredContent"]["closed"] == 1, result
        assert check("context_status", **selected)["isError"]
    finally:
        candidate.close()
        if other:
            other.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--reference", type=Path, default=os.environ.get("GITBOX_REFERENCE_CLI"))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.binary.resolve(), args.reference.resolve() if args.reference else None, Path(tmp))
    print("Gitbox MCP context persistence, citation freshness and close passed.")
