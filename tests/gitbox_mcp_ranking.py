"""Compare native Gitbox global scoring, local semantic expansion and result ordering."""
import argparse
import math
import os
from pathlib import Path
import subprocess
import tempfile

from gitbox_mcp_protocol import Server, call


def fixture(root, name, files):
    repo = root / name
    repo.mkdir()
    subprocess.run(["git", "init", "-q", repo], check=True)
    for relative, content in files.items():
        dest = repo / relative
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(content)
    subprocess.run(["git", "-C", repo, "add", "."], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=Fixture", "-c",
                    "user.email=fixture@example.test", "commit", "-qm", "fixture"], check=True)


def run(binary, reference):
    with tempfile.TemporaryDirectory() as temporary:
        base = Path(temporary)
        workspace = base / "repos"
        workspace.mkdir()
        fixture(workspace, "repo", {
            "src/login.rs": "fn checkoutCart() {\n  // checkout checkout session credential identity cart\n}\n",
            "src/session.rs": "fn open_session() {\n  // checkout session credential identity authorization\n}\n",
            "docs/spec.md": "# Parser options\nUse the HTTPProxyClient to configure the environment.\n"
                            "# Error recovery\nThe retry handler returns a diagnostic.\n",
            "unrelated.txt": "volcano magma volcano geology\n",
            "oversize.txt": "overflowmarker " * 1100 + "\n",
            "readable.txt": "fallback overflowmarker\n",
            "secrets.json": '{"password":"synthetic hidden"}\n',
        })
        fixture(workspace, "other", {
            "src/session.txt": "session credential identity session session authorization\n",
            "src/other.txt": "commerce checkout shipping returns\n",
        })
        (workspace / ".gitbox-mcp.toml").write_text(
            'version = 1\n[repositories.repo]\ntags = ["backend"]\nweight = 1.25\n'
        )
        compare(binary, reference, base, workspace)
    with tempfile.TemporaryDirectory() as temporary:
        base = Path(temporary)
        workspace = base / "repos"
        workspace.mkdir()
        # Same path and score across repositories. Stable ties follow workspace
        # order even when files were discovered in a different order.
        for name in ("tie-z", "tie-a"):
            fixture(workspace, name, {"src/identical.txt": "identicalneedle\n"})
        compare(binary, reference, base, workspace, tied=True)


def compare(binary, reference, base, workspace, *, tied=False):
    servers = []
    for label, executable in (("candidate", binary), ("reference", reference)):
        if executable:
            env = {**os.environ, "HOME": str(base / label),
                   "XDG_CACHE_HOME": str(base / label / "cache"),
                   "XDG_DATA_HOME": str(base / label / "data"), "GIT_CONFIG_NOSYSTEM": "1"}
            if label == "candidate":
                env["PATH"] = ""
            servers.append(Server([executable, "mcp", "serve", workspace], env))
    ident = 0

    def search(**params):
        nonlocal ident
        ident += 1
        replies = [s.request(call(ident, "tools/call", name="search_code", arguments={
            "routing": "global", **params
        }))[1] for s in servers]
        outputs = [r["result"] for r in replies]
        if params["query"] == "the and 1900":
            assert all(item["isError"] for item in outputs), outputs
            return []
        assert all(item["isError"] is False for item in outputs), outputs
        payloads = [item["structuredContent"] for item in outputs]
        actual = payloads[0]
        if reference:
            expected = payloads[1]
            fields = ["repository","path","start_line","end_line","chunk_kind","symbol","redactions","content"]
            hits = lambda out: [[row[key] for key in fields] for row in out["results"]]
            assert hits(actual) == hits(expected), (params,hits(actual),hits(expected))
            for got,want in zip(actual["results"],expected["results"]):
                for key in ("score","lexical_score","semantic_score"):
                    assert math.isclose(got[key], want[key], abs_tol=0.000001), (params,key,got,want)
            expansions = lambda data: {e["term"]: e["confidence"] for e in data["semantic"]["learned_expansions"]}
            left, right = expansions(actual), expansions(expected)
            assert left == right, (params,left,right)
        assert all(r["path"]!="secrets.json" for r in actual["results"])
        assert actual["semantic"]["network_used"] is False
        return actual

    try:
        if tied:
            ties = search(query="identicalneedle", mode="lexical")["results"]
            assert [row["repository"] for row in ties] == ["tie-a", "tie-z"], ties
            assert ties[0]["score"] == ties[1]["score"]
            return
        lex = search(query="checkout", mode="lexical")
        assert lex["results"][0]["symbol"] == "checkoutCart", lex
        assert all(r["semantic_score"] == 0 for r in lex["results"])
        semantic = search(query="checkout", mode="semantic")
        assert any(e["term"] in {"session","credential","identity"}
                   for e in semantic["semantic"]["learned_expansions"]), semantic
        for params in [{"query":"HTTPProxyClient"}, {"query":"authentication"},
                       {"query":"checkout session", "repository":"other"},
                       {"query":"checkout","tags":["backend"]},
                       {"query":"retry diagnostic", "limit":1},
                       {"query":"volcano","mode":"lexical"},
                       {"query":"overflowmarker","mode":"lexical","limit":1},
                       {"query":"the and 1900","mode":"lexical"}]:
            search(**params)
    finally:
        for server in servers:
            server.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--reference", type=Path, default=os.environ.get("GITBOX_REFERENCE_CLI"))
    args = parser.parse_args()
    run(args.binary.resolve(), args.reference.resolve() if args.reference else None)
    print("Gitbox lexical, semantic, and hybrid rankings, score components, and learned expansions passed.")
