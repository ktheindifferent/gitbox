"""Exercise the full context budget, citation delta, lifecycle hooks and persisted evidence."""
import argparse
import json
import os
from pathlib import Path
import tempfile

from gitbox_mcp_protocol import Server, call
from gitbox_mcp_ranking import fixture


def run(binary, workspace, home, sdk):
    env = {**os.environ, "HOME": str(home), "XDG_CACHE_HOME": str(home / "cache"),
           "XDG_RUNTIME_DIR": str(home / "run"), "XDG_DATA_HOME": str(home / "data")}
    if sdk:
        env.update(PATH="", RUSTV_SDK=str(sdk))
    server = Server([binary, "mcp", "serve", workspace, "--profile", "full"], env)
    def tool(name, **args):
        _, reply = server.request(call(1, "tools/call", name=name, arguments=args))
        return reply["result"]
    try:
        opts = dict(query="routing", repository="demo", session_id="s1", token_budget=1000)
        first = tool("get_context", **opts)
        assert not first["isError"], first
        saved = first["structuredContent"]
        assert len(json.dumps(first, separators=(",",":"), ensure_ascii=False).encode()) <= 4000
        assert saved["evidence"] and saved["evidence"][0]["path"] == "src/route.py", saved
        assert saved["budget_limited"] and 0 < saved["approximate_tokens"] <= 1000
        assert len(saved["context"]["id"]) == 24 and saved["context"]["id"].startswith("ctx_")
        assert first["content"][1]["type"] == "resource_link"
        ident = saved["context"]["id"]
        checked = tool("context_status", context_id=ident)["structuredContent"]["contexts"][0]
        assert checked["configuration_current"] and checked["stale_citations"] == 0, checked
        second = tool("get_context", **opts, context_id=ident)
        assert not second["isError"], second
        delivered = second["structuredContent"]["evidence"]
        for old in saved["evidence"]:
            assert all(new["path"] != old["path"] or new["start_line"] != old["start_line"] or
                       new["repository"] != old["repository"] for new in delivered), (old, delivered)
        assert tool("get_context", query="routing", session_id="other", context_id=ident)["isError"]
        assert tool("get_context", query="test", context_id="expired")["isError"]
        for budget in [999,50001]:
            assert tool("get_context", query="routing", token_budget=budget)["isError"]
        hooks = []
        for event, session in [("SessionStart","s1"),("PostCompact","s1"),("UserPromptSubmit","other"),
                               ("PostToolUse","s1"),("Stop","s1"),("SessionStart","new")]:
            reply = tool("lifecycle_context", event=event, session_id=session, cwd=str(workspace/"demo"),
                         tool_name="test", source="fixture")
            assert not reply["isError"], reply
            data = reply["structuredContent"]
            context = data["hookSpecificOutput"]["additionalContext"].replace(ident, "ID")
            if event=="SessionStart" and session=="s1":
                assert context.startswith("Gitbox resumed context ID")
            if event=="PostToolUse":
                assert data["invalidated"] and not data["refresh_scheduled"]
            hooks.append((event,context))
        history = [f"routing {i}" for i in range(21)]
        for query in [*history, history[-1]]:
            reply = tool("get_context", **{**opts, "query": query}, context_id=ident)
            assert not reply["isError"], reply
        status = tool("context_status", context_id=ident)["structuredContent"]["contexts"][0]
        assert status["queries"] == history[-20:], status["queries"]
        assert tool("close_context", context_id=ident)["structuredContent"]["closed"]==1
        def evidence(rows):
            return [(r["repository"], r["path"], r["start_line"], r["end_line"], r["content"]) for r in rows]
        return evidence(saved["evidence"]), evidence(delivered), hooks
    finally:
        server.close()


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary",type=Path)
    parser.add_argument("--reference",type=Path,default=os.environ.get("GITBOX_REFERENCE_CLI"))
    parser.add_argument("--sdk",type=Path,default=os.environ.get("RUSTV_SDK"))
    args=parser.parse_args()
    with tempfile.TemporaryDirectory() as temp:
        root=Path(temp)
        ws=root/"workspace"
        ws.mkdir()
        # Vary document lengths so context pagination compares uniquely scored hits.
        comments = [f"    # routing table {'request ' * (i + 1)}handler {i}\n" for i in range(30)]
        fixture(ws, "demo", {"src/route.py": "def routing():\n" + "".join(comments)})
        got=run(args.binary.resolve(),ws,root/"candidate",args.sdk.resolve() if args.sdk else None)
        if args.reference:
            expected=run(args.reference.resolve(),ws,root/"reference",None)
            assert got==expected,(got,expected)
    print("Context budgets, continuation, persisted citations and lifecycle events passed.")
