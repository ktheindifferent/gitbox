"""Compare the public discovery surfaces of the Rust and RustV MCP servers."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import tempfile
from gitbox_mcp_protocol import Server, call

METHODS = ("tools/list", "prompts/list", "resources/list", "resources/templates/list")


def surface(binary, reference, root):
    repo=root/"demo"
    repo.mkdir()
    subprocess.run(["git","init","-q",repo],check=True)
    (repo/"Cargo.toml").write_text('[package]\nname="demo"\nversion="1.0"\n')
    (repo/"api.proto").write_text('syntax = "proto3";\nmessage Widget { string name = 1; }\n')
    subprocess.run(["git","-C",repo,"add","."],check=True)
    for profile in ["full","context","review","history"]:
        with ExitStack() as cleanup:
            servers=[]
            for pos,program in enumerate([binary,reference] if reference else [binary]):
                env={**os.environ, "HOME":str(root/f"home-{pos}"),
                     "XDG_CACHE_HOME":str(root/f"cache-{pos}"), "XDG_DATA_HOME":str(root/f"data-{pos}")}
                srv=Server([program,"mcp","serve",repo,"--profile",profile],env)
                cleanup.callback(srv.close)
                servers.append(srv)
            def request(method,**kwargs):
                results=[srv.request(call(4,method,**kwargs))[1]["result"] for srv in servers]
                if len(results)==2:
                    assert results[0]==results[1],(profile,method,kwargs,results)
                return results[0]
            for method in METHODS:
                result=request(method)
                if method=="tools/list" and profile=="full":
                    assert len({t["name"] for t in result["tools"]})==41
            if profile=="full":
                graph=request("resources/read",uri="gitbox://graph")
                assert "Widget" in graph["contents"][0]["text"]
                reports=[]
                for srv in servers:
                    listing=srv.request(call(1,"tools/call",name="list_repositories",arguments={}))[1]["result"]
                    assert listing["structuredContent"]["indexed"]
                    reports.append((listing["content"],listing["structuredContent"]["repositories"]))
                assert all(r==reports[0] for r in reports),reports


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary",type=Path)
    parser.add_argument("--reference",type=Path,default=os.environ.get("GITBOX_REFERENCE_CLI"))
    opts=parser.parse_args()
    with tempfile.TemporaryDirectory() as d:
        surface(opts.binary.resolve(),opts.reference.resolve() if opts.reference else None,Path(d))
    print("All 41 full-profile tools, tool profiles, prompts, resources, graph and indexed catalog passed.")
