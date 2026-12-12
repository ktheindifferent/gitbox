"""Verify ref-to-ref and staged change reports use the correct revisions."""
import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import subprocess
import tempfile
from gitbox_mcp_protocol import Server,call


def compare(binary,reference,root):
    repo=root/"sample";repo.mkdir()
    def git(*args):
        return subprocess.check_output(["git","-C",repo,*args],text=True).strip()
    git("init","-q","-b","main")
    author=["-c","user.name=Tester","-c","user.email=fixture@example.invalid"]
    file=repo/"métier.py"
    file.write_text("def render():\n    return 1\n");git("add",".");git(*author,"commit","-qm","initial")
    base=git("rev-parse","HEAD")
    file.write_text("def render():\n    return 2\n\ndef export():\n    return render()\n")
    git("add",".");git(*author,"commit","-qm","extend");head=git("rev-parse","HEAD")
    file.write_text("def staged():\n    return 17\n");git("add",".")
    file.write_text("def working():\n    return -1\n")
    with ExitStack() as cleanup:
        servers=[]
        for i,program in enumerate([binary,reference] if reference else [binary]):
            env={**os.environ,"HOME":str(root/f"home-{i}"),"XDG_CACHE_HOME":str(root/f"cache-{i}"),
                 "XDG_DATA_HOME":str(root/f"data-{i}")}
            srv=Server([program,"mcp","serve",repo,"--profile","full"],env)
            cleanup.callback(srv.close);servers.append(srv)
        def query(tool,**args):
            results=[srv.request(call(1,"tools/call",name=tool,arguments=args))[1]["result"] for srv in servers]
            assert all(r==results[0] for r in results),(tool,results)
            return results[0]
        args={"repository":"sample","base":base,"head":head}
        committed=query("compare_refs",**args)["structuredContent"]
        assert committed["changed_paths"]==[file.name] and {s["name"] for s in committed["changed_symbols"]}=={"render","export"},committed
        for scope,new in [("staged","staged"),("working","working")]:
            report=query("changed_symbols",repository="sample",scope=scope)["structuredContent"]
            assert new in {s["name"] for s in report["changed_symbols"]},report
        for tool in ["change_context","version_impact"]:
            report=query(tool,**args)
            assert not report["isError"],report
        assert query("compare_refs",**{**args,"base":"-bad"})["isError"]
        assert query("changed_symbols",repository="sample",base=base)["isError"]


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary",type=Path)
    parser.add_argument("--reference",type=Path,default=os.environ.get("GITBOX_REFERENCE_CLI"))
    args=parser.parse_args()
    with tempfile.TemporaryDirectory() as d:
        compare(args.binary.resolve(),args.reference.resolve() if args.reference else None,Path(d))
    print("Working, staged and historical symbol changes, comparisons and version impact passed.")
