"""Compare collection discovery and MCP file reads with Gitbox's current main."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
from gitbox_mcp_protocol import Server, call

def git(repo, *args):
    subprocess.run(["git", "-C", repo, *args], check=True, stdout=subprocess.DEVNULL)

def run(binary, target, home):
    env = {**os.environ, "HOME": str(home), "XDG_CACHE_HOME": str(home / ".cache")}
    server = Server([binary, "mcp", "serve", target, "--profile", "full"], env)
    reports = []
    def query(name, **arguments):
        _, response = server.request(call(len(reports)+1,"tools/call",name=name,arguments=arguments))
        value=response["result"]
        reports.append(value)
        return value
    try:
        result=query("list_repositories")
        assert [row["name"] for row in result["structuredContent"]["repositories"]] == ["artifact:plans","backend"]
        _, result=server.request(call(800,"resources/read",uri="gitbox://catalog"))
        reports.append(result)
        assert "weight `1.25`" in result["result"]["contents"][0]["text"]
        result=query("list_files",repository="backend")
        rows=result["structuredContent"]["files"]
        assert [r["path"] for r in rows]==[".gitignore","GUIDE.md","new.txt","src/file name.rs"], rows
        assert rows[-1]["resource_uri"]=="gitbox://repository/backend/file/src/file%20name.rs"
        for extra in [{"limit":2},{"offset":2,"limit":1},{"prefix":"src","extension":".RS"},{"query":"MISSING"},{"offset":18446744073709551615}]:
            query("list_files",repository="backend",**extra)
        result=query("read_file",repository="backend",path="GUIDE.md")
        excerpt=result["structuredContent"]
        assert excerpt["redactions"]==2 and "pretendtest" not in excerpt["content"]
        assert excerpt["start_line"]==1 and excerpt["end_line"]==5
        result=query("read_file",repository="backend",path="src/file name.rs",start_line=2,end_line=3)
        assert result["structuredContent"]["content"]=="     2 | α\n     3 | β"
        assert query("list_files",repository="artifact:plans")["structuredContent"]["total"]==1
        for name in [".env","notes/ignored.txt","artifact.bin","absent","../outside", "disabled.txt"]:
            assert query("read_file",repository="backend",path=name)["isError"]
        for args in [{"limit":0},{"offset":-1},{"extension":"a/b"},{"query":True},{"prefix":"../files"},{"additional":5}]:
            assert query("list_files",repository="backend",**args)["isError"]
        for args in [{"start_line":400},{"end_line":401},{"start_line":0},{"start_line":3,"end_line":2}]:
            assert query("read_file",repository="backend",path="new.txt",**args)["isError"]
    finally:
        server.close()
    return reports

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary",type=Path)
    parser.add_argument("--reference",type=Path,default=os.getenv("GITBOX_REFERENCE_CLI"))
    args=parser.parse_args()
    with tempfile.TemporaryDirectory() as d:
        root=Path(d)
        repo=root/"code"/"demo"
        repo.mkdir(parents=True)
        git(repo,"init","-q")
        (repo/"notes").mkdir()
        (repo/"src").mkdir()
        (repo/".gitignore").write_text("notes/\n")
        (repo/"notes/ignored.txt").write_text("fixture\n")
        (repo/"GUIDE.md").write_text("Header\npassword=pretendtest\nitem ghp_pretendtestABCD\nmore\nend.\n")
        (repo/"src/file name.rs").write_bytes("a\r\nα\nβ\nδ".encode())
        (repo/".env").write_text("FIXTURE=synthetic\n")
        (repo/"artifact.bin").write_bytes(bytes(range(8)))
        (repo/"disabled.txt").write_text("excluded")
        git(repo,"add",".")
        git(repo,"-c","user.name=Tester","-c","user.email=fixture@example.invalid","commit","-qm","fixture")
        (repo/"new.txt").write_text("new")
        (root/"outside").write_text("outside")
        (repo/"linked").symlink_to(root/"outside")
        (root/"plans").mkdir()
        (root/"plans"/"plan.md").write_text("Plan")
        config=root/"collection.toml"
        config.write_text('version=1\nroots=["code"]\nexclude=["disabled.*"]\n[repositories.demo]\nalias="backend"\ntags=["server"]\nweight=1.25\n[artifacts.plans]\npath="plans"\n')
        result=run(args.binary.resolve(),config,root/"candidate-home")
        if args.reference:
            expected=run(args.reference.resolve(),config,root/"reference-home")
            for i,(a,b) in enumerate(zip(result,expected,strict=True)):
                assert a==b,(i,a,b)
        print(f"{len(result)} MCP repository/file responses verified.")
if __name__=="__main__":
    main()
