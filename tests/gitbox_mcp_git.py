"""Compare Git status, history and repository maps over live Gitbox MCP sessions."""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile
from gitbox_mcp_protocol import Server, call


def git(root,*args, check=True):
    return subprocess.run(["git","-C",root,"-c","user.name=Fixture","-c","user.email=user@example.test",
                           *args],capture_output=True,text=True,check=check)


def run(binary, reference, sdk):
    with tempfile.TemporaryDirectory() as temp:
        base=Path(temp)
        work=base/"repos"
        repo=work/"fixture"
        repo.mkdir(parents=True)
        git(repo,"init","-q","-b","main")
        env={**os.environ,"HOME":str(base/"home"),"XDG_CACHE_HOME":str(base/"cache"),
             "XDG_DATA_HOME":str(base/"data"),"GIT_CONFIG_NOSYSTEM":"1"}
        candidate={**env,"PATH":""}
        if sdk: candidate["RUSTV_SDK"]=str(sdk)
        servers=[Server([binary,"mcp","serve",work],candidate)]
        if reference: servers.append(Server([reference,"mcp","serve",work],env))
        identifier=0
        def compare(method, **params):
            nonlocal identifier
            identifier+=1
            replies=[srv.request(call(identifier,method,**params))[1] for srv in servers]
            if len(replies)==2: assert replies[0]==replies[1],(method,params,replies)
            return replies[0].get("result",replies[0].get("error"))
        def tool(name,args):
            return compare("tools/call",name=name,arguments=args)
        def status():
            r=tool("git_status",{"repository":"fixture"})
            assert not r["isError"],r
            return r["structuredContent"]["repositories"][0]
        def history(**kwargs):
            result=tool("git_history",{"repository":"fixture",**kwargs})
            assert not result["isError"],result
            return result["structuredContent"]
        try:
            assert status()["branch"]=="No commits yet on main"
            (repo/"README.md").write_text("# Test\r\n")
            (repo/"src").mkdir()
            file=repo/"src/app.py"
            file.write_text("print('version one')\n")
            (repo/"weird [*].md").write_text("literal\n")
            git(repo,"add",".");git(repo,"commit","-qm","initial files")
            initial=git(repo,"rev-parse","HEAD").stdout.strip()
            file.write_text("print('version two')\n")
            git(repo,"add",".");git(repo,"commit","-qm","Add Behavior")
            (repo/"secrets.json").write_text('{"token":"synthetic"}\n')
            git(repo,"add",".");git(repo,"commit","-qm","private-only change")
            assert not status()["changes"]
            git(repo,"mv","README.md","read me.md")
            file.write_text("print('version three')\n")
            (repo/"one.txt").write_text("untracked\n")
            (repo/"untracked").mkdir();(repo/"untracked/a.txt").write_text("new dir\n")
            (repo/".env").write_text("fixture\n")
            s=status()
            assert s["changes"]==["R  README.md -> read me.md"," M src/app.py","?? one.txt"],s
            assert s["omitted_paths"]==2,s
            summary=tool("get_repository_map",{"repository":"fixture"})["structuredContent"]
            assert summary["repository"]=="fixture" and summary["git"]==s
            resource=compare("resources/read",uri="gitbox://repository/fixture")
            assert "Readable files" in resource["contents"][0]["text"]
            for name in ["read%20me.md","src/app.py","weird%20%5B%2A%5D.md"]:
                file_report=compare("resources/read",uri="gitbox://repository/fixture/file/"+name)
                assert file_report["contents"][0]["_meta"]["endLine"]==1
            compare("resources/templates/list")
            for suffix in ["%FF","%zz","fixture/file/../outside","fixture/file/.env","unknown/file/not-found"]:
                assert compare("resources/read",uri="gitbox://repository/"+suffix)["code"]==-32602
            records=history()
            assert [c["subject"] for c in records["commits"]]==["Add Behavior","initial files"]
            assert records["omitted_paths"]==1,records
            assert len(history(path="weird [*].md")["commits"])==1
            assert len(history(revision=initial)["commits"])==1
            assert len(history(path="src/app.py",query="behavior",limit=1)["commits"])==1
            for args in [{"revision":"-n"},{"path":"secrets.json"},{"path":"../escape"},{"limit":51}]:
                assert tool("git_history",{"repository":"fixture",**args})["isError"]
            def checked(name, **params):
                result=tool(name,{"repository":"fixture",**params})
                assert not result["isError"],result
                return result["structuredContent"]
            old=checked("git_show",revision=initial,path="src/app.py")
            assert old["content"]=="print('version one')" and old["patch"]
            assert checked("git_show",revision=initial)["content"].startswith("commit "+initial)
            text=checked("git_show",revision=initial,patch=True)["content"]
            assert "diff --git" in text and "weird [*].md" in text
            private=checked("git_show",patch=True)
            assert private["omitted_paths"]==1 and "synthetic" not in private["content"]
            assert "Fixture" in checked("git_blame",path="src/app.py")["blame"]
            assert len(checked("search_history",query="version two")["commits"])==1
            assert not checked("search_history",query="synthetic")["commits"]
            assert len(checked("search_history",revision=initial,path="weird [*].md",query="literal")["commits"])==1
            unstaged=checked("git_diff",context_lines=0)
            assert "+print('version three')" in unstaged["diff"] and unstaged["scope"]=="working"
            assert "README.md" in checked("git_diff",scope="staged")["diff"]
            comparison=checked("git_diff",scope="commit",base=initial)
            assert "+print('version two')" in comparison["diff"] and comparison["omitted_policy_paths"]==1
            assert checked("git_diff",path="weird [*].md")["diff"]==""
            for name,params in [("git_diff",{"scope":"commit"}),("git_diff",{"base":"HEAD"}),
                                ("git_diff",{"context_lines":21}),("git_blame",{"path":"src/app.py","end_line":401}),
                                ("git_show",{"path":"secrets.json"}),("git_show",{"path":"src"}),
                                ("git_show",{"patch":"yes"}),("search_history",{"query":"a","revision":"-bad"})]:
                assert tool(name,{"repository":"fixture",**params})["isError"]
            # Git reports the remote tracking name, ahead/behind counts and a detached HEAD.
            git(repo,"branch","base",initial);git(repo,"branch","--set-upstream-to","base","main")
            assert status()["branch"]=="main...base [ahead 2]"
            git(repo,"checkout","-q","--detach","HEAD")
            assert status()["branch"]=="HEAD (no branch)"
            # Ownership and co-change use committed history. Test suggestions also inspect untracked paths.
            (repo/"tests").mkdir()
            (repo/"tests/test_app.py").write_text("def test_app(): pass\n")
            (repo/"src/app_test.py").write_text("assert True\n")
            (repo/"tests/test_other.py").write_text("assert True\n")
            assert checked("repository_ownership")["owners"][0]["commits"]==2
            assert checked("repository_ownership",path="weird [*].md")["owners"][0]["commits"]==1
            assert not checked("repository_ownership",path="absent")["owners"]
            co=checked("cochange_analysis",path="src/app.py")
            assert co["analyzed_commits"]==2 and any(c["path"]=="README.md" for c in co["companions"])
            assert not checked("cochange_analysis",path="unknown")["companions"]
            reco=checked("recommend_tests",paths=["secrets.json","src/app.py","src/app.py"])
            assert reco["changed_paths"]==["src/app.py"] and reco["recommendations"][0]["path"]=="src/app_test.py"
            assert not reco["executed"]
            assert checked("recommend_tests",base=initial)["changed_paths"]==["src/app.py"]
            file.write_text("print('third')\nprint('fourth')\n")
            git(repo,"add","src/app.py","tests/test_app.py")
            git(repo,"-c","user.name=Second Author","commit","-qm","add app and test")
            owners=checked("repository_ownership",path="src/app.py")["owners"]
            assert {item["author"] for item in owners}=={"Fixture","Second Author"}
            assert checked("cochange_analysis",path="src/app.py",commit_limit=1)["analyzed_commits"]==1
            for name,params in [("repository_ownership",{"commit_limit":5001}),("repository_ownership",{"path":"secrets.json"}),
                                ("cochange_analysis",{"path":"secrets.json"}),("cochange_analysis",{"path":"file","limit":201}),
                                ("recommend_tests",{"paths":["one"],"base":"HEAD"}),("recommend_tests",{"paths":"file"}),
                                ("recommend_tests",{"paths":[1]}),("recommend_tests",{"paths":[]})]:
                assert tool(name,{"repository":"fixture",**params})["isError"]
        finally:
            for server in servers: server.close()


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary",type=Path)
    parser.add_argument("--reference",type=Path,default=os.environ.get("GITBOX_REFERENCE_CLI"))
    parser.add_argument("--sdk",type=Path,default=os.environ.get("RUSTV_SDK"))
    args=parser.parse_args()
    run(args.binary.resolve(),args.reference.resolve() if args.reference else None,
        args.sdk.resolve() if args.sdk else None)
    print("Gitbox MCP status, history, show, blame, diff, historical string search, ownership, co-change, test recommendations, repository maps and file resources passed.")
