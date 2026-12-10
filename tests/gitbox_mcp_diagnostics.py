"""Check diagnostic evidence, explicit index refresh and topology notifications."""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile

from gitbox_mcp_protocol import Server, call


def run(binary, reference, sdk):
    with tempfile.TemporaryDirectory() as temp:
        base = Path(temp)
        work = base / "repos"
        repo = work / "fixture"
        repo.mkdir(parents=True)
        subprocess.run(["git","init","-q",repo],check=True)
        (repo/"src").mkdir()
        (repo/"src/lib.rs").write_text("pub fn start() {}\n")
        (repo/"compile_commands.json").write_text('[{"file":"src/lib.rs","directory":"/workspace","command":"rustc src/lib.rs"}]\n')
        (repo/"Cargo.toml").write_text('[package]\nname="tester"\nversion="0.1.2"\n')
        subprocess.run(["git","-C",repo,"add","."],check=True)
        (work/".gitbox-mcp.toml").write_text("version=1\nfreshness_interval_seconds=3600\n")
        servers=[]
        for label,exe in (("candidate",binary),("reference",reference)):
            if not exe: continue
            env={**os.environ,"HOME":str(base/label),"XDG_DATA_HOME":str(base/label/"data"),
                 "XDG_CACHE_HOME":str(base/label/"cache"),"GIT_CONFIG_NOSYSTEM":"1"}
            if label=="candidate":
                env["PATH"]=""
                if sdk: env["RUSTV_SDK"]=str(sdk)
            servers.append(Server([exe,"mcp","serve",work],env))
        def tool(i,name,arguments,progress=False):
            meta={"_meta":{"progressToken":name}} if progress else {}
            return [srv.request(call(i,"tools/call",name=name,arguments=arguments,**meta)) for srv in servers]

        def diag(rows):
            values=[reply["result"]["structuredContent"] for notes,reply in rows]
            first=values[0]
            for got in values:
                assert got["target"]==str(work) and got["collection_file"]==str(work/".gitbox-mcp.toml")
                assert got["security"]=={"secret_redaction":True,"prompt_injection_scan":True,"retrieved_content_is_untrusted":True}
                assert got["hot_index"]["loaded"] and got["hot_index"]["verified"]
                assert got["semantic"]["engine"]=="local_distributional_v1"
                assert got["ingestion"]["exact_semantic_facts"]==1,got["ingestion"]
                assert got["context_packs"]["active"]==0
                assert got["index"]["chunks"]==got["semantic"]["documents"]
                for key in ("server_version","protocol_version","roots","security","semantic","graph","ingestion","warnings"):
                    assert got[key]==first[key],(key,got[key],first[key])
                for key in ("files","chunks","symbols","utf8_bytes","repositories","limits","skipped_budget","prompt_injection_files"):
                    assert got["index"][key]==first["index"][key],(key,got["index"],first["index"])
            return first
        try:
            initial=diag(tool(1,"diagnostics",{}))
            assert initial["cache"]["changed_or_new_files"]==3
            assert len(initial["warnings"])==1
            added=work/"second"
            added.mkdir();subprocess.run(["git","init","-q",added],check=True)
            (added/"source.py").write_text("def second(): pass\n")
            result=tool(2,"refresh_index",{"force":True},True)
            for notes,reply in result:
                assert not reply["result"]["isError"],reply
                row=reply["result"]["structuredContent"]
                assert row["rebuilt_files"]==4 and row["reused_files"]==0 and row["repositories"]==2,row
                assert sum(item["method"]=="notifications/resources/list_changed" for item in notes)==1,notes
                progress=[(item["params"]["progress"],item["params"]["message"]) for item in notes
                          if item["method"]=="notifications/progress"]
                assert progress[0]==(0,"Starting refresh_index") and progress[-1]==(100,"Finished refresh_index")
                assert {5,10,47.5,90,98}.issubset({p for p,_ in progress}),progress
            after=diag(tool(3,"diagnostics",{}))
            assert after["index"]["repositories"]==2 and after["warnings"]==[]
            for srv in servers:
                result=srv.request(call(4,"resources/list"))[1]["result"]
                assert any(r["uri"]=="gitbox://repository/second" for r in result["resources"])
            for notes,reply in tool(5,"refresh_index",{"force":"wrong"}):
                assert reply["result"]["isError"] and "force must be a boolean" in reply["result"]["content"][0]["text"]
                assert not any(item["method"]=="notifications/resources/list_changed" for item in notes)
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
    print("Gitbox MCP diagnostics, refresh, progress and topology checks passed.")
