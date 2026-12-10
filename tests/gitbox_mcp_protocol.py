"""Exercise Gitbox's MCP stdio session over live pipes, optionally comparing upstream."""
import argparse
import json
import os
from pathlib import Path
import selectors
import subprocess
import tempfile
import time


class Server:
    def __init__(self, command, environment):
        self.proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.DEVNULL, env=environment)
        self.selector = selectors.DefaultSelector()
        self.selector.register(self.proc.stdout, selectors.EVENT_READ)
        self.buffer = bytearray()

    def write(self, frame):
        if not isinstance(frame, bytes):
            frame = json.dumps(frame).encode()
        self.proc.stdin.write(frame + b"\n")
        self.proc.stdin.flush()

    def read(self):
        deadline = time.monotonic() + 12
        while b"\n" not in self.buffer:
            assert self.selector.select(max(0, deadline-time.monotonic())), "timed out waiting for MCP output"
            block = os.read(self.proc.stdout.fileno(), 65536)
            assert block, f"premature EOF, exit={self.proc.poll()}"
            self.buffer.extend(block)
        line, _, self.buffer = self.buffer.partition(b"\n")
        return json.loads(line)

    def request(self, frame):
        self.write(frame)
        notifications = []
        while True:
            reply = self.read()
            if isinstance(reply, dict) and "method" in reply:
                notifications.append(reply)
            else:
                return notifications, reply

    def close(self):
        self.proc.stdin.close()
        try:
            assert self.proc.wait(timeout=10) == 0
        finally:
            if self.proc.poll() is None:
                self.proc.kill()
                self.proc.wait()
            self.proc.stdout.close()
            self.selector.close()


def call(ident, method, **params):
    return {"jsonrpc": "2.0", "id": ident, "method": method, "params": params}


def run(program, reference, fixture_driver=False):
    with tempfile.TemporaryDirectory() as temp:
        base = Path(temp)
        work = base / "workspace"
        repo = work / "fixture"
        repo.mkdir(parents=True)
        subprocess.run(["git", "init", "-q", repo], check=True)
        (repo / "snippet.txt").write_text("one line\n")
        subprocess.run(["git","-C",repo,"add","snippet.txt"],check=True)
        subprocess.run(["git","-C",repo,"-c","user.name=Fixture","-c","user.email=fixture@example.test",
                        "commit","-qm","fixture"], check=True)
        env = {**os.environ, "HOME": str(base / "home"), "GIT_CONFIG_NOSYSTEM": "1",
               "XDG_CACHE_HOME": str(base / "cache"), "XDG_CONFIG_HOME": str(base / "config")}
        (work / ".gitbox-mcp.toml").write_text("version = 1\nfreshness_interval_seconds = 1\n")
        servers = [Server([program, work] if fixture_driver else [program, "mcp", "serve", work],
                          {**env, "PATH": ""})]
        if reference:
            servers.append(Server([reference, "mcp", "serve", work], env))

        def exercise(frame, compare=True):
            output = [s.request(frame) for s in servers]
            if compare and len(output) > 1:
                assert output[0] == output[1], (frame,output)
            return output[0]

        try:
            for srv in servers:
                srv.write(b" \t   ")
                srv.write({"jsonrpc": "2.0", "method":"notifications/initialized"})
                srv.write([{"jsonrpc":"2.0", "method":"unrecognized-notification"}])
            _, response = exercise(call("opening", "initialize", protocolVersion="2024-11-05"))
            assert response["result"]["protocolVersion"] == "2024-11-05"
            assert response["result"]["serverInfo"]["name"] == "gitbox"
            assert exercise(call(42, "initialize"))[1]["result"]["protocolVersion"] == "2025-11-25"
            for invalid,expected_error in [(b'{"x":',-32700),([], -32600),(42,-32600),({"id":8},-32600),
                                           (call(3,"no/such/method"),-32601),
                                           (call(3,"logging/setLevel",level="wrong"),-32602),
                                           (call(3,"prompts/get"),-32602),(call(3,"resources/read"),-32602),
                                           (call(3,"resources/read",uri="gitbox://invalid"),-32602),
                                           (call(3,"tools/call"),-32602),
                                           (call(3,"resources/list",cursor="bad"),-32602)]:
                assert exercise(invalid)[1]["error"]["code"] == expected_error
            batch = [call(1,"ping"),{"method":"notifications/initialized"},False,call(None,"ping")]
            assert len(exercise(batch)[1]) == 3
            # Read a live frame larger than a terminal prompt limit and continue on the same pipe.
            assert exercise(call(9,"ping",padding="x"*100_000))[1]["result"] == {}
            defs = exercise(call(10,"prompts/list"))[1]["result"]["prompts"]
            assert len(defs) == 5
            for item in defs:
                args = {arg["name"]: ("fixture" if arg["name"] == "repository" else 'snow "雪"\t')
                        for arg in item["arguments"]}
                messages = exercise(call(11,"prompts/get",name=item["name"],arguments=args))[1]["result"]["messages"]
                assert messages[0]["role"] == "user" and messages[0]["content"]["text"]
            for name, args in [("unknown",{}),("understand_project", []),("trace_feature",{}),
                               ("review_worktree",{"repository":"unknown"}),
                               ("understand_project",{"question":"é"*513}),
                               ("understand_project",{"question":"ok","unrecognized":True})]:
                assert exercise(call(12,"prompts/get",name=name,arguments=args))[1]["error"]["code"] == -32602
            resources = [srv.request(call(13,"resources/list"))[1]["result"]["resources"] for srv in servers]
            assert any(item["uri"] == "gitbox://catalog" for item in resources[0])
            if len(resources)>1:
                for item in resources[0]:
                    assert item in resources[1], item
            catalog = exercise(call(14,"resources/read",uri="gitbox://catalog"),compare=not fixture_driver)[1]
            assert "fixture" in catalog["result"]["contents"][0]["text"]
            tools = [s.request(call(15,"tools/list"))[1]["result"]["tools"] for s in servers]
            assert any(tool["name"]=="list_repositories" for tool in tools[0])
            if len(tools)>1 and not fixture_driver:
                for tool in tools[0]:
                    assert tool in tools[1], tool["name"]
            # A cancelled string ID stays distinct from the numeric ID with the same spelling.
            for srv in servers:
                srv.write({"method":"notifications/cancelled","params":{"requestId":"16"}})
            assert exercise(call("16","tools/call",name="list_repositories"))[1]["error"]["code"] == -32800
            notes, reply = exercise(call(16,"tools/call",name="missing",_meta={"progressToken":"one"}))
            assert [n["method"] for n in notes]==["notifications/progress","notifications/message","notifications/progress"]
            assert reply["error"]=={"code":-32602,"message":"Unknown tool: missing"}
            exercise(call(17,"logging/setLevel",level="warning"))
            notes, reply = exercise(call(18,"tools/call",name="missing",_meta={"progressToken":0}))
            assert [n["method"] for n in notes]==["notifications/progress","notifications/progress"]
            assert reply["error"]["code"]==-32602
            if not fixture_driver:
                added = work / "added"
                added.mkdir()
                subprocess.run(["git", "init", "-q", added], check=True)
                time.sleep(1.1)
                for server in servers:
                    notes, listed = server.request(call(19, "resources/list"))
                    assert [n["method"] for n in notes] == ["notifications/resources/list_changed"],notes
                    assert any(r["uri"]=="gitbox://repository/added" for r in listed["result"]["resources"])
                    assert not server.request(call(20, "resources/list"))[0]
        finally:
            for srv in servers:
                srv.close()


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary",type=Path)
    parser.add_argument("--reference",type=Path,default=os.environ.get("GITBOX_REFERENCE_CLI"))
    args=parser.parse_args()
    run(args.binary.resolve(),args.reference.resolve() if args.reference else None)
    print("Gitbox MCP stdio handshake, framing, batch dispatch, prompts, catalog, cancellation, logging and progress passed.")
