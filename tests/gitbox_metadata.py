"""Exercise public inventory and metadata selection against loopback forge APIs."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
from urllib.parse import urlsplit

binary = Path(sys.argv[1]).resolve()
requests = []
nested_group_path = "/forge/api/v4/groups/group%2Fsubgroup/projects"
nested_user_path = nested_group_path.replace("/groups/", "/users/")
nested_fallback = False
nested_link = ""

class Forge(BaseHTTPRequestHandler):
    def do_GET(self):
        path = urlsplit(self.path).path
        requests.append((self.path, self.headers.get("Authorization"), self.headers.get("PRIVATE-TOKEN")))
        code = 200
        rows = [{"full_name": "group/tool", "path_with_namespace": "group/tool", "id": 2,
                 "private": False, "visibility": "public", "default_branch": "main",
                 "clone_url": base + "/public.git", "http_url_to_repo": base + "/public.git"}]
        private = {**rows[0], "full_name":"group/private", "path_with_namespace":"group/private",
                   "private":True,"visibility":"private"}
        link = ""
        if path.upper() in (nested_group_path.upper(), nested_user_path.upper()):
            if nested_fallback and path == nested_group_path:
                body, code = {}, 404
            else:
                second = "id_after=1" in self.path
                name = "group/subgroup/" + ("second" if second else "first")
                body = [{"path_with_namespace": name, "visibility": "public", "id": 2 if second else 1,
                         "archived": False, "default_branch": "main", "http_url_to_repo": base + "/" + name + ".git"}]
                if not second:
                    link = nested_link
        elif path.endswith("/orgs/group/repos") or path.endswith("/groups/group/projects"):
            body, code = {}, 404
        elif path.endswith("/repos/search"):
            body = {"ok": True, "data": rows+[private]}
        elif path.endswith(("/repositories","/projects","/users/group/repos","/user/repos")):
            body = rows + [private]
        elif path.endswith("/languages"):
            body = {"Rust":404,"C":1}
        elif path.endswith("/contributors"):
            body = [{"id":1},{"id":2}]
        elif path.endswith(("/repos/group/tool","/projects/2","/repos/group/private")):
            body = {"private":False, "visibility":"public","fork":False,"stargazers_count":7,
                    "stars_count":7,"star_count":7, "license":{"spdx_id":"MIT"}, "licenses":["MIT"]}
        else:
            body, code = {}, 404
        self.send_response(code)
        if link:
            self.send_header("Link", f'<{link}>; rel="next"')
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def log_message(self,*args):
        pass

with tempfile.TemporaryDirectory() as tmp, ThreadingHTTPServer(("127.0.0.1", 0), Forge) as server:
    threading.Thread(target=server.serve_forever,daemon=True).start()
    base = f"http://127.0.0.1:{server.server_port}"
    env = {"PATH":"","HOME":tmp,"NO_PROXY":"127.0.0.1","LOCAL_TOKEN":"fixture"}
    def run(program,args,env=env):
        return subprocess.run([program,*args],capture_output=True,text=True,env=env,timeout=30)

    for provider in ("github","gitlab","gitea"):
        for scope in [["--all"], ["--owner","group"]]:
            requests.clear()
            args=["sync",provider,"--external",*scope,base,Path(tmp)/"mirror","--dry-run","--json"]
            result=run(binary,args)
            assert result.returncode==0,result.stderr
            events=[json.loads(line) for line in result.stdout.splitlines()]
            assert [e["repo"] for e in events if e["event"]=="repo"]==["group/tool"], events
            assert all(auth is None and token is None for _,auth,token in requests)
            if scope[0]=="--owner":
                assert len(requests)==2,requests

        account=["list","--provider",provider,"--api-url",base,"--token-env","LOCAL_TOKEN",
                 "--no-default-config","--include-repo","tool","--json"]
        filters=["--fork","false","--min-stars","5","--language","Rust","--license","MIT"]
        if provider!="gitea":
            filters+=["--min-contributors","2"]
        result=run(binary,account+filters)
        assert result.returncode==0,result.stderr
        assert [r["full_name"] for r in json.loads(result.stdout)]==["group/tool"]
        if reference:=os.getenv("GITBOX_REFERENCE_CLI"):
            ref=run(reference,account+filters,env={**env,"PATH":os.defpath})
            assert ref.returncode==0 and ref.stdout==result.stdout,(ref.stderr,ref.stdout,result.stdout)
        assert json.loads(run(binary,account+["--min-stars","8"]).stdout)==[]
        assert json.loads(run(binary,account+["--language","Kotlin"]).stdout)==[]
        assert run(binary,account+["--fork","no","--fork","yes"]).returncode
        if provider=="gitea":
            assert run(binary,account+["--min-contributors","1"]).returncode
    nested = ["sync", "gitlab", "--external", "--owner", "group/subgroup", base + "/forge",
              Path(tmp) / "nested", "--dry-run", "--json"]
    query = "?visibility=public&archived=false"
    keyset = "&pagination=keyset&order_by=id&sort=asc&per_page=100"
    grouped = nested_group_path + query + "&include_subgroups=true&with_shared=false" + keyset
    first_user = nested_user_path + query + keyset
    for nested_fallback in (False, True):
        for absolute in (False, True):
            endpoint = nested_user_path if nested_fallback else nested_group_path
            next_path = endpoint + "?id_after=1&pagination=keyset"
            if absolute:
                next_path = next_path.replace("%2F", "%2f")
            nested_link = (base if absolute else "") + next_path
            initial_paths = [grouped, first_user] if nested_fallback else [grouped]
            expected = [(path, None, None) for path in [*initial_paths, next_path]]
            requests.clear()
            result = run(binary, nested)
            assert result.returncode == 0, result.stderr
            events = [json.loads(line) for line in result.stdout.splitlines()]
            inventory = [event["repo"] for event in events if event["event"] == "repo"]
            assert inventory == ["group/subgroup/first", "group/subgroup/second"], inventory
            assert requests == expected, requests
            if reference := os.getenv("GITBOX_REFERENCE_CLI"):
                requests.clear()
                ref = run(reference, nested, env={**env, "PATH": os.defpath})
                assert (ref.returncode, ref.stdout, ref.stderr) == (0, result.stdout, result.stderr), (ref, result)
                assert requests == expected, requests

    nested_fallback = False
    nested_link = "?id_after=1"
    requests.clear()
    assert run(binary, nested).returncode == 0
    assert [r[0] for r in requests] == [grouped, nested_group_path + nested_link]

    # A keyset response can change the query but cannot switch the configured origin or endpoint.
    for nested_link in [
        base.replace("127.0.0.1", "localhost") + nested_group_path + "?id_after=1",
        nested_group_path.replace("group%2Fsubgroup", "group%2Fother") + "?id_after=1",
        nested_user_path + "?id_after=1", nested_group_path.replace("%2F", "%252F") + "?id_after=1",
        nested_group_path + "?id_after=1#fragment", "/outside?id_after=1",
    ]:
        requests.clear()
        assert run(binary, nested).returncode != 0
        assert [r[0] for r in requests] == [grouped]

    for owner in ("group//name", "group/../name", "group/./name", "/group", "group/", "group/a%2Fb",
                  "group/back\\slash", ".."):
        requests.clear()
        invalid = [owner if arg == "group/subgroup" else arg for arg in nested]
        assert run(binary, invalid).returncode != 0
        assert not requests, (owner, requests)
    server.shutdown()
