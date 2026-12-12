"""Compare local version discovery over Git tags, manifests and linked worktrees."""
import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import subprocess
import tempfile

from gitbox_mcp_protocol import Server, call


def run(binary, reference, sdk, root):
    folder = root / "collection"
    repo = folder / "demo"
    artifact = root / "plans"
    repo.mkdir(parents=True)
    artifact.mkdir()
    def git(*args):
        return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()
    git("init", "-q", "-b", "main")
    (repo / "Cargo.toml").write_text('[package]\nname="demo"\nversion="0.4.2"\n')
    (repo / "package.json").write_text('{"name":"ui","version":"2.0.0"}')
    (repo / "pyproject.toml").write_text('[project]\nname="probe"\nversion="1"\n')
    (repo / "go.mod").write_text("module example.invalid/probe\n")
    (repo / "composer.json").symlink_to(artifact / "outside")
    (artifact / "outside").write_text('{"name":"outside"}')
    git("add", ".")
    author = ["-c","user.name=Fixture","-c","user.email=test@example.invalid"]
    git(*author, "commit", "-qm", "first")
    git("tag", "light")
    git(*author, "tag", "-am", "stable release", "release")
    tree = root / "linked"
    git("worktree", "add", "-q", "-b", "topic", tree)
    target = root / "collection.toml"
    target.write_text('version=1\nroots=["collection"]\n[artifacts.plans]\npath="plans"\n')
    env = {**os.environ, "HOME": str(root / "home"), "XDG_CACHE_HOME": str(root / "cache"),
           "XDG_DATA_HOME": str(root / "data")}
    with ExitStack() as cleanup:
        def server(executable, candidate):
            environment = env.copy()
            if candidate and sdk:
                environment.update(RUSTV_SDK=str(sdk), PATH="")
            instance = Server([executable, "mcp", "serve", target, "--profile", "full"], environment)
            cleanup.callback(instance.close)
            return instance
        servers = [server(binary, True)]
        if reference:
            servers.append(server(reference, False))
        def versions(**arguments):
            replies = []
            for instance in servers:
                _, reply = instance.request(call(1, "tools/call", name="repository_versions", arguments=arguments))
                replies.append(reply["result"])
            if len(replies) == 2:
                assert replies[0] == replies[1], (replies, arguments)
            return replies[0]
        report = versions()["structuredContent"]
        rows = report["repositories"]
        assert [r["repository"] for r in rows] == ["artifact:plans", "demo", "demo@topic"], report
        assert rows[1]["head"] == git("rev-parse", "HEAD") and rows[1]["clean"]
        assert rows[1]["tags_at_head"] == ["light","release"] and rows[1]["describe"] == "release", rows
        assert rows[2]["worktree"] == {"linked":True, "main":str(repo), "branch":"topic"}
        assert [r["path"] for r in rows[1]["manifest_versions"]] == ["Cargo.toml","package.json","pyproject.toml","go.mod"]
        (repo / "new.txt").write_text("untracked\n")
        dirty = versions(repository="demo")["structuredContent"]["repositories"][0]
        assert not dirty["clean"] and dirty["describe"] == "release-dirty"
        assert versions(limit=0)["isError"] and versions(repository="unknown")["isError"]
        assert len(versions(limit=1)["structuredContent"]["repositories"]) == 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--reference", type=Path, default=os.environ.get("GITBOX_REFERENCE_CLI"))
    parser.add_argument("--sdk", type=Path, default=os.environ.get("RUSTV_SDK"))
    args=parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        run(args.binary.resolve(), args.reference.resolve() if args.reference else None,
            args.sdk.resolve() if args.sdk else None, Path(tmp))
    print("Gitbox version discovery passed for clean, dirty and linked checkouts and artifact manifests.")
