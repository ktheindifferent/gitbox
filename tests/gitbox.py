"""Black-box checks. Git and zstd are independent fixture tools, never on the port's PATH."""
import csv
import io
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

binary = Path(sys.argv[1]).resolve()
with tempfile.TemporaryDirectory() as tmp:
    work = Path(tmp)
    repo = work / "repo"
    repo.mkdir()
    env = dict(os.environ, PATH="", HOME=str(work), XDG_CONFIG_HOME=str(work/"xdg"))

    def run(*args, ok=True):
        return subprocess.run([binary, *args], env=env, cwd=work, capture_output=True,
                              text=True, check=ok)

    def git(*args):
        return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()

    config = work/"xdg/gitbox/config"
    assert run("config", "path").stdout == f"{config}\n"
    assert run("config", "init").stdout == f"{config}\ncreated config\n"
    template = config.read_bytes()
    assert b"[source github]" in template
    if upstream := os.environ.get("GITBOX_REFERENCE_CLI"):
        reference_config = work / "reference-config"
        subprocess.run([upstream, "config", "init", "--config", reference_config], env=env, check=True, capture_output=True)
        assert reference_config.read_bytes() == template
        assert subprocess.check_output([upstream, "donate"], env=env, text=True) == run("donate").stdout
    interactive=work/"interactive"
    answers="\n"*24
    init_args=["init","--config",interactive]
    actual=subprocess.run([binary,*init_args],env=env,input=answers,text=True,capture_output=True,check=True)
    created=interactive.read_bytes()
    if upstream := os.environ.get("GITBOX_REFERENCE_CLI"):
        interactive.unlink()
        reference=subprocess.run([upstream,*init_args],env=env,input=answers,text=True,capture_output=True,check=True)
        assert reference.stdout==actual.stdout and interactive.read_bytes()==created
    kept=subprocess.run([binary,*init_args],env=env,input="n\n",text=True,capture_output=True,check=True)
    assert "left existing config unchanged" in kept.stdout and interactive.read_bytes()==created
    config.write_text("preserve\n")
    assert run("config", "init").stdout.endswith("config already exists\n")
    assert config.read_text() == "preserve\n"
    env["GITBOX_DONATE_URL"] = "  https://example.org/  "
    assert run("donate").stdout.endswith("https://example.org/\n")

    git("init", "-q")
    (repo/"src").mkdir()
    (repo/"src/script").write_bytes(b"committed\n")
    (repo/"src/script").chmod(0o755)
    (repo/"src/link").symlink_to("../README")
    (repo/"escape").symlink_to("../elsewhere")
    (repo/"README").write_text("hello\n")
    (repo/"Cargo.lock").write_text("lock")
    (repo/"binary").write_bytes(b"bad\x00")
    (repo/"src/app.min.js").write_text("minified")
    git("add", ".")
    git("-c", "user.name=test", "-c", "user.email=test@example.org", "commit", "-qm", "fixture")
    commit = git("rev-parse", "HEAD")
    git("gc", "--quiet")
    (repo/"src/script").write_text("uncommitted")
    (repo/"untracked").write_text("exclude")
    archive = work/"exports/snapshot.tar.zst"
    def snapshot(*options):
        return run("snapshot", repo, archive, "owner/repo", *options)
    expected = ["README", "src/link", "src/script"]
    for args in [("--compress",), ()]:
        result = snapshot(*args)
        paths = expected if args else sorted(expected + ["Cargo.lock", "binary", "src/app.min.js"])
        row = next(csv.reader([result.stdout]))
        assert row == [commit,str(len(paths)),str(7-len(paths)),str(25 if args else 41)], row
        raw = subprocess.check_output(["zstd", "-qdc", archive])
        if oracle := os.environ.get("GITBOX_REFERENCE_ARCHIVE"):
            reference_file = work / "reference.tar.zst"
            reference_stats = subprocess.check_output([oracle, repo, reference_file, "owner/repo", *args], text=True)
            assert reference_stats == result.stdout
            assert subprocess.check_output(["zstd", "-qdc", reference_file]) == raw
        with tarfile.open(fileobj=io.BytesIO(raw)) as tar:
            assert tar.getnames() == ["owner/repo/"+p for p in paths]
            assert all(m.mtime == m.uid == m.gid == 0 for m in tar.getmembers())
            assert tar.getmember("owner/repo/src/script").mode == 0o755
            assert tar.extractfile("owner/repo/src/script").read() == b"committed\n"
            assert tar.getmember("owner/repo/src/link").linkname == "../README"
        saved = archive.read_bytes()
        snapshot(*args)
        assert archive.read_bytes() == saved
    assert run("snapshot", repo, archive, "../bad", ok=False).returncode == 1
    assert archive.read_bytes() == saved
    (repo/"C:invalid").write_text("")
    git("add", "C:invalid")
    git("-c","user.name=test","-c","user.email=test@example.org","commit","-qm","bad path")
    assert run("snapshot",repo,archive,"",ok=False).returncode == 1
    assert list(archive.parent.iterdir()) == [archive] and archive.read_bytes() == saved
