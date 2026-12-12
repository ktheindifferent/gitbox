"""Compare Gitbox's nested Parquet format against an independent reader and upstream."""
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

binary = Path(sys.argv[1]).resolve()
with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    repo, target = root / "repo", root / "dataset.parquet"
    repo.mkdir()
    def git(*args):
        return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()
    def run(*args, check=True):
        return subprocess.run([binary, *args], env={"PATH": ""}, text=True, capture_output=True, check=check)
    git("init", "-q")
    (repo/"main.rs").write_text("fn main() {}\n")
    (repo/"bad.txt").write_bytes(b"\xff")
    (repo/"vendor").mkdir()
    (repo/"vendor/list.json").write_text("{}")
    (repo/"link").symlink_to("main.rs")
    git("add", ".")
    git("-c", "user.email=gitbox@example.test", "-c", "user.name=Gitbox", "commit", "-qm", "dataset")
    commit = git("rev-parse", "HEAD")
    (repo/"main.rs").write_text("uncommitted")
    metadata = root/"metadata.json"
    metadata.write_text('{"id":7,"items":[{"API_TOKEN":"redacted","safe":true}]}')
    identity = ["https://api.example.test", "github", "default", "team/repo"]
    for flags in ([], ["--compress"]):
        arguments = [*identity, metadata, *flags]
        result = run("dataset", repo, target, *arguments)
        expected = [commit,"1","3","13"] if flags else [commit,"2","2","15"]
        assert next(csv.reader([result.stdout])) == expected, result
        row_id = json.loads(run("identity", target).stdout)
        assert row_id == dict(schema_version="gitbox.parquet.v1", source=identity[0], provider=identity[1], source_name=identity[2], repo_path=identity[3], commit_id=commit, export_profile="code-only-v1" if flags else "source-v1")
        if oracle := os.environ.get("GITBOX_REFERENCE_DATASET"):
            import pyarrow.parquet as pq
            reference = root/"reference.parquet"
            assert subprocess.check_output([oracle, repo, reference, *arguments], text=True) == result.stdout
            left, right = pq.read_table(target), pq.read_table(reference)
            assert left.schema == right.schema, (left.schema, right.schema)
            assert left.equals(right)
            assert json.loads(left["api_metadata_json"][0].as_py()) == {"id":7,"items":[{"safe":True}]}
    text = "Windows UTF-16 source file with exactly recoverable training text."
    (repo/"wide.txt").write_bytes(b"\xff\xfe"+text.encode("utf-16le"))
    (repo/"sample.exe").write_bytes(b"MZ\0\0Example binary artifact\0")
    (repo/"empty.png").write_bytes(b"\0"*10)
    git("add", "wide.txt", "sample.exe","empty.png")
    git("-c", "user.email=gitbox@example.test", "-c", "user.name=Gitbox", "commit", "-qm", "binary fixture")
    args=[*identity,metadata,"--extract-binaries","--compress"]
    result=run("dataset",repo,target,*args)
    assert json.loads(run("identity",target).stdout)["export_profile"]=="code-binary-synopsis-v1"
    assert next(csv.reader([result.stdout]))[1:3]==["4","3"]
    if oracle := os.environ.get("GITBOX_REFERENCE_DATASET"):
        import pyarrow.parquet as pq
        reference=root/"reference.parquet"
        assert subprocess.check_output([oracle,repo,reference,*args],text=True)==result.stdout
        table=pq.read_table(target)
        assert table.equals(pq.read_table(reference))
        files={f["file_path"]:f for f in table["files"][0].as_py()}
        assert files["wide.txt"]["content"]==text
        assert "DOS/Windows executable" in files["sample.exe"]["content"]
    # Compressed datasets have a broader document exclusion list than archives.
    extensions = ["odt", "RTF", "epub", "mobi", "azw", "azw3", "fb2", "chm"]
    for index, ext in enumerate(extensions):
        (repo / ("book." + ext)).write_bytes(b"plain text" if index % 2 else b"\0binary material")
    git("add", "--", "book.*")
    git("-c", "user.email=gitbox@example.test", "-c", "user.name=Gitbox", "commit", "-qm", "documents")
    for flags, included in [([], 1), (["--extract-binaries"], 4)]:
        args = [*identity, metadata, "--compress", *flags]
        result = run("dataset", repo, target, *args)
        assert next(csv.reader([result.stdout]))[1:3] == [str(included), str(7 + len(extensions) - included)]
        if oracle := os.environ.get("GITBOX_REFERENCE_DATASET"):
            assert subprocess.check_output([oracle, repo, reference, *args], text=True) == result.stdout
            assert target.read_bytes() == reference.read_bytes()
    saved = target.read_bytes()
    metadata.write_text("bad metadata")
    assert run("dataset", repo, target, *identity, metadata, check=False).returncode
    assert saved == target.read_bytes()
