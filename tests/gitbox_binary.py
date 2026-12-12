"""Check bounded binary summaries, sparse reconstruction and upstream parity."""
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

import pyarrow.parquet as pq


def fixture():
    clfs = bytearray(16_384)
    clfs[120:128] = bytes.fromhex("1c5f0000f5c1f5c1")
    clfs[1021:1031] = b"test bytes"
    clfs[-1] = 245
    return {
        "zero.bin": bytes(513),
        "sparse.blf": bytes(clfs),
        "packed.bin": bytes(range(256)) * 5,
        'quotes "雪".bin': b'MZ\0payload "one"\tpayload\\two\0trailing bytes\xff',
        "aligned.exe": b"\xff\xff" + "sample text".encode("utf-16le") + b"\0\xff",
        "unaligned.exe": b"\xff" + "sample text".encode("utf-16be") + b"\xff",
        "repeated.o": b"\xffduplicate string\0" * 3,
        "long.bin": b"\xff" + b"long text " * 500 + b"\0",
        "windows.bin": b"\xff" * 1024 + b"\x01" + bytes(2000) + b"tail string",
        "max.bin": b"".join(f"row-{i:05} ".encode() + b"x" * 200 + b"\0" for i in range(8200)),
        "many.bin": b"repeated\0" * 32770,
        "blank-preview.bin": b"repeated\0" * 32768 + b"\xff" + (" " * 4098 + "ABC").encode("utf-16le"),
        "wide.txt": b"\xfe\xff" + ("Foreign language fixture 雪 👍 " * 4).encode("utf-16be"),
    }


def table(path):
    row, = pq.read_table(path).to_pylist()
    return {item["file_path"]: item for item in row["files"]}


def digest(data):
    return hashlib.sha1(data).hexdigest()


with tempfile.TemporaryDirectory() as tmp:
    work = Path(tmp)
    repo = work / "repo"
    data = fixture()
    subprocess.run(["git", "init", "-q", repo], check=True)
    for name, payload in data.items():
        (repo / name).write_bytes(payload)
    subprocess.run(["git", "-C", repo, "add", "."], check=True)
    subprocess.run(["git", "-C", repo, "-c", "user.name=Test", "-c",
                    "user.email=test@example.test", "commit", "-qm", "binary inputs"], check=True)
    metadata = work / "metadata.json"
    metadata.write_text(json.dumps({"id": 10}))
    dest = work / "data.parquet"
    args = ["https://api.example.test", "github", "test", "team/project",
            metadata, "--extract-binaries"]
    result = subprocess.check_output([Path(sys.argv[1]).resolve(), "dataset", repo, dest, *args],
                                     env={"HOME": tmp, "PATH": ""}, text=True, timeout=60)
    files = table(dest)
    assert files.keys() == data.keys(), files.keys() ^ data.keys()
    assert next(csv.reader([result]))[1:3] == [str(len(data)), "0"]
    for name, item in files.items():
        content = item["content"]
        encoded = content.encode()
        assert item["size_bytes"] == len(encoded) and item["content_id"] == digest(encoded)
        if name == "wide.txt":
            assert content == data[name][2:].decode("utf-16be")
            continue
        assert len(encoded) <= 1024 * 1024, name
        assert f"raw_sha1: {digest(data[name])}\n" in content
        assert f"path: {json.dumps(name, ensure_ascii=False)}\n" in content
    assert "representation: exact_zero_fill\n" in files["zero.bin"]["content"]
    sparse = files["sparse.blf"]["content"]
    assert "representation: exact_sparse_nonzero_map\n" in sparse
    assert "## Representative hexdump" not in sparse
    restored = bytearray(len(data["sparse.blf"]))
    for address, size, payload in re.findall(r"@0x(\w+) \+(\d+): (\w+)", sparse):
        offset = int(address, 16)
        restored[offset:offset + int(size)] = bytes.fromhex(payload)
    assert restored == data["sparse.blf"]
    assert "entropy_bits_per_byte: 8.000\n" in files["packed.bin"]["content"]
    assert "offset=0x2 encoding=utf-16le bytes=22" in files["aligned.exe"]["content"]
    assert "offset=0x1 encoding=utf-16be bytes=22" in files["unaligned.exe"]["content"]
    assert 'occurrences=3 value="duplicate string"' in files["repeated.o"]["content"]
    assert "original_chars=5000" in files["long.bin"]["content"]
    assert "extracted_string_runs: 32770\n" in files["many.bin"]["content"]
    assert "extracted_string_runs: 32768\n" in files["blank-preview.bin"]["content"]
    assert "occurrences=32768" in files["many.bin"]["content"]
    assert len(files["max.bin"]["content"]) > 1024 * 1024 - 512
    if oracle := os.getenv("GITBOX_REFERENCE_DATASET"):
        reference = work / "upstream.parquet"
        expected_stats = subprocess.check_output([oracle, repo, reference, *args], text=True, timeout=60)
        expected = table(reference)
        for name, item in files.items():
            if item != expected[name]:
                actual_text = item["content"]
                expected_text = expected[name]["content"]
                first = next((i for i, (a, b) in enumerate(zip(actual_text, expected_text))
                              if a != b), min(len(actual_text), len(expected_text)))
                raise AssertionError((name, first, actual_text[first:first+120], expected_text[first:first+120]))
        assert result == expected_stats
        assert dest.read_bytes() == reference.read_bytes()
print("Binary synopsis limits, text runs, sparse reconstruction and hashes passed.")
