"""Run each document engine through the installed SDK with an empty PATH."""
from pathlib import Path
import json
import subprocess
import sys
import tempfile

binary, sdk = (Path(s).resolve() for s in sys.argv[1:3])
marker = "Document extraction preserves this sentence across each bundled engine."


def pdf():
    stream = f"BT /F1 10 Tf 10 780 Td ({marker}) Tj ET".encode()
    objects = [b"<< /Type /Catalog /Pages 2 0 R >>",
               b"<< /Type /Pages /Count 1 /Kids [3 0 R] >>",
               b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
               b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
               f"<< /Length {len(stream)} >>\nstream\n".encode() + stream + b"\nendstream"]
    data = bytearray(b"%PDF-1.4\n")
    offsets = []
    for i, obj in enumerate(objects, 1):
        offsets.append(len(data))
        data.extend(f"{i} 0 obj\n".encode() + obj + b"\nendobj\n")
    start = len(data)
    data.extend(b"xref\n0 6\n0000000000 65535 f \n")
    for offset in offsets:
        data.extend(f"{offset:010} 00000 n \n".encode())
    data.extend(f"trailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n{start}\n%%EOF\n".encode())
    return bytes(data)


with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    samples = {"pdf": pdf(), "rtf": ("{\\rtf1\\ansi " + marker + "}").encode(),
               "fb2": ('<?xml version="1.0"?><FictionBook xmlns="http://www.gribuser.ru/xml/fictionbook/2.0"><description><title-info><genre>prose</genre><book-title>Sample</book-title><lang>en</lang></title-info></description><body><section><p>' + marker + '</p></section></body></FictionBook>').encode()}
    for ext, data in samples.items():
        path = root / ("sample." + ext)
        path.write_bytes(data)
        result = subprocess.run([binary, "extract", sdk, path], env={"PATH": ""}, capture_output=True, text=True, timeout=135)
        assert result.returncode == 0 and marker in " ".join(result.stdout.split()), (ext, result)
    absent = subprocess.run([binary, "extract", root, path], env={"PATH": ""}, capture_output=True, timeout=5)
    assert absent.returncode and not absent.stdout

    subprocess.run(["git","init","-q",root],check=True)
    subprocess.run(["git","-C",root,"add","."],check=True)
    subprocess.run(["git","-C",root,"-c","user.name=Test","-c","user.email=test@example.test","commit","-qm","documents"],check=True)
    meta=root/"meta.json"
    meta.write_text("{}")
    dataset=root/"docs.parquet"
    env={"PATH":"","RUSTV_SDK":str(sdk)}
    row=subprocess.check_output([binary,"dataset",root,dataset,"https://api.example.test","github","default","test/docs",meta,"--extract-documents","--compress"],env=env,text=True)
    assert row.strip().split(",")[1:3]==["3","0"],row
    identity=json.loads(subprocess.check_output([binary,"identity",dataset],env=env))
    assert identity["export_profile"].startswith("code-documents-v1-pdf-office-ebook-")
