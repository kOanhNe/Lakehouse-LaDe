"""Verify code and CSV hashes against a published manifest without Docker."""
import argparse
from pathlib import Path
import json
import hashlib


def digest(data):
    return hashlib.sha256(data).hexdigest()


def verify(root, path):
    raw = path.read_bytes()
    checksum = path.with_suffix(".sha256").read_text().split()[0]
    if digest(raw) != checksum:
        raise ValueError("Unexpected manifest hash")
    manifest = json.loads(raw)
    if manifest["status"] != "COMPLETED" or not manifest["checks"]["passed"]:
        raise ValueError("Unvalidated snapshot")
    actual = {p.relative_to(root).as_posix(): digest(p.read_bytes())
              for folder in ["src","dashboard","pipeline","config"]
              for p in (root/folder).rglob("*") if p.suffix in [".py",".yaml",".json",".sha256"]}
    if manifest["sources"] != actual:
        raise ValueError("Different source files: " + str([p for p in sorted(set(actual)|set(manifest["sources"]))
                         if actual.get(p)!=manifest["sources"].get(p)]))
    code = digest(json.dumps(actual,sort_keys=True,separators=(",",":")).encode())
    csv = digest((root/"data/delivery_yt.csv").read_bytes())
    if code != manifest["code_sha256"] or csv != manifest["source_sha256"]:
        raise ValueError("Wrong code or data digest")
    print(json.dumps(dict(run=manifest["run_id"],revision=manifest["git"],files=len(actual),
                          code_sha256=code,source_sha256=csv,manifest_sha256=checksum)))


if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("manifest",type=Path)
    args=p.parse_args()
    verify(Path(__file__).resolve().parents[2], args.manifest)
