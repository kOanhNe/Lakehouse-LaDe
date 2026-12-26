"""Prepare the pinned public dependencies and private local settings."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
MAVEN = (
    "https://repo.maven.apache.org/maven2/",
    "https://maven-central.storage-download.googleapis.com/maven2/",
    "https://repo.huaweicloud.com/repository/maven/",
)
PORTS = dict(UI_PORT=18511, MINIO_PORT=19001, LAB_PORT=18888, PREFECT_PORT=14200)


def checksum(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def prepare_jar(coord: str, expected: str) -> None:
    group, artifact, version = coord.split(":")
    name = f"{artifact}-{version}.jar"
    destination = ROOT / ".deps" / name
    if destination.is_file() and checksum(destination) == expected:
        return
    tmp = destination.with_suffix(".partial")
    for base in MAVEN:
        try:
            with (
                urlopen(
                    f"{base}{group.replace('.', '/')}/{artifact}/{version}/{name}",
                    timeout=90,
                ) as response,
                tmp.open("wb") as out,
            ):
                shutil.copyfileobj(response, out)
            if checksum(tmp) != expected:
                raise ValueError("checksum mismatch")
            tmp.replace(destination)
            print("Verified", name, flush=True)
            return
        except (OSError, ValueError) as error:
            print(base, name, error, flush=True)
    raise RuntimeError(f"Cannot verify {name}. See README.md")


def main() -> None:
    data = ROOT / "data/delivery_yt.csv"
    if checksum(data) != (ROOT / "config/source.sha256").read_text().split()[0]:
        raise ValueError("Unexpected data/delivery_yt.csv. Restore the original bytes.")
    for directory in (".deps", "artifacts", ".runtime"):
        (ROOT / directory).mkdir(exist_ok=True)
    env = ROOT / ".env"
    if not env.exists():
        values = {
            key: secrets.token_hex(8 if key.endswith("_USER") else 24)
            for key in ("STORE_USER", "STORE_PASSWORD", "VIEW_USER", "VIEW_PASSWORD")
        }
        with env.open("x", encoding="utf8") as output:
            for name, value in {**values, **PORTS}.items():
                print(f"{name}={value}", file=output)
        os.chmod(env, 0o600)
    for coord, expected in json.loads((ROOT / "config/jars.json").read_text()).items():
        prepare_jar(coord, expected)
    try:
        revision = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        revision = "archive"
    (ROOT / ".runtime/revision").write_text(revision, encoding="utf8")
    print("CSV and JAR checks passed. Existing .env retained.")


if __name__ == "__main__":
    main()
