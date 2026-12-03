"""Download a pinned third-party tool into tools/ (git-ignored) and verify it.

Usage (repository root, Windows host .venv):
    .\\.venv\\Scripts\\python.exe scripts\\fetch_tools.py --tool whiterabbit
    .\\.venv\\Scripts\\python.exe scripts\\fetch_tools.py --tool usagi

Steps: download to tools/_downloads/<file>.part with retries, check size and SHA-256 against
config/tools/tools.yaml, rename, then install: a zip is extracted with a zip-slip guard, a jar is copied.
Idempotent: a verified download is not fetched again, and an installation whose marker records the same SHA-256 is
kept. A tool whose publisher gives no checksum has `sha256: null` until its first download: the script then checks
the size, prints the SHA-256 to pin in the config, and installs nothing (exit code 3).
"""

from __future__ import annotations

import argparse
import hashlib
import sys
import time
import urllib.request
import zipfile
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG = REPO_ROOT / "config" / "tools" / "tools.yaml"
DOWNLOADS = REPO_ROOT / "tools" / "_downloads"


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def download(url: str, target: Path, attempts: int = 3) -> None:
    if not url.lower().startswith("https://"):
        raise ValueError(f"only https URLs are downloaded: {url}")
    part = target.with_name(target.name + ".part")
    for attempt in range(1, attempts + 1):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": "enterprise-healthcare-omop-rwe"})  # noqa: S310
            with urllib.request.urlopen(request, timeout=60) as response, part.open("wb") as out:  # noqa: S310
                for block in iter(lambda: response.read(1 << 20), b""):
                    out.write(block)
            part.replace(target)
            return
        except OSError as error:
            print(f"Download attempt {attempt} failed: {error}")
            if attempt == attempts:
                raise
            time.sleep(2 ** attempt)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Download and verify a pinned tool.")
    parser.add_argument("--tool", required=True)
    args = parser.parse_args(argv)
    spec = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))["tools"].get(args.tool)
    if not spec:
        print(f"Unknown tool {args.tool!r}", file=sys.stderr)
        return 2

    DOWNLOADS.mkdir(parents=True, exist_ok=True)
    zip_path = DOWNLOADS / spec["url"].rsplit("/", 1)[-1]
    pinned = spec.get("sha256")
    if not (zip_path.exists() and (pinned is None or sha256_of(zip_path) == pinned)):
        print(f"Downloading {spec['url']} ...")
        download(spec["url"], zip_path)
    size, sha = zip_path.stat().st_size, sha256_of(zip_path)
    if size != spec["bytes"] or (pinned is not None and sha != pinned):
        zip_path.unlink()
        print(f"FAIL: {zip_path.name} has {size} bytes / sha256 {sha}; expected {spec['bytes']} / {pinned}. "
              "The file was deleted.", file=sys.stderr)
        return 1
    if pinned is None:
        print(f"PIN NEEDED: {zip_path.name} has the expected {size:,} bytes and sha256 {sha}. The publisher gives no "
              f"checksum: record this value as tools.{args.tool}.sha256 in config/tools/tools.yaml, then run again. "
              "Nothing was installed.")
        return 3
    print(f"Verified {zip_path.name}: {size:,} bytes, sha256 {sha}")

    target = REPO_ROOT / spec["extract_to"]
    marker = target / ".verified-sha256"
    if marker.exists() and marker.read_text(encoding="utf-8").strip() == sha:
        print(f"Already installed: {target.relative_to(REPO_ROOT).as_posix()}")
        return 0
    if zip_path.suffix.lower() == ".jar":      # a single runnable jar: copied, not extracted
        target.mkdir(parents=True, exist_ok=True)
        (target / zip_path.name).write_bytes(zip_path.read_bytes())
        marker.write_text(sha + "\n", encoding="utf-8")
        print(f"PASS: {spec['title']} {spec['version']} installed to {target.relative_to(REPO_ROOT).as_posix()}")
        return 0
    root = spec["zip_root"].rstrip("/") + "/"
    with zipfile.ZipFile(zip_path) as archive:
        for member in archive.infolist():
            if not member.filename.startswith(root):
                continue
            relative = member.filename[len(root):]
            destination = (target / relative).resolve()
            if not str(destination).startswith(str(target.resolve())):
                print(f"FAIL: unsafe path in zip: {member.filename}", file=sys.stderr)
                return 1
            if member.is_dir():
                destination.mkdir(parents=True, exist_ok=True)
            else:
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes(archive.read(member))
    marker.write_text(sha + "\n", encoding="utf-8")
    print(f"PASS: {spec['title']} {spec['version']} extracted to {target.relative_to(REPO_ROOT).as_posix()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
