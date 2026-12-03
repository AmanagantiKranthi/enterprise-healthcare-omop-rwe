"""Download open, authorized datasets listed in config/sources/source_registry.yaml.

Each file is written to data/landing/<source_id>/<file path>, hashed with SHA-256 and
checked against the expected checksum (pinned in the registry, or read from the
publisher's checksum file). A JSON manifest per source is written to
data/landing/_manifests/<source_id>.json.

Safety rules enforced here:
- Only sources with access_class "open" AND enabled: true are downloaded.
- File paths taken from a publisher's checksum file must stay inside the landing folder.
- A file is never trusted until its SHA-256 has been computed locally.
- Re-running is idempotent: a file already present with the expected checksum is skipped.

Usage (from the repository root, Windows PowerShell 5.1):
    .\\.venv\\Scripts\\python.exe scripts\\fetch_sources.py --list
    .\\.venv\\Scripts\\python.exe scripts\\fetch_sources.py --source etl_cms_de0
    .\\.venv\\Scripts\\python.exe scripts\\fetch_sources.py --all
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
REGISTRY_PATH = REPO_ROOT / "config" / "sources" / "source_registry.yaml"
LANDING_DIR = REPO_ROOT / "data" / "landing"
MANIFEST_DIR = LANDING_DIR / "_manifests"

USER_AGENT = "enterprise-healthcare-omop-rwe/0.1 (portfolio project; python-urllib)"
CHUNK_SIZE = 1024 * 1024
TIMEOUT_SECONDS = 120
MAX_ATTEMPTS = 4
DOWNLOADABLE_ACCESS = {"open"}


class FetchError(RuntimeError):
    """Raised when a source cannot be downloaded or verified."""


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(CHUNK_SIZE), b""):
            digest.update(block)
    return digest.hexdigest()


def _open(url: str):
    if not url.lower().startswith("https://"):
        raise FetchError(f"only https URLs are downloaded: {url}")
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})  # noqa: S310 - https checked above
    return urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS)  # noqa: S310 - https checked above


def with_retries(action, description: str):
    """Run action() with exponential backoff on network errors (2, 4, 8 s)."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return action()
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            if isinstance(exc, urllib.error.HTTPError) and exc.code in (401, 403, 404):
                raise FetchError(f"{description}: HTTP {exc.code} (not retried)") from exc
            if attempt == MAX_ATTEMPTS:
                raise FetchError(f"{description}: failed after {attempt} attempts: {exc}") from exc
            wait = 2**attempt
            print(f"    retry {attempt}/{MAX_ATTEMPTS - 1} in {wait}s ({exc})")
            time.sleep(wait)
    raise FetchError(description)  # unreachable


def download(url: str, dest: Path) -> None:
    """Stream url to dest via a .part file, so an interrupted download never looks complete."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(dest.name + ".part")

    def _do() -> None:
        with _open(url) as response, part.open("wb") as out:
            while block := response.read(CHUNK_SIZE):
                out.write(block)
        part.replace(dest)

    try:
        with_retries(_do, f"download {url}")
    finally:
        if part.exists():
            part.unlink()


def read_text(url: str) -> str:
    def _do() -> str:
        with _open(url) as response:
            return response.read().decode("utf-8")

    return with_retries(_do, f"read {url}")


def parse_sha256sums(text: str) -> dict[str, str]:
    """Parse 'sha256  relative/path' lines (sha256sum format, optional '*' binary marker)."""
    entries: dict[str, str] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        digest, _, rel_path = line.partition(" ")
        rel_path = rel_path.strip().lstrip("*")
        if len(digest) != 64 or not rel_path:
            raise FetchError(f"Unexpected checksum line: {raw_line!r}")
        entries[rel_path] = digest.lower()
    return entries


def safe_relative(rel_path: str) -> PurePosixPath:
    """Reject absolute paths and '..' so untrusted checksum files cannot escape the landing folder."""
    candidate = PurePosixPath(rel_path.replace("\\", "/"))
    if candidate.is_absolute() or ".." in candidate.parts or not candidate.parts:
        raise FetchError(f"Unsafe path in file list: {rel_path!r}")
    return candidate


def resolve_files(source: dict[str, Any]) -> list[dict[str, str | None]]:
    retrieval = source["retrieval"]
    mode = retrieval["mode"]
    if mode == "explicit":
        return [
            {"path": f["path"], "url": f["url"], "expected_sha256": f.get("sha256")}
            for f in retrieval["files"]
        ]
    if mode == "sha256sums":
        base_url = retrieval["base_url"].rstrip("/") + "/"
        checksum_file = retrieval["checksum_file"]
        sums = parse_sha256sums(read_text(base_url + checksum_file))
        files = [
            {"path": rel, "url": base_url + rel, "expected_sha256": digest}
            for rel, digest in sorted(sums.items())
        ]
        # Keep the publisher's checksum file itself, unverified (it is the reference).
        files.append({"path": checksum_file, "url": base_url + checksum_file, "expected_sha256": None})
        return files
    raise FetchError(f"retrieval.mode '{mode}' is not downloadable by this script")


def fetch_source(source_id: str, source: dict[str, Any]) -> dict[str, Any]:
    access = source.get("access_class")
    if access not in DOWNLOADABLE_ACCESS:
        raise FetchError(f"{source_id}: access_class '{access}' is never downloaded by script")
    if not source.get("enabled", False):
        raise FetchError(f"{source_id}: enabled is false in the registry")

    target_dir = LANDING_DIR / source_id
    files = resolve_files(source)
    print(f"[{source_id}] {len(files)} file(s) -> {target_dir}")

    records: list[dict[str, Any]] = []
    for item in files:
        rel = safe_relative(str(item["path"]))
        dest = target_dir.joinpath(*rel.parts)
        expected = item["expected_sha256"]

        action = "downloaded"
        if dest.exists() and expected and sha256_of(dest) == expected:
            action = "skipped (already verified)"
        else:
            download(str(item["url"]), dest)

        actual = sha256_of(dest)
        if expected is None:
            status = "no_reference"
        elif actual == expected:
            status = "verified"
        else:
            status = "MISMATCH"

        records.append(
            {
                "path": rel.as_posix(),
                "url": item["url"],
                "bytes": dest.stat().st_size,
                "sha256": actual,
                "expected_sha256": expected,
                "status": status,
            }
        )
        print(f"    {status:<12} {action:<26} {rel.as_posix()}")

    manifest = {
        "source_id": source_id,
        "title": source.get("title"),
        "version": source.get("version"),
        "license": source.get("license"),
        "access_class": access,
        "data_nature": source.get("data_nature"),
        "role": source.get("role"),
        "retrieved_at_utc": utc_now(),
        "file_count": len(records),
        "total_bytes": sum(r["bytes"] for r in records),
        "all_verified": all(r["status"] in ("verified", "no_reference") for r in records),
        "files": records,
    }
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    manifest_path = MANIFEST_DIR / f"{source_id}.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"    manifest -> {manifest_path.relative_to(REPO_ROOT)}")
    return manifest


def load_registry() -> dict[str, dict[str, Any]]:
    with REGISTRY_PATH.open(encoding="utf-8") as handle:
        return yaml.safe_load(handle)["sources"]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--list", action="store_true", help="show registered sources")
    group.add_argument("--source", nargs="+", metavar="ID", help="download these source ids")
    group.add_argument("--all", action="store_true", help="download every open + enabled source")
    args = parser.parse_args(argv)

    sources = load_registry()

    if args.list:
        print(f"{'source_id':<24} {'access':<13} {'enabled':<8} {'mode':<11} title")
        for sid, src in sources.items():
            print(
                f"{sid:<24} {src['access_class']:<13} {str(src.get('enabled', False)):<8} "
                f"{src['retrieval']['mode']:<11} {src['title']}"
            )
        return 0

    if args.all:
        selected = [
            sid
            for sid, src in sources.items()
            if src.get("enabled") and src.get("access_class") in DOWNLOADABLE_ACCESS
        ]
    else:
        unknown = [sid for sid in args.source if sid not in sources]
        if unknown:
            print(f"Unknown source id(s): {', '.join(unknown)}", file=sys.stderr)
            return 2
        selected = args.source

    failures = 0
    for sid in selected:
        try:
            manifest = fetch_source(sid, sources[sid])
            if not manifest["all_verified"]:
                failures += 1
                print(f"[{sid}] CHECKSUM MISMATCH - do not use these files", file=sys.stderr)
        except FetchError as exc:
            failures += 1
            print(f"[{sid}] FAILED: {exc}", file=sys.stderr)

    print(f"\nDone: {len(selected) - failures} ok, {failures} failed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
