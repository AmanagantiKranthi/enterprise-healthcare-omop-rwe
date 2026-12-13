"""Validate downloaded sources and record row counts (Week 1, Step 7).

For every source with a manifest in data/landing/_manifests/<source_id>.json:
  1. Re-hash each file and compare with the manifest (detects edits or partial copies).
  2. Unzip .zip files into data/landing/<source_id>/_unzipped/<zip stem>/, skipping macOS
     metadata (__MACOSX/, ._*) and rejecting unsafe member paths (zip-slip).
  3. Count data rows (excluding the header) in every .csv, .csv.gz and .parquet file, and FHIR resources
     (one JSON object per line) in every .ndjson and .ndjson.gz file.
  4. Compare person counts with the figures verified during Phase 1 research.
  5. Report a source with no countable data files as a PROBLEM (a silent zero is not a pass).

Outputs:
  data/landing/_manifests/<source_id>.rowcounts.json  (local, git-ignored)
  docs/evidence/source_row_counts.md                  (aggregate counts only; safe to commit)

Usage (repository root):
    .\\.venv\\Scripts\\python.exe scripts\\validate_sources.py
    .\\.venv\\Scripts\\python.exe scripts\\validate_sources.py --source cms_desynpuf_sample1

--source validates only the named sources; the evidence file still lists every source, the others taken
from their last row-count file.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import sys
import zipfile
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import duckdb

REPO_ROOT = Path(__file__).resolve().parents[1]
LANDING_DIR = REPO_ROOT / "data" / "landing"
MANIFEST_DIR = LANDING_DIR / "_manifests"
EVIDENCE_PATH = REPO_ROOT / "docs" / "evidence" / "source_row_counts.md"
CHUNK_SIZE = 1024 * 1024

# Person counts verified during Phase 1 research (DuckDB, 2026-12-02).
# Key: (source_id, zip stem or "", file name lower-case) -> expected data rows.
EXPECTED_ROWS = {
    ("mimic_iv_demo", "", "patients.csv.gz"): 100,
    ("mimic_iv_demo", "", "demo_subject_id.csv"): 100,
    ("eunomia_mimic_omop", "MIMIC_5.3", "person.csv"): 100,
    ("eunomia_gibleed", "GiBleed_5.3", "person.csv"): 2694,
    ("eunomia_gibleed", "GiBleed_5.5", "person.csv"): 2694,
    ("eunomia_synthea27nj", "Synthea27Nj_5.4", "person.csv"): 28,
    ("eunomia_synthea27nj", "Synthea27NjParquet_5.4", "person.parquet"): 28,
    ("etl_cms_de0", "", "person.csv"): 2,
    # README_DEMO.md of MIMIC-IV Demo on FHIR 2.1.0: the same 100 demo patients, one Patient resource each.
    ("mimic_iv_fhir_demo", "", "mimicpatient.ndjson.gz"): 100,
}

TABULAR_SUFFIXES = (".csv", ".csv.gz", ".parquet")
NDJSON_SUFFIXES = (".ndjson", ".ndjson.gz")

# Some OMOP vocabulary fields exceed the csv module's default 128 KB field limit.
csv.field_size_limit(2**31 - 1)


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(CHUNK_SIZE), b""):
            digest.update(block)
    return digest.hexdigest()


def is_macos_metadata(name: str) -> bool:
    parts = PurePosixPath(name).parts
    return "__MACOSX" in parts or any(part.startswith("._") for part in parts)


def safe_unzip(zip_path: Path, target: Path) -> dict[str, int]:
    """Extract zip_path into target. Returns counts of extracted and skipped members."""
    extracted = skipped = 0
    target_resolved = target.resolve()
    with zipfile.ZipFile(zip_path) as archive:
        for member in archive.infolist():
            if member.is_dir():
                continue
            if is_macos_metadata(member.filename):
                skipped += 1
                continue
            destination = (target / member.filename).resolve()
            if target_resolved not in destination.parents:
                raise ValueError(f"Unsafe path in {zip_path.name}: {member.filename!r}")
            if destination.exists() and destination.stat().st_size == member.file_size:
                extracted += 1
                continue
            destination.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(member) as source, destination.open("wb") as out:
                while block := source.read(CHUNK_SIZE):
                    out.write(block)
            extracted += 1
    return {"extracted": extracted, "skipped_macos_metadata": skipped}


def count_csv(path: Path) -> tuple[int, int]:
    """Exact RFC 4180 count: quoted newlines inside fields do not create extra rows."""
    opener = gzip.open if path.name.endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8", errors="replace", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader, None)
        rows = sum(1 for _ in reader)
    return rows, (len(header) if header else 0)


def count_ndjson(path: Path) -> tuple[int, int]:
    """FHIR bulk-data NDJSON: one resource per line. Returns (resources, distinct top-level keys).

    Streams line by line, so a large file is never held in memory. Blank lines are skipped; a line that is not a
    JSON object with a resourceType raises ValueError naming the file and line number.
    """
    opener = gzip.open if path.name.endswith(".gz") else open
    rows = 0
    keys: set[str] = set()
    with opener(path, "rt", encoding="utf-8") as handle:
        for number, line in enumerate(handle, start=1):
            if not line.strip():
                continue
            try:
                resource = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"{path.name} line {number}: invalid JSON ({exc.msg})") from exc
            if not isinstance(resource, dict) or "resourceType" not in resource:
                raise ValueError(f"{path.name} line {number}: not a FHIR resource (no resourceType)")
            rows += 1
            keys.update(resource)
    return rows, len(keys)


def count_parquet(con: duckdb.DuckDBPyConnection, path: Path) -> tuple[int, int]:
    rows = con.execute("SELECT count(*) FROM read_parquet(?)", [str(path)]).fetchone()[0]
    cols = len(con.execute("SELECT * FROM read_parquet(?) LIMIT 0", [str(path)]).description)
    return int(rows), cols


def data_files(folder: Path) -> list[Path]:
    found = []
    for path in sorted(folder.rglob("*")):
        if not path.is_file() or is_macos_metadata(path.relative_to(folder).as_posix()):
            continue
        name = path.name.lower()
        if name.endswith(TABULAR_SUFFIXES + NDJSON_SUFFIXES):
            found.append(path)
    return found


def validate_source(con: duckdb.DuckDBPyConnection, manifest: dict[str, Any]) -> dict[str, Any]:
    source_id = manifest["source_id"]
    source_dir = LANDING_DIR / source_id
    unzip_root = source_dir / "_unzipped"

    integrity = []
    for record in manifest["files"]:
        path = source_dir.joinpath(*PurePosixPath(record["path"]).parts)
        ok = path.exists() and sha256_of(path) == record["sha256"]
        integrity.append({"path": record["path"], "intact": ok})

    containers: list[tuple[str, Path]] = [("", source_dir)]
    unzip_stats = {}
    for record in manifest["files"]:
        if record["path"].lower().endswith(".zip"):
            zip_path = source_dir.joinpath(*PurePosixPath(record["path"]).parts)
            stem = zip_path.stem
            unzip_stats[stem] = safe_unzip(zip_path, unzip_root / stem)
            containers.append((stem, unzip_root / stem))

    tables = []
    for container, folder in containers:
        for path in data_files(folder):
            if container == "" and unzip_root in path.parents:
                continue  # unzipped files are counted under their own container
            rel = path.relative_to(folder).as_posix()
            try:
                if path.name.lower().endswith(".parquet"):
                    rows, cols = count_parquet(con, path)
                elif path.name.lower().endswith(NDJSON_SUFFIXES):
                    rows, cols = count_ndjson(path)
                else:
                    rows, cols = count_csv(path)
                error = None
            except Exception as exc:  # recorded, never hidden
                rows, cols, error = None, None, f"{type(exc).__name__}: {exc}"
            expected = EXPECTED_ROWS.get((source_id, container, path.name.lower()))
            tables.append(
                {
                    "container": container,
                    "file": rel,
                    "rows": rows,
                    "columns": cols,
                    "bytes": path.stat().st_size,
                    "expected_rows": expected,
                    "matches_expected": None if expected is None else rows == expected,
                    "error": error,
                }
            )

    return {
        "source_id": source_id,
        "validated_at_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "all_files_intact": all(item["intact"] for item in integrity),
        "integrity": integrity,
        "unzip": unzip_stats,
        "tables": tables,
    }


def write_evidence(results: list[dict[str, Any]]) -> None:
    lines = [
        "# Source validation: row counts",
        "",
        f"Generated by `scripts/validate_sources.py` at "
        f"{datetime.now(UTC).isoformat(timespec='seconds')} (UTC).",
        "Counts are data rows excluding the header (CSV, Parquet) or FHIR resources (NDJSON, where Columns is the "
        "number of distinct top-level keys). Aggregate counts only; no patient-level data.",
        "",
    ]
    for result in results:
        tables = result["tables"]
        checks = [t for t in tables if t["expected_rows"] is not None]
        lines += [
            f"## {result['source_id']}",
            "",
            f"- Files intact against download manifest: **{result['all_files_intact']}**",
            f"- Data files counted: {len(tables)}; errors: {sum(1 for t in tables if t['error'])}",
        ]
        for stem, stats in result["unzip"].items():
            lines.append(
                f"- `{stem}.zip`: {stats['extracted']} files extracted, "
                f"{stats['skipped_macos_metadata']} macOS metadata files skipped"
            )
        for check in checks:
            status = "PASS" if check["matches_expected"] else "FAIL"
            where = f"{check['container']}/" if check["container"] else ""
            lines.append(
                f"- Reference check {status}: `{where}{check['file']}` = {check['rows']} "
                f"(expected {check['expected_rows']})"
            )
        lines += ["", "| Container | File | Rows | Columns | Bytes |", "| --- | --- | --- | --- | --- |"]
        for t in tables:
            rows = t["rows"] if t["error"] is None else f"ERROR: {t['error']}"
            lines.append(
                f"| {t['container'] or '-'} | {t['file']} | {rows} | {t['columns']} | {t['bytes']} |"
            )
        lines.append("")
    EVIDENCE_PATH.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_PATH.write_text("\n".join(lines), encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate downloaded sources and record row counts.")
    parser.add_argument("--source", nargs="+", metavar="ID", help="validate only these source ids")
    args = parser.parse_args(argv)

    manifests = sorted(MANIFEST_DIR.glob("*.json"))
    manifests = [m for m in manifests if not m.name.endswith(".rowcounts.json")]
    if not manifests:
        print("No manifests found. Run scripts/fetch_sources.py first.", file=sys.stderr)
        return 2
    unknown = sorted(set(args.source or []) - {m.stem for m in manifests})
    if unknown:
        print(f"No download manifest for: {', '.join(unknown)}", file=sys.stderr)
        return 2

    # Imported here, not at module level: only Parquet counting needs DuckDB, so the CSV and NDJSON helpers (and
    # their unit tests in the Spark image, which has no DuckDB) work without it.
    import duckdb

    con = duckdb.connect()
    results = []
    problems = 0
    for manifest_path in manifests:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        out_path = MANIFEST_DIR / f"{manifest['source_id']}.rowcounts.json"
        if args.source and manifest["source_id"] not in args.source:
            if out_path.exists():  # not re-validated: keep its last result in the evidence file
                results.append(json.loads(out_path.read_text(encoding="utf-8")))
            continue
        result = validate_source(con, manifest)
        out_path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        results.append(result)

        errors = [t for t in result["tables"] if t["error"]]
        failed_checks = [t for t in result["tables"] if t["matches_expected"] is False]
        total_rows = sum(t["rows"] or 0 for t in result["tables"])
        status = "OK"
        if not result["all_files_intact"] or errors or failed_checks or not result["tables"]:
            status = "PROBLEM"
            problems += 1
        print(
            f"{status:<8} {result['source_id']:<22} files={len(result['tables']):<4} "
            f"rows={total_rows:<10} errors={len(errors)} failed_checks={len(failed_checks)}"
        )
        for t in result["tables"]:
            if t["expected_rows"] is not None:
                mark = "PASS" if t["matches_expected"] else "FAIL"
                where = f"{t['container']}/" if t["container"] else ""
                print(f"         {mark} {where}{t['file']} rows={t['rows']} expected={t['expected_rows']}")

    write_evidence(results)
    print(f"\nEvidence -> {EVIDENCE_PATH.relative_to(REPO_ROOT)}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
