"""Load raw source files into the PostgreSQL staging schemas (src_mimic, src_cms) exactly as received.

Usage (repository root, Windows host .venv):
    .\\.venv\\Scripts\\python.exe scripts\\load_staging.py --source mimic_iv_demo
    .\\.venv\\Scripts\\python.exe scripts\\load_staging.py --source etl_cms_de0

Configuration: config/staging/sources.yaml. For every file:
  1. SHA-256 must equal the Week 1 download manifest (chain of custody from download to database).
  2. Header -> column names in lower case; each must be a safe identifier; no duplicates.
  3. Records are counted with Python's csv module (quoted line breaks count as one record).
  4. One transaction: DROP TABLE IF EXISTS, CREATE TABLE (all columns TEXT), COMMENT with the source file
     and its SHA-256, COPY ... FROM STDIN (FORMAT csv, HEADER) streamed from the file (.gz is decompressed
     on the fly), ANALYZE.
  5. Database rows must equal the file's records and the Week 1 row count.
Tables in the schema that the configuration does not produce are reported, not dropped.
Evidence: docs/evidence/staging_<schema>.md (overwritten on every run). Counts and names only.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import io
import json
import re
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _pg  # noqa: E402

REPO_ROOT = _pg.REPO_ROOT
CONFIG = REPO_ROOT / "config" / "staging" / "sources.yaml"
EVIDENCE_DIR = REPO_ROOT / "docs" / "evidence"
IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")
csv.field_size_limit(2**31 - 1)


def opener(path: Path):
    return gzip.open(path, "rb") if path.suffix == ".gz" else path.open("rb")


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def header_and_records(path: Path) -> tuple[list[str], int]:
    with opener(path) as raw, io.TextIOWrapper(raw, encoding="utf-8", newline="") as text:
        reader = csv.reader(text)
        header = next(reader)
        records = sum(1 for _ in reader)
    return [h.strip().lower() for h in header], records


def resolve_files(spec: dict, landing: Path) -> list[tuple[str, Path, str]]:
    """(table, file, comment) for every configured file, sorted by table."""
    out = []
    for item in spec["files"]:
        paths = sorted(landing.glob(item["glob"])) if "glob" in item else [landing / item["path"]]
        for path in paths:
            stem = path.name.split(".")[0].lower()
            out.append((item["table"].format(stem=stem), path, item.get("comment", "")))
    return sorted(out)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load raw files into a staging schema, as received.")
    parser.add_argument("--source", required=True)
    args = parser.parse_args(argv)

    spec = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))["sources"].get(args.source)
    if not spec:
        print(f"Unknown source {args.source!r} (see {CONFIG.relative_to(REPO_ROOT).as_posix()})", file=sys.stderr)
        return 2
    schema = _pg.check_identifier(spec["schema"])
    landing = REPO_ROOT / spec["landing"]
    manifest = {f["path"]: f["sha256"] for f in
                json.loads((REPO_ROOT / spec["manifest"]).read_text(encoding="utf-8"))["files"]}
    week1 = {t["file"]: t["rows"] for t in
             json.loads((REPO_ROOT / spec["rowcounts"]).read_text(encoding="utf-8"))["tables"]
             if not t.get("container")}
    files = resolve_files(spec, landing)
    if not files:
        print(f"No files found under {landing}", file=sys.stderr)
        return 2
    tables = [t for t, _, _ in files]
    if len(set(tables)) != len(tables):
        print(f"Two files map to the same table: {sorted({t for t in tables if tables.count(t) > 1})}",
              file=sys.stderr)
        return 2

    started = datetime.now(UTC).isoformat(timespec="seconds")
    t0 = time.perf_counter()
    results, failed = [], False
    for table, path, comment in files:
        _pg.check_identifier(table)
        rel = path.relative_to(landing).as_posix()
        t_table = time.perf_counter()
        problem = None
        sha = sha256_of(path)
        if manifest.get(rel) != sha:
            problem = "SHA-256 does not match the Week 1 manifest" if rel in manifest else "not in the Week 1 manifest"
        header, records = header_and_records(path)
        bad = [h for h in header if not IDENT.match(h)]
        if not problem and (bad or len(set(header)) != len(header)):
            problem = f"unusable header names: {bad or 'duplicates'}"
        db_rows = None
        if not problem:
            note = f"{comment}; " if comment else ""
            sql_before = (
                f"DROP TABLE IF EXISTS {schema}.{table};\n"
                f"CREATE TABLE {schema}.{table} ({', '.join(f'{h} text' for h in header)});\n"
                f"COMMENT ON TABLE {schema}.{table} IS "
                f"'{note}source {spec['landing']}/{rel}; sha256 {sha}; loaded as received (all TEXT)';\n"
                f"COPY {schema}.{table} ({', '.join(header)}) FROM STDIN WITH (FORMAT csv, HEADER true);")
            with opener(path) as data:
                result = _pg.copy_stream(sql_before, data, f"ANALYZE {schema}.{table};")
            if result.returncode != 0:
                problem = " | ".join(result.stderr.strip().splitlines()[-2:]) or "psql failed"
            else:
                db_rows = int(_pg.query(f"SELECT count(*) FROM {schema}.{table}")[0][0])
        expected_w1 = week1.get(rel)
        ok = problem is None and db_rows == records == expected_w1
        failed |= not ok
        seconds = time.perf_counter() - t_table
        shown = "-" if db_rows is None else f"{db_rows:,}"
        print(f"{'PASS' if ok else 'FAIL'}  {table:<28} cols {len(header):>3}  file {records:>9,}  "
              f"database {shown:>9}  week1 {expected_w1 if expected_w1 is not None else '-':>9}"
              + (f"  {problem}" if problem else ""))
        results.append({"table": table, "file": rel, "columns": len(header), "records": records,
                        "db_rows": db_rows, "week1": expected_w1, "sha_ok": manifest.get(rel) == sha,
                        "ok": ok, "problem": problem, "seconds": seconds})

    existing = {r[0] for r in _pg.query(
        f"SELECT table_name FROM information_schema.tables WHERE table_schema = '{schema}'")}
    extra = sorted(existing - set(tables))
    seconds = time.perf_counter() - t0
    status = "FAIL" if failed else "PASS"

    lines = [
        f"# Staging load: `{schema}` from `{args.source}`", "",
        "Generated by `scripts/load_staging.py` (overwritten on every run). Times are UTC. "
        "Counts and names only; no data values.", "",
        "| Item | Value |", "| --- | --- |",
        f"| Status | **{status}** |",
        f"| Started | {started} |",
        f"| Duration | {seconds:.1f} s |",
        f"| Landing folder | `{spec['landing']}` |",
        "| Method | per file, one transaction: DROP, CREATE (all TEXT), COMMENT, COPY FROM STDIN "
        "(CSV, header; .gz decompressed on the fly), ANALYZE |",
        f"| Tables | {len(results)} loaded; {sum(r['db_rows'] or 0 for r in results):,} rows |",
        f"| Tables in schema not produced by this configuration | {', '.join(extra) if extra else 'none'} |", "",
        "| Table | Source file | SHA-256 vs Week 1 | Columns | File records | Database rows | Week 1 rows | Result |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: | --- |"]
    for r in results:
        lines.append(f"| {r['table']} | `{r['file']}` | {'match' if r['sha_ok'] else 'MISMATCH'} | {r['columns']} | "
                     f"{r['records']:,} | {'-' if r['db_rows'] is None else format(r['db_rows'], ',')} | "
                     f"{'-' if r['week1'] is None else format(r['week1'], ',')} | "
                     f"{'PASS' if r['ok'] else 'FAIL: ' + (r['problem'] or 'count mismatch')} |")
    evidence = EVIDENCE_DIR / f"staging_{schema}.md"
    evidence.parent.mkdir(parents=True, exist_ok=True)
    with evidence.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(lines) + "\n")

    total = sum(r["db_rows"] or 0 for r in results)
    print(f"\n{status}: {sum(r['ok'] for r in results)}/{len(results)} tables, {total:,} rows in {seconds:.1f}s. "
          f"Evidence -> {evidence.relative_to(REPO_ROOT).as_posix()}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
