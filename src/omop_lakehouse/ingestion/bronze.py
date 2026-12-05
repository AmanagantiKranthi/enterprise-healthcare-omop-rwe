"""Bronze ingestion: landing CSV files → Parquet with ingestion metadata (config/lakehouse/bronze.yaml).

Usage (Spark container):
    python3.11 -m omop_lakehouse.ingestion.bronze --source mimic_iv_demo
    python3.11 -m omop_lakehouse.ingestion.bronze --source mimic_iv_demo --tables admissions patients --force

Per file: SHA-256 checked against the download manifest → skipped if that SHA-256 is already in the ledger (unless
--force) → read as text with the configured CSV options → ingestion columns added → written to
data/bronze/<source>/<table>/_run_id=<run id>/ → read back and counted → rows must equal the Week 1 row count →
ledger entry. Evidence (counts only): docs/evidence/bronze_<source>.md. Run manifest and JSON log: data/_runs/.

File entries in the config: `glob` (one table per matching file, named from `table` with {stem}), `path` (one file,
one table) or `archive` (a .zip holding exactly one CSV; the zip's SHA-256 is the one checked against the manifest,
the CSV is extracted to a temporary folder under data/bronze/<source>/_extract/ with zipfile's CRC-32 check, read,
and the temporary copy deleted).
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import gzip
import hashlib
import json
import re
import shutil
import sys
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from omop_lakehouse.common import lake
from omop_lakehouse.common.paths import layer_path, repo_root
from omop_lakehouse.common.runlog import RunContext, utc_now
from omop_lakehouse.common.spark import get_spark

COLUMN_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
INGESTION_COLUMNS = ("_source_file", "_source_sha256", "_ingested_at")


class BronzeError(RuntimeError):
    """A file failed a bronze check; its batch is not kept."""


@dataclass(frozen=True)
class SourceFile:
    table: str
    rel_path: str           # relative to the landing folder, as in the manifests
    path: Path
    manifest_sha256: str | None
    expected_rows: int | None
    archive: bool = False   # a .zip holding exactly one CSV


def load_config(source: str) -> dict[str, Any]:
    config = yaml.safe_load((repo_root() / "config" / "lakehouse" / "bronze.yaml").read_text(encoding="utf-8"))
    if source not in config["sources"]:
        raise BronzeError(f"source {source!r} is not configured in config/lakehouse/bronze.yaml")
    return config["sources"][source]


def plan(cfg: dict[str, Any]) -> list[SourceFile]:
    """The files to ingest, with their manifest SHA-256 and Week 1 row count."""
    root = repo_root()
    landing = root / cfg["landing"]
    manifest_doc = json.loads((root / cfg["manifest"]).read_text(encoding="utf-8"))
    rowcount_doc = json.loads((root / cfg["rowcounts"]).read_text(encoding="utf-8"))
    manifest = {f["path"]: f["sha256"] for f in manifest_doc["files"]}
    rowcounts = {t["file"]: t["rows"] for t in rowcount_doc["tables"] if not t.get("container")}
    # Week 1 counted a zip's CSV under the zip's stem (`container`); there must be exactly one per zip.
    in_archive: dict[str, list[int]] = {}
    for t in rowcount_doc["tables"]:
        if t.get("container"):
            in_archive.setdefault(t["container"], []).append(t["rows"])
    files: list[SourceFile] = []
    for item in cfg["files"]:
        if "glob" in item:
            for path in sorted(landing.glob(item["glob"])):
                rel = path.relative_to(landing).as_posix()
                table = item["table"].format(stem=path.name.split(".")[0].lower())
                files.append(SourceFile(table, rel, path, manifest.get(rel), rowcounts.get(rel)))
        elif "path" in item:
            files.append(SourceFile(item["table"], item["path"], landing / item["path"], manifest.get(item["path"]),
                                    rowcounts.get(item["path"])))
        elif "archive" in item:
            counted = in_archive.get(Path(item["archive"]).stem, [])
            files.append(SourceFile(item["table"], item["archive"], landing / item["archive"],
                                    manifest.get(item["archive"]), counted[0] if len(counted) == 1 else None,
                                    archive=True))
        else:
            raise BronzeError(f"file entry needs glob, path or archive: {item}")
    missing = [f.rel_path for f in files if not f.path.is_file()]
    if missing:
        raise BronzeError(f"configured files not found under {cfg['landing']}: {missing}")
    tables = [f.table for f in files]
    duplicates = sorted({t for t in tables if tables.count(t) > 1})
    if duplicates:
        raise BronzeError(f"two files map to the same bronze table: {duplicates}")
    if not files:
        raise BronzeError(f"no files match {cfg['files']} under {cfg['landing']}")
    return files


def extract_single_csv(archive: Path, target_dir: Path) -> Path:
    """Extract the one CSV of a zip (zipfile checks each member's CRC-32 while reading); fail on anything else."""
    with zipfile.ZipFile(archive) as zf:
        members = [m for m in zf.infolist() if not m.is_dir() and not m.filename.startswith("__MACOSX/")]
        if len(members) != 1 or not members[0].filename.lower().endswith(".csv"):
            raise BronzeError(f"{archive.name}: expected exactly one CSV, found {[m.filename for m in members]}")
        member = members[0]
        target_dir.mkdir(parents=True, exist_ok=True)
        out = target_dir / Path(member.filename).name
        with zf.open(member) as src, out.open("wb") as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
        return out


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def read_header(path: Path, encoding: str) -> list[str]:
    """The file's header record as written (Spark would de-duplicate repeated names silently)."""
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding=encoding, newline="") as handle:
        return next(csv.reader(handle), [])


def ledger_path(source: str) -> Path:
    return layer_path("bronze", source) / "_ledger.jsonl"


def read_ledger(source: str) -> list[dict[str, Any]]:
    location = lake.join(lake.root("bronze", source), "_ledger.jsonl")
    if not lake.exists(location):
        return []
    return [json.loads(line) for line in lake.read_text(location).splitlines() if line.strip()]


def append_ledger(source: str, entry: dict[str, Any]) -> None:
    path = ledger_path(source)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as handle:
        handle.write(json.dumps(entry, sort_keys=True) + "\n")


def ingest_file(spark: SparkSession, run: RunContext, source: str, cfg: dict[str, Any], f: SourceFile,
                ledger: list[dict[str, Any]], force: bool, result: dict[str, Any]) -> None:
    """Ingest one file, filling `result`; raises BronzeError (batch removed) when a check fails."""
    sha = sha256_of(f.path)
    result["sha256"] = sha
    result["sha_check"] = "match" if f.manifest_sha256 == sha else ("not in manifest" if not f.manifest_sha256
                                                                    else "MISMATCH")
    if result["sha_check"] != "match":
        raise BronzeError(f"SHA-256 check: {result['sha_check']}")
    if f.expected_rows is None:
        raise BronzeError("no Week 1 row count for this file (run scripts/validate_sources.py)")
    previous = [e for e in ledger if e["table"] == f.table]
    done = next((e for e in previous if e["sha256"] == sha), None)
    if done and not force:
        result.update(status="skipped", rows=done["rows"], columns=len(done["columns"]), run_id=done["run_id"],
                      note=f"already ingested in run {done['run_id']}")
        return

    extract_dir = layer_path("bronze", source) / "_extract" / f"{run.run_id}_{f.table}"
    try:
        csv_path = extract_single_csv(f.path, extract_dir) if f.archive else f.path
        write_batch(spark, run, source, cfg, f, sha, csv_path, ledger, previous, result)
    finally:
        shutil.rmtree(extract_dir, ignore_errors=True)
        with contextlib.suppress(OSError):          # the _extract folder itself, once empty
            extract_dir.parent.rmdir()


def write_batch(spark: SparkSession, run: RunContext, source: str, cfg: dict[str, Any], f: SourceFile, sha: str,
                csv_path: Path, ledger: list[dict[str, Any]], previous: list[dict[str, Any]],
                result: dict[str, Any]) -> None:
    header = read_header(csv_path, cfg["csv"].get("encoding", "UTF-8"))
    # Column names are lower-cased (some MIMIC-IV headers mix cases); values are never changed.
    columns = [h.strip().lower() for h in header]
    renamed = [h for h, c in zip(header, columns, strict=True) if h != c]
    result["columns"] = len(columns)
    bad = [c for c in columns if not COLUMN_NAME.match(c)]
    if not columns or bad or len(set(columns)) != len(columns):
        raise BronzeError(f"unusable column names: {bad or 'empty or duplicates after lower-casing'}")
    df = spark.read.options(**{k: str(v).lower() if isinstance(v, bool) else str(v)
                               for k, v in cfg["csv"].items()}).csv(str(csv_path))
    if len(df.columns) != len(columns):
        raise BronzeError(f"Spark read {len(df.columns)} columns, the header has {len(columns)}")
    df = df.toDF(*columns)
    if any(dtype != "string" for _, dtype in df.dtypes):
        raise BronzeError("bronze columns must be text")
    ingested_at = run.started_at
    out = (df.withColumn("_source_file", F.lit(f.rel_path))
             .withColumn("_source_sha256", F.lit(sha))
             .withColumn("_ingested_at", F.lit(ingested_at).cast("timestamp"))
             .withColumn("_run_id", F.lit(run.run_id)))
    table_dir = layer_path("bronze", source, f.table)
    batch_dir = table_dir / f"_run_id={run.run_id}"
    try:
        out.coalesce(1).write.mode("append").partitionBy("_run_id").parquet(str(table_dir))
        written = spark.read.parquet(str(batch_dir)).count()
        result["rows"] = written
        if written != f.expected_rows:
            raise BronzeError(f"rows written {written:,} differ from the Week 1 row count {f.expected_rows:,}")
    except Exception:
        shutil.rmtree(batch_dir, ignore_errors=True)
        raise
    schema_change = bool(previous) and previous[-1]["columns"] != columns
    entry = {"table": f.table, "file": f.rel_path, "sha256": sha, "rows": written, "columns": columns,
             "renamed_columns": renamed, "run_id": run.run_id, "ingested_at": ingested_at,
             "path": batch_dir.relative_to(repo_root()).as_posix()}
    append_ledger(source, entry)
    ledger.append(entry)
    notes = ["schema differs from the previous batch"] if schema_change else []
    if renamed:
        notes.append(f"column names lower-cased: {', '.join(renamed)}" if len(renamed) <= 8 else
                     f"{len(renamed)} of {len(columns)} column names lower-cased")
    result.update(status="ingested", run_id=run.run_id, note="; ".join(notes))


def fmt(n: int | None) -> str:
    return "-" if n is None else f"{n:,}"


def write_evidence(source: str, cfg: dict[str, Any], run: RunContext, results: list[dict[str, Any]]) -> Path:
    failed = [r for r in results if r["status"] == "FAIL"]
    rows = sum(r.get("rows") or 0 for r in results if r["status"] != "FAIL")
    lines = [
        f"# Bronze ingestion: `{source}`", "",
        f"Generated by `omop_lakehouse.ingestion.bronze` at {utc_now()} (UTC), overwritten on every run. Counts and "
        "hashes only; the Parquet files stay local (git-ignored).", "",
        "| Item | Value |", "| --- | --- |",
        f"| Status | **{'FAIL' if failed else 'PASS'}** |",
        f"| Run id | `{run.run_id}` (manifest `data/_runs/{run.run_id}.manifest.json`) |",
        f"| Code | package SHA-256 `{run.code_sha256[:16]}`; git HEAD at run time "
        f"`{(run.git_commit or 'unknown')[:12]}` (the package hash identifies the code even before it is committed) |",
        f"| Source | `{cfg['landing']}`; SHA-256 from `{cfg['manifest']}`; row counts from `{cfg['rowcounts']}` |",
        f"| Target | `data/bronze/{source}/<table>/_run_id=<run id>/` (Parquet, all source columns as text, plus "
        f"{', '.join(f'`{c}`' for c in INGESTION_COLUMNS)}) |",
        f"| CSV options | {', '.join(f'{k}={v!r}' for k, v in cfg['csv'].items())} |",
        f"| Result | {len(results) - len(failed)}/{len(results)} files PASS, {rows:,} rows |", "",
        "| Table | Source file | SHA-256 vs manifest | Columns | Week 1 rows | Bronze rows | Status | Note |",
        "| --- | --- | --- | ---: | ---: | ---: | --- | --- |"]
    for r in results:
        lines.append(f"| {r['table']} | `{r['file']}` | {r.get('sha_check', '-')} | {r.get('columns', '-')} | "
                     f"{fmt(r['expected_rows'])} | {fmt(r.get('rows'))} | {r['status']} | {r.get('note', '')} |")
    path = repo_root() / "docs" / "evidence" / f"bronze_{source}.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(lines) + "\n")
    return path


def run_bronze(spark: SparkSession, source: str, *, tables: list[str] | None = None, force: bool = False,
               run: RunContext | None = None) -> tuple[list[dict[str, Any]], RunContext]:
    run = run or RunContext(f"bronze_{source}")
    cfg = load_config(source)
    files = [f for f in plan(cfg) if not tables or f.table in tables]
    unknown = sorted(set(tables or []) - {f.table for f in files})
    if unknown:
        raise BronzeError(f"unknown tables: {unknown}")
    ledger = read_ledger(source)
    results = []
    for f in files:
        result: dict[str, Any] = {"table": f.table, "file": f.rel_path, "expected_rows": f.expected_rows}
        try:
            with run.step(f"bronze:{f.table}", file=f.rel_path) as record:
                ingest_file(spark, run, source, cfg, f, ledger, force, result)
                record["outputs"] = {"rows": result["rows"], "status": result["status"], "sha256": result["sha256"]}
                record["metrics"] = {"expected_rows": f.expected_rows}
        except BronzeError as exc:
            result.update(status="FAIL", note=str(exc))
        except Exception as exc:  # noqa: BLE001 - one unreadable file must not stop the others; reported as FAIL
            first_line = str(exc).strip().splitlines()[0] if str(exc).strip() else ""
            result.update(status="FAIL", note=f"{type(exc).__name__}: {first_line[:200]}")
        results.append(result)
    return results, run


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Bronze ingestion: landing CSV files to Parquet.")
    parser.add_argument("--source", required=True)
    parser.add_argument("--tables", nargs="+", help="only these bronze tables")
    parser.add_argument("--force", action="store_true", help="ingest again even if the SHA-256 is in the ledger")
    args = parser.parse_args(argv)
    spark = get_spark(f"bronze_{args.source}")
    results, run = run_bronze(spark, args.source, tables=args.tables, force=args.force)
    failed = [r for r in results if r["status"] == "FAIL"]
    for r in results:
        verdict = "FAIL" if r["status"] == "FAIL" else "PASS"
        print(f"{verdict}  {r['table']:<20} {r['status']:<9} rows {fmt(r.get('rows')):>9}  {r.get('note', '')}")
    evidence = write_evidence(args.source, load_config(args.source), run, results)
    manifest = run.finish("failed" if failed else "succeeded")
    total = sum(r.get("rows") or 0 for r in results if r["status"] != "FAIL")
    print(f"\n{'FAIL' if failed else 'PASS'}: {len(results) - len(failed)}/{len(results)} files, {total:,} rows. "
          f"Evidence -> {evidence.relative_to(repo_root()).as_posix()}; run manifest -> "
          f"{manifest.relative_to(repo_root()).as_posix()}")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
