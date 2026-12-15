"""Bronze ingestion: landing CSV or FHIR NDJSON files → Parquet with ingestion metadata (config/lakehouse/bronze.yaml).

Usage (Spark container):
    python3.11 -m omop_lakehouse.ingestion.bronze --source mimic_iv_demo
    python3.11 -m omop_lakehouse.ingestion.bronze --source mimic_iv_demo --tables admissions patients --force
    python3.11 -m omop_lakehouse.ingestion.bronze --source mimic_iv_fhir_demo

Per file: SHA-256 checked against the download manifest → skipped if that SHA-256 is already in the ledger (unless
--force) → read (see formats) → ingestion columns added → written to data/bronze/<source>/<table>/_run_id=<run id>/
→ read back and counted → rows must equal the Week 1 row count → ledger entry. Evidence (counts only):
docs/evidence/bronze_<source>.md. Run manifest and JSON log: data/_runs/.

Formats (`format` in the source config, default csv):
- csv: read as text with the configured CSV options; every source column kept as text.
- ndjson: FHIR bulk-data NDJSON, one resource per line. Each line is kept as the raw JSON text (`resource_json`),
  with `resource_type` and `resource_id` extracted and `_source_line` (1-based line number) for lineage. Every
  non-blank line must be a JSON object with resourceType and id, and a file must hold exactly one resourceType.
  Duplicate ids are counted and reported, not removed: deduplication is a Silver decision.

File entries in the config: `glob` (one table per matching file, named from `table` with {stem}: the file name
before its first dot, lower-cased, or {snake}: the same name in snake_case, e.g. MimicEncounterED → mimic_encounter_ed),
`path` (one file, one table) or `archive` (csv only: a .zip holding exactly one CSV; the zip's SHA-256 is the one
checked against the manifest, the CSV is extracted to a temporary folder under data/bronze/<source>/_extract/ with
zipfile's CRC-32 check, read, and the temporary copy deleted).

Deliveries (csv only; `deliveries: <folder under landing>` in place of files/manifest/rowcounts): a source that
sends change sets. Each subfolder is one delivery with a delivery.json:
    {"delivery_id": "D001", "extracted_at": "2010-01-15T00:00:00Z",
     "files": [{"path": "claims.csv", "table": "claims", "sha256": "<hex>", "rows": 3}]}
The delivery's SHA-256 and row counts take the place of the download manifest and the Week 1 counts. Deliveries are
ingested in delivery_id order; each file becomes its own batch `_run_id=<run id>-<delivery id>`, and its ledger entry
records delivery_id and extracted_at (UTC), which incremental Silver tables use as the version time (ADR-011). Once
a file of a table fails, later deliveries of that table are not ingested in that run, so the ledger keeps the
delivery order.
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
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from omop_lakehouse.common import lake
from omop_lakehouse.common.paths import layer_path, repo_root
from omop_lakehouse.common.runlog import RunContext, utc_now
from omop_lakehouse.common.spark import get_spark

COLUMN_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
INGESTION_COLUMNS = ("_source_file", "_source_sha256", "_ingested_at")
FORMATS = ("csv", "ndjson")
NDJSON_COLUMNS = ("resource_type", "resource_id", "resource_json")
CAMEL_BOUNDARY = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")
DELIVERY_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
DELIVERY_FILE = "delivery.json"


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
    delivery_id: str | None = None
    extracted_at: str | None = None     # UTC, ISO 8601 with Z


def batch_id(run: RunContext, f: SourceFile) -> str:
    """The Bronze batch of a file: the run id, plus the delivery id for a delivery (one run can ingest several)."""
    return f"{run.run_id}-{f.delivery_id}" if f.delivery_id else run.run_id


def snake_case(name: str) -> str:
    """CamelCase file stem to snake_case: MimicObservationVitalSignsED → mimic_observation_vital_signs_ed."""
    return CAMEL_BOUNDARY.sub("_", name).lower()


def source_format(cfg: dict[str, Any]) -> str:
    return cfg.get("format", "csv")


def load_config(source: str) -> dict[str, Any]:
    config = yaml.safe_load((repo_root() / "config" / "lakehouse" / "bronze.yaml").read_text(encoding="utf-8"))
    if source not in config["sources"]:
        raise BronzeError(f"source {source!r} is not configured in config/lakehouse/bronze.yaml")
    cfg = config["sources"][source]
    if source_format(cfg) not in FORMATS:
        raise BronzeError(f"source {source!r}: format must be one of {FORMATS}, not {source_format(cfg)!r}")
    if source_format(cfg) == "csv" and "csv" not in cfg:
        raise BronzeError(f"source {source!r}: csv options are missing")
    if "deliveries" in cfg:
        mixed = sorted({"files", "manifest", "rowcounts"} & set(cfg))
        if mixed or source_format(cfg) != "csv":
            raise BronzeError(f"source {source!r}: deliveries are for csv sources and replace files, manifest and "
                              f"rowcounts (found {mixed or source_format(cfg)})")
    return cfg


def utc_iso(value: Any, where: str) -> str:
    """An ISO 8601 time with a zone, as UTC `YYYY-MM-DDTHH:MM:SSZ`."""
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        parsed = None
    if parsed is None or parsed.tzinfo is None:
        raise BronzeError(f"{where}: extracted_at must be an ISO 8601 time with a zone, got {value!r}")
    return parsed.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def plan_deliveries(cfg: dict[str, Any]) -> list[SourceFile]:
    """The files of every delivery, in delivery_id order, with the delivery's SHA-256 and row count."""
    landing = repo_root() / cfg["landing"]
    folder = landing / cfg["deliveries"]
    if not folder.is_dir():
        raise BronzeError(f"no deliveries folder {cfg['landing']}/{cfg['deliveries']}")
    files: list[SourceFile] = []
    for path in sorted(p for p in folder.iterdir() if p.is_dir()):
        where = f"{cfg['deliveries']}/{path.name}/{DELIVERY_FILE}"
        if not (path / DELIVERY_FILE).is_file():
            raise BronzeError(f"{where} is missing")
        doc = json.loads((path / DELIVERY_FILE).read_text(encoding="utf-8"))
        delivery_id = doc.get("delivery_id")
        if delivery_id != path.name or not DELIVERY_ID.match(path.name):
            raise BronzeError(f"{where}: delivery_id {delivery_id!r} must equal the folder name and use letters, "
                              "digits, '_', '.' or '-'")
        extracted_at = utc_iso(doc.get("extracted_at"), where)
        tables = []
        for item in doc.get("files") or []:
            rel = Path(str(item.get("path", "")))
            if not item.get("path") or rel.is_absolute() or ".." in rel.parts:
                raise BronzeError(f"{where}: file path {item.get('path')!r} must be inside the delivery folder")
            if not COLUMN_NAME.match(str(item.get("table", ""))) or not isinstance(item.get("rows"), int):
                raise BronzeError(f"{where}: every file needs a table name (lower-case, digits, '_') and integer rows")
            if item["rows"] < 1:
                raise BronzeError(f"{where}: {item['path']} has no rows (leave a table without changes out of the "
                                  "delivery)")
            tables.append(item["table"])
            files.append(SourceFile(item["table"], (path / rel).relative_to(landing).as_posix(), path / rel,
                                    item.get("sha256"), item["rows"], delivery_id=delivery_id,
                                    extracted_at=extracted_at))
        if not tables or len(set(tables)) != len(tables):
            raise BronzeError(f"{where}: needs files, at most one per table")
    missing = [f.rel_path for f in files if not f.path.is_file()]
    if missing:
        raise BronzeError(f"delivered files not found under {cfg['landing']}: {missing}")
    if not files:
        raise BronzeError(f"no deliveries under {cfg['landing']}/{cfg['deliveries']}")
    return files


def plan(cfg: dict[str, Any]) -> list[SourceFile]:
    """The files to ingest, with their manifest SHA-256 and Week 1 row count."""
    if "deliveries" in cfg:
        return plan_deliveries(cfg)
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
                stem = path.name.split(".")[0]
                table = item["table"].format(stem=stem.lower(), snake=snake_case(stem))
                files.append(SourceFile(table, rel, path, manifest.get(rel), rowcounts.get(rel)))
        elif "path" in item:
            files.append(SourceFile(item["table"], item["path"], landing / item["path"], manifest.get(item["path"]),
                                    rowcounts.get(item["path"])))
        elif "archive" in item:
            if source_format(cfg) != "csv":
                raise BronzeError(f"archive entries are for csv sources only: {item}")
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
    result["sha_check"] = "match" if f.manifest_sha256 == sha else (
        "not in manifest" if not f.manifest_sha256 else "MISMATCH")
    if result["sha_check"] != "match":
        where = f"delivery {f.delivery_id} (delivery.json)" if f.delivery_id else "the manifest"
        raise BronzeError(f"SHA-256 check against {where}: {result['sha_check']}")
    if f.expected_rows is None:
        raise BronzeError("no Week 1 row count for this file (run scripts/validate_sources.py)")
    previous = [e for e in ledger if e["table"] == f.table]
    done = next((e for e in previous if e["sha256"] == sha), None)
    if done and not force:
        result.update(status="skipped", rows=done["rows"], columns=len(done["columns"]), run_id=done["run_id"],
                      note=f"already ingested in batch {done['run_id']}")
        return

    if source_format(cfg) == "ndjson":
        write_ndjson_batch(spark, run, source, f, sha, ledger, previous, result)
        return
    extract_dir = layer_path("bronze", source) / "_extract" / f"{batch_id(run, f)}_{f.table}"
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
    notes = []
    if renamed:
        notes.append(f"column names lower-cased: {', '.join(renamed)}" if len(renamed) <= 8 else
                     f"{len(renamed)} of {len(columns)} column names lower-cased")
    write_and_record(spark, run, source, f, sha, df, columns, ledger, previous, result, notes,
                     {"renamed_columns": renamed})


def numbered_lines(spark: SparkSession, path: Path) -> DataFrame:
    """The file's lines (column `value`, line terminator removed) with `_source_line`, the 1-based line number.

    spark.read.text decompresses .gz by extension. A .gz file cannot be split, so it is read as one partition, where
    monotonically_increasing_id() is 0, 1, 2, ... in file order: no sort needed. A plain file larger than
    spark.sql.files.maxPartitionBytes is split into partitions that come in file order and whose ids increase with
    the partition index, so ordering by the id numbers the lines; that window moves all rows to one partition, which
    is acceptable for a file small enough to keep its line numbers.
    """
    lines = spark.read.text(str(path))
    if lines.rdd.getNumPartitions() == 1:
        return lines.withColumn("_source_line", F.monotonically_increasing_id() + 1)
    return (lines.withColumn("_order", F.monotonically_increasing_id())
            .withColumn("_source_line", F.row_number().over(Window.orderBy("_order")).cast("long"))
            .drop("_order"))


def write_ndjson_batch(spark: SparkSession, run: RunContext, source: str, f: SourceFile, sha: str,
                       ledger: list[dict[str, Any]], previous: list[dict[str, Any]], result: dict[str, Any]) -> None:
    """One FHIR resource per line → resource_type, resource_id, the raw JSON text and its 1-based line number.

    The JSON is not parsed into a Spark schema here: FHIR resources are nested and vary from row to row, and schema
    inference would turn FHIR decimals into doubles. Keeping the exact text lets Silver re-parse it at any time.
    """
    lines = numbered_lines(spark, f.path)
    blank = F.trim("value") == ""
    parsed = lines.select(F.get_json_object("value", "$.resourceType").alias("resource_type"),
                          F.get_json_object("value", "$.id").alias("resource_id"),
                          F.col("value").alias("resource_json"), "_source_line", blank.alias("_blank"))
    bad = ~F.col("_blank") & (F.col("resource_type").isNull() | F.col("resource_id").isNull())
    stats = parsed.agg(
        F.sum(F.when(~F.col("_blank"), 1).otherwise(0)).alias("rows"),
        F.sum(F.when(F.col("_blank"), 1).otherwise(0)).alias("blank"),
        F.sum(F.when(bad, 1).otherwise(0)).alias("bad"),
        F.min(F.when(bad, F.col("_source_line"))).alias("first_bad"),
        F.collect_set("resource_type").alias("types"),
        F.countDistinct("resource_id").alias("distinct_ids"),
    ).first()
    result["columns"] = len(NDJSON_COLUMNS)
    if stats["bad"]:
        raise BronzeError(f"{stats['bad']:,} line(s) are not JSON objects with resourceType and id "
                          f"(first at line {stats['first_bad']:,})")
    types = sorted(stats["types"])
    if len(types) != 1:
        raise BronzeError(f"expected one resourceType per file (FHIR bulk data), found {types or 'none'}")
    rows = stats["rows"] or 0
    duplicates = rows - stats["distinct_ids"]
    notes = [f"resourceType {types[0]}"]
    if duplicates:
        notes.append(f"{duplicates:,} duplicate id(s) kept (deduplication is a Silver decision)")
    if stats["blank"]:
        notes.append(f"{stats['blank']:,} blank line(s) skipped")
    df = parsed.filter(~F.col("_blank")).select(*NDJSON_COLUMNS, "_source_line")
    write_and_record(spark, run, source, f, sha, df, list(NDJSON_COLUMNS), ledger, previous, result, notes,
                     {"renamed_columns": [], "resource_type": types[0], "duplicate_ids": duplicates})


def write_and_record(spark: SparkSession, run: RunContext, source: str, f: SourceFile, sha: str, df: DataFrame,
                     columns: list[str], ledger: list[dict[str, Any]], previous: list[dict[str, Any]],
                     result: dict[str, Any], notes: list[str], extra: dict[str, Any]) -> None:
    """Add the ingestion columns, write the batch, check its row count against Week 1, and record it in the ledger."""
    ingested_at = run.started_at
    batch = batch_id(run, f)
    out = (df.withColumn("_source_file", F.lit(f.rel_path))
             .withColumn("_source_sha256", F.lit(sha))
             .withColumn("_ingested_at", F.lit(ingested_at).cast("timestamp"))
             .withColumn("_run_id", F.lit(batch)))
    table_dir = layer_path("bronze", source, f.table)
    batch_dir = table_dir / f"_run_id={batch}"
    if batch_dir.exists():
        raise BronzeError(f"batch folder {batch_dir.name} already exists")
    try:
        out.coalesce(1).write.mode("append").partitionBy("_run_id").parquet(str(table_dir))
        written = spark.read.parquet(str(batch_dir)).count()
        result["rows"] = written
        if written != f.expected_rows:
            expected = f"delivery {f.delivery_id} row count" if f.delivery_id else "Week 1 row count"
            raise BronzeError(f"rows written {written:,} differ from the {expected} {f.expected_rows:,}")
    except Exception:
        shutil.rmtree(batch_dir, ignore_errors=True)
        raise
    schema_change = bool(previous) and previous[-1]["columns"] != columns
    entry = {"table": f.table, "file": f.rel_path, "sha256": sha, "rows": written, "columns": columns,
             "run_id": batch, "ingested_at": ingested_at, "path": batch_dir.relative_to(repo_root()).as_posix(),
             **extra}
    if f.delivery_id:
        entry.update(delivery_id=f.delivery_id, extracted_at=f.extracted_at)
    append_ledger(source, entry)
    ledger.append(entry)
    if schema_change:
        notes = ["schema differs from the previous batch", *notes]
    result.update(status="ingested", run_id=batch, note="; ".join(notes))


def fmt(n: int | None) -> str:
    return "-" if n is None else f"{n:,}"


def write_evidence(source: str, cfg: dict[str, Any], run: RunContext, results: list[dict[str, Any]]) -> Path:
    failed = [r for r in results if r["status"] == "FAIL"]
    rows = sum(r.get("rows") or 0 for r in results if r["status"] != "FAIL")
    if source_format(cfg) == "ndjson":
        data_columns = [*NDJSON_COLUMNS, "_source_line"]
        read_as = ("| Format | NDJSON (FHIR bulk data): one resource per line, kept as the raw JSON text; resourceType "
                   "and id extracted; one resourceType per file |")
    else:
        data_columns = []
        read_as = f"| CSV options | {', '.join(f'{k}={v!r}' for k, v in cfg['csv'].items())} |"
    target_columns = ", ".join(f"`{c}`" for c in (*data_columns, *INGESTION_COLUMNS))
    deliveries = "deliveries" in cfg
    if deliveries:
        checks = (f"| Source | `{cfg['landing']}/{cfg['deliveries']}/<delivery id>/`; SHA-256, row counts and "
                  f"extracted_at from each `{DELIVERY_FILE}`; ingested in delivery id order |")
    else:
        checks = (f"| Source | `{cfg['landing']}`; SHA-256 from `{cfg['manifest']}`; row counts from "
                  f"`{cfg['rowcounts']}` |")
    batch_dir = "_run_id=<run id>-<delivery id>" if deliveries else "_run_id=<run id>"
    lines = [
        f"# Bronze ingestion: `{source}`", "",
        f"Generated by `omop_lakehouse.ingestion.bronze` at {utc_now()} (UTC), overwritten on every run. Counts and "
        "hashes only; the Parquet files stay local (git-ignored).", "",
        "| Item | Value |", "| --- | --- |",
        f"| Status | **{'FAIL' if failed else 'PASS'}** |",
        f"| Run id | `{run.run_id}` (manifest `data/_runs/{run.run_id}.manifest.json`) |",
        f"| Code | package SHA-256 `{run.code_sha256[:16]}`; git HEAD at run time "
        f"`{(run.git_commit or 'unknown')[:12]}` (the package hash identifies the code even before it is committed) |",
        checks,
        f"| Target | `data/bronze/{source}/<table>/{batch_dir}/` (Parquet, "
        f"{'all source columns as text, plus ' if not data_columns else ''}{target_columns}) |",
        read_as,
        f"| Result | {len(results) - len(failed)}/{len(results)} files PASS, {rows:,} rows |", "",
        ("| Table | Source file | SHA-256 vs delivery | Columns | Delivered rows | Bronze rows | Status | Note |"
         if deliveries else
         "| Table | Source file | SHA-256 vs manifest | Columns | Week 1 rows | Bronze rows | Status | Note |"),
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
    failed: dict[str, str] = {}     # table -> the delivery that failed; its later deliveries wait
    for f in files:
        result: dict[str, Any] = {"table": f.table, "file": f.rel_path, "expected_rows": f.expected_rows}
        if f.delivery_id:
            result["delivery_id"] = f.delivery_id
            if f.table in failed:
                result.update(status="FAIL", note=f"not ingested: delivery {failed[f.table]} of this table failed "
                                                  "in this run (deliveries are ingested in order)")
                results.append(result)
                continue
        try:
            step = f"bronze:{f.table}@{f.delivery_id}" if f.delivery_id else f"bronze:{f.table}"
            with run.step(step, file=f.rel_path) as record:
                ingest_file(spark, run, source, cfg, f, ledger, force, result)
                record["outputs"] = {"rows": result["rows"], "status": result["status"], "sha256": result["sha256"]}
                record["metrics"] = {"expected_rows": f.expected_rows}
        except BronzeError as exc:
            result.update(status="FAIL", note=str(exc))
        except Exception as exc:  # noqa: BLE001 - one unreadable file must not stop the others; reported as FAIL
            first_line = str(exc).strip().splitlines()[0] if str(exc).strip() else ""
            result.update(status="FAIL", note=f"{type(exc).__name__}: {first_line[:200]}")
        if result["status"] == "FAIL" and f.delivery_id:
            failed[f.table] = f.delivery_id
        results.append(result)
    return results, run


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Bronze ingestion: landing CSV or FHIR NDJSON files to Parquet.")
    parser.add_argument("--source", required=True)
    parser.add_argument("--tables", nargs="+", help="only these bronze tables")
    parser.add_argument("--force", action="store_true", help="ingest again even if the SHA-256 is in the ledger")
    args = parser.parse_args(argv)
    spark = get_spark(f"bronze_{args.source}")
    results, run = run_bronze(spark, args.source, tables=args.tables, force=args.force)
    failed = [r for r in results if r["status"] == "FAIL"]
    width = max([20, *(len(r["table"]) for r in results)])
    for r in results:
        verdict = "FAIL" if r["status"] == "FAIL" else "PASS"
        print(f"{verdict}  {r['table']:<{width}} {r['status']:<9} rows {fmt(r.get('rows')):>9}  {r.get('note', '')}")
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
