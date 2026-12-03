"""Silver: Bronze text → typed, validated, de-duplicated rows (config/lakehouse/silver.yaml).

Usage (Spark container):
    python3.11 -m omop_lakehouse.silver.build --source mimic_iv_demo
    python3.11 -m omop_lakehouse.silver.build --source mimic_iv_demo --tables admissions diagnoses_icd

Per table, in config order: latest Bronze batch from the ledger → schema contract → strict typing → required
columns, key (exact duplicates, key conflicts), references, rules → rows with a reason go to quarantine (text as
received, with the reasons), the others to Silver → both written to temporary folders and read back →
silver + quarantine = bronze and the quarantine rate checked → published (folder swap) or discarded, so a failed
run leaves the previous Silver in place. Evidence (counts only): docs/evidence/silver_<source>.md.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import shutil
import sys
from functools import reduce
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from omop_lakehouse.common.paths import layer_path, repo_root
from omop_lakehouse.common.runlog import RunContext, utc_now
from omop_lakehouse.common.spark import get_spark
from omop_lakehouse.ingestion.bronze import read_ledger

TYPES = {"string", "smallint", "int", "bigint", "double", "date", "timestamp"}
SEVERITIES = {"quarantine", "warn"}
RAW = "__raw_"                                   # prefix of the text columns while typed columns are evaluated
LINEAGE = ("_source_file", "_source_sha256")     # carried over from Bronze


class SilverError(RuntimeError):
    """A table failed a Silver check; its new output is not published."""


def config_path() -> Path:
    return repo_root() / "config" / "lakehouse" / "silver.yaml"


def config_sha256() -> str:
    return hashlib.sha256(config_path().read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def load_config(source: str) -> dict[str, Any]:
    config = yaml.safe_load(config_path().read_text(encoding="utf-8"))
    if source not in (config.get("sources") or {}):
        raise SilverError(f"source {source!r} is not configured in config/lakehouse/silver.yaml")
    cfg = config["sources"][source]
    check_config(cfg)
    return cfg


def check_config(cfg: dict[str, Any]) -> None:
    """Fail fast on a config the job would misread."""
    for fmt in ("timestamp_format", "date_format"):
        if "'" in cfg[fmt]:
            raise SilverError(f"{fmt} must not contain a quote")
    earlier: list[str] = []
    for name, t in cfg["tables"].items():
        columns = t.get("columns") or {}
        bad = {c: ty for c, ty in columns.items() if ty not in TYPES}
        if not columns or bad:
            raise SilverError(f"{name}: columns missing or unknown types {bad}")
        if not t.get("key"):
            raise SilverError(f"{name}: key is required")
        for group in ("required", "key"):
            unknown = [c for c in t.get(group, []) if c not in columns]
            if unknown:
                raise SilverError(f"{name}: {group} names undeclared columns {unknown}")
        for ref in t.get("references", []):
            if ref["table"] not in earlier:
                raise SilverError(f"{name}: reference to {ref['table']!r} must name a table listed earlier")
            parent = cfg["tables"][ref["table"]]["columns"]
            missing = [c for c in ref["columns"] if c not in columns or c not in parent]
            if missing:
                raise SilverError(f"{name}: reference columns {missing} not declared in both tables")
        ids = [r["id"] for r in t.get("rules", [])]
        if len(ids) != len(set(ids)) or any(r.get("severity") not in SEVERITIES for r in t.get("rules", [])):
            raise SilverError(f"{name}: rule ids must be unique and severity one of {sorted(SEVERITIES)}")
        earlier.append(name)


def latest_batch(ledger: list[dict[str, Any]], table: str) -> dict[str, Any]:
    entries = [e for e in ledger if e["table"] == table]
    if not entries:
        raise SilverError(f"no Bronze batch for {table!r} (run the Bronze job first)")
    return entries[-1]


def parse(column: str, dtype: str, cfg: dict[str, Any]) -> Column:
    """Strict parse of one text column: a value that does not fit the type becomes NULL here and is caught by the
    invalid-value check (raw present, typed NULL)."""
    raw = f"`{RAW}{column}`"
    if dtype == "string":
        return F.col(RAW + column)
    if dtype == "timestamp":
        return F.expr(f"try_to_timestamp({raw}, '{cfg['timestamp_format']}')")
    if dtype == "date":
        return F.expr(f"try_to_timestamp({raw}, '{cfg['date_format']}')").cast("date")
    return F.expr(f"try_cast({raw} AS {dtype.upper()})")


def all_present(columns: list[str]) -> Column:
    return reduce(lambda a, b: a & b, [F.col(c).isNotNull() for c in columns])


def tags(items: list[Column]) -> Column:
    """Array of the non-NULL tags (the leading NULL keeps the element type string when the list is empty)."""
    return F.filter(F.array(F.lit(None).cast("string"), *items), lambda x: x.isNotNull())


def evaluate(bronze: DataFrame, t: dict[str, Any], cfg: dict[str, Any], parents: dict[str, DataFrame]) -> DataFrame:
    """One row per Bronze row: text columns (RAW prefix), typed columns, `_row_hash`, `_reasons` (quarantine) and
    `_dq_warnings`."""
    columns: dict[str, str] = t["columns"]
    df = bronze.select(*[F.col(c).alias(RAW + c) for c in columns], *LINEAGE)
    df = df.select("*", *[parse(c, ty, cfg).alias(c) for c, ty in columns.items()])
    # Row identity: hash of the text as received (also the change-detection key between snapshots).
    df = df.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*[F.col(RAW + c).alias(c) for c in columns])), 256))

    reasons: list[Column] = []
    for c, ty in columns.items():
        if ty != "string":
            reasons.append(F.when(F.col(RAW + c).isNotNull() & F.col(c).isNull(), F.lit(f"invalid_{ty}:{c}")))
    reasons += [F.when(F.col(RAW + c).isNull(), F.lit(f"missing:{c}")) for c in t.get("required", [])]

    key = t["key"]
    df = (df.withColumn("__versions", F.size(F.collect_set("_row_hash").over(Window.partitionBy(*key))))
            .withColumn("__copy", F.row_number().over(Window.partitionBy(*key, "_row_hash").orderBy("_source_file"))))
    reasons.append(F.when(all_present(key) & (F.col("__versions") > 1), F.lit("key_conflict")))
    reasons.append(F.when(all_present(key) & (F.col("__versions") == 1) & (F.col("__copy") > 1),
                          F.lit("exact_duplicate")))

    for i, ref in enumerate(t.get("references", [])):
        cols = ref["columns"]
        found = parents[ref["table"]].select(*cols).distinct().withColumn(f"__ref{i}", F.lit(True))
        df = df.join(found, on=cols, how="left")
        reasons.append(F.when(all_present(cols) & F.col(f"__ref{i}").isNull(),
                              F.lit(f"orphan:{'+'.join(cols)}->{ref['table']}")))

    warnings: list[Column] = []
    for rule in t.get("rules", []):
        failed = ~F.coalesce(F.expr(rule["check"]), F.lit(True))
        (reasons if rule["severity"] == "quarantine" else warnings).append(F.when(failed, F.lit(rule["id"])))
    return df.withColumn("_reasons", tags(reasons)).withColumn("_dq_warnings", tags(warnings))


def counts(df: DataFrame, column: str) -> dict[str, int]:
    rows = df.select(F.explode(column).alias("tag")).groupBy("tag").count().collect()
    return {r["tag"]: r["count"] for r in sorted(rows, key=lambda r: r["tag"])}


def fingerprint(df: DataFrame) -> str:
    """Order-independent content fingerprint of a Silver table (row count + sum of 60-bit row-hash prefixes)."""
    row = df.agg(F.count(F.lit(1)).alias("n"),
                 F.sum(F.conv(F.substring("_row_hash", 1, 15), 16, 10).cast("decimal(38,0)")).alias("s")).first()
    return hashlib.sha256(f"{row['n']}:{row['s'] or 0}".encode()).hexdigest()[:16]


def staging_dir(layer: str, source: str, run_id: str) -> Path:
    """Where a run writes new tables before the swap: <layer>/<source>/_staging/<run id>/<table>. The table folder
    keeps its plain name because Spark warns about (and may skip) paths whose name starts with '.' or '_'."""
    return layer_path(layer, source) / "_staging" / run_id


def drop_staging(layer: str, source: str, run_id: str) -> None:
    run_dir = staging_dir(layer, source, run_id)
    shutil.rmtree(run_dir, ignore_errors=True)
    with contextlib.suppress(OSError):          # removed only when no other run is staging
        run_dir.parent.rmdir()


def publish(tmp: Path, final: Path) -> None:
    """Swap the new folder in; the previous one is moved into the staging folder and removed with it."""
    if final.exists():
        final.rename(tmp.parent / f"previous-{final.name}")
    tmp.rename(final)


def build_table(spark: SparkSession, run: RunContext, source: str, cfg: dict[str, Any], table: str,
                ledger: list[dict[str, Any]], parents: dict[str, DataFrame], result: dict[str, Any]) -> None:
    t = cfg["tables"][table]
    batch = latest_batch(ledger, table)
    result.update(bronze_run_id=batch["run_id"], bronze_rows=batch["rows"])
    bronze = spark.read.parquet(str(repo_root() / batch["path"]))
    data_columns = [c for c in bronze.columns if not c.startswith("_")]
    new = [c for c in data_columns if c not in t["columns"]]
    missing = [c for c in t["columns"] if c not in data_columns]
    if new or missing:
        raise SilverError(f"schema contract: new columns {new}, missing columns {missing}")
    bronze_rows = bronze.count()
    if bronze_rows != batch["rows"]:
        raise SilverError(f"Bronze batch has {bronze_rows:,} rows, the ledger recorded {batch['rows']:,}")

    evaluated = evaluate(bronze, t, cfg, parents).persist()
    stamp = [F.lit(batch["run_id"]).alias("_bronze_run_id"), F.lit(run.run_id).alias("_silver_run_id")]
    silver = evaluated.where(F.size("_reasons") == 0).select(
        *t["columns"], "_dq_warnings", "_row_hash", *LINEAGE, *stamp)
    quarantine = evaluated.where(F.size("_reasons") > 0).select(
        *[F.col(RAW + c).alias(c) for c in t["columns"]], "_reasons", "_dq_warnings", "_row_hash", *LINEAGE, *stamp)
    files = int(t.get("files", 1))
    tmp_silver = staging_dir("silver", source, run.run_id) / table
    tmp_quarantine = staging_dir("quarantine", source, run.run_id) / table
    try:
        silver.coalesce(files).write.mode("errorifexists").parquet(str(tmp_silver))
        quarantine.coalesce(1).write.mode("errorifexists").parquet(str(tmp_quarantine))
        written = spark.read.parquet(str(tmp_silver))
        silver_rows = written.count()
        quarantine_rows = spark.read.parquet(str(tmp_quarantine)).count()
        rate = quarantine_rows / bronze_rows if bronze_rows else 0.0
        result.update(silver_rows=silver_rows, quarantine_rows=quarantine_rows, rate=rate,
                      reasons=counts(evaluated, "_reasons"), warnings=counts(evaluated, "_dq_warnings"),
                      fingerprint=fingerprint(written))
        if silver_rows + quarantine_rows != bronze_rows:
            raise SilverError(f"silver {silver_rows:,} + quarantine {quarantine_rows:,} != bronze {bronze_rows:,}")
        if rate > cfg["max_quarantine_rate"]:
            raise SilverError(f"quarantine rate {rate:.2%} above {cfg['max_quarantine_rate']:.2%}; not published")
        lineage = {"source": source, "table": table, "silver_run_id": run.run_id, "bronze_run_id": batch["run_id"],
                   "bronze_file": batch["file"], "bronze_sha256": batch["sha256"], "bronze_rows": bronze_rows,
                   "silver_rows": silver_rows, "quarantine_rows": quarantine_rows,
                   "fingerprint": result["fingerprint"], "config_sha256": config_sha256(),
                   "code_sha256": run.code_sha256, "built_at": utc_now()}
        (tmp_silver / "_lineage.json").write_text(json.dumps(lineage, indent=2) + "\n", encoding="utf-8")
        publish(tmp_quarantine, layer_path("quarantine", source, table))
        publish(tmp_silver, layer_path("silver", source, table))
    finally:
        evaluated.unpersist()
        for layer in ("silver", "quarantine"):
            drop_staging(layer, source, run.run_id)
    parents[table] = spark.read.parquet(str(layer_path("silver", source, table)))
    result["status"] = "PASS"


def parent_tables(spark: SparkSession, source: str, cfg: dict[str, Any], selected: list[str],
                  parents: dict[str, DataFrame], table: str) -> None:
    """Make every referenced table available: from this run, or from the published Silver when not selected."""
    for ref in cfg["tables"][table].get("references", []):
        name = ref["table"]
        if name in parents:
            continue
        if name in selected:
            raise SilverError(f"referenced table {name!r} failed in this run")
        path = layer_path("silver", source, name)
        if not path.exists():
            raise SilverError(f"referenced table {name!r} has no Silver output yet")
        parents[name] = spark.read.parquet(str(path))


def run_silver(spark: SparkSession, source: str, *, tables: list[str] | None = None,
               run: RunContext | None = None) -> tuple[list[dict[str, Any]], RunContext]:
    run = run or RunContext(f"silver_{source}")
    cfg = load_config(source)
    unknown = sorted(set(tables or []) - set(cfg["tables"]))
    if unknown:
        raise SilverError(f"unknown tables: {unknown}")
    selected = [name for name in cfg["tables"] if not tables or name in tables]
    ledger = read_ledger(source)
    parents: dict[str, DataFrame] = {}
    results = []
    for table in selected:
        result: dict[str, Any] = {"table": table}
        try:
            with run.step(f"silver:{table}") as record:
                parent_tables(spark, source, cfg, selected, parents, table)
                build_table(spark, run, source, cfg, table, ledger, parents, result)
                record["inputs"] = {"bronze_run_id": result["bronze_run_id"], "bronze_rows": result["bronze_rows"]}
                record["outputs"] = {k: result[k] for k in ("silver_rows", "quarantine_rows", "fingerprint")}
                record["metrics"] = {"reasons": result["reasons"], "warnings": result["warnings"]}
        except SilverError as exc:
            result.update(status="FAIL", note=str(exc))
        except Exception as exc:  # noqa: BLE001 - one failing table must not hide the others; reported as FAIL
            first_line = str(exc).strip().splitlines()[0] if str(exc).strip() else ""
            result.update(status="FAIL", note=f"{type(exc).__name__}: {first_line[:200]}")
        results.append(result)
    return results, run


def fmt(n: int | None) -> str:
    return "-" if n is None else f"{n:,}"


def write_evidence(source: str, cfg: dict[str, Any], run: RunContext, results: list[dict[str, Any]]) -> Path:
    failed = [r for r in results if r["status"] == "FAIL"]
    lines = [
        f"# Silver: `{source}`", "",
        f"Generated by `omop_lakehouse.silver.build` at {utc_now()} (UTC), overwritten on every run. Counts only; "
        "the Parquet files stay local (git-ignored).", "",
        "| Item | Value |", "| --- | --- |",
        f"| Status | **{'FAIL' if failed else 'PASS'}** |",
        f"| Run id | `{run.run_id}` (manifest `data/_runs/{run.run_id}.manifest.json`) |",
        f"| Code | package SHA-256 `{run.code_sha256[:16]}`; git HEAD at run time "
        f"`{(run.git_commit or 'unknown')[:12]}` |",
        f"| Config | `config/lakehouse/silver.yaml` SHA-256 `{config_sha256()[:16]}` |",
        f"| Input | latest batch per table in `data/bronze/{source}/_ledger.jsonl` |",
        f"| Output | `data/silver/{source}/<table>/` (typed), `data/quarantine/{source}/<table>/` (text as "
        "received + `_reasons`); both carry `_row_hash`, `_dq_warnings`, Bronze lineage and run ids |",
        f"| Gate | silver + quarantine = bronze per table; quarantine rate <= {cfg['max_quarantine_rate']:.0%} |",
        f"| Result | {len(results) - len(failed)}/{len(results)} tables PASS |", "",
        "| Table | Bronze batch | Bronze rows | Silver rows | Quarantine rows | Balance | Quarantine % | Warnings | "
        "Fingerprint | Status | Note |",
        "| --- | --- | ---: | ---: | ---: | --- | ---: | ---: | --- | --- | --- |"]
    for r in results:
        balance = "-"
        if r.get("silver_rows") is not None:
            balance = "ok" if r["silver_rows"] + r["quarantine_rows"] == r["bronze_rows"] else "MISMATCH"
        rate = f"{r['rate']:.2%}" if r.get("rate") is not None else "-"
        warned = sum((r.get("warnings") or {}).values()) if r.get("warnings") is not None else None
        lines.append(f"| {r['table']} | `{r.get('bronze_run_id', '-')}` | {fmt(r.get('bronze_rows'))} | "
                     f"{fmt(r.get('silver_rows'))} | {fmt(r.get('quarantine_rows'))} | {balance} | {rate} | "
                     f"{fmt(warned)} | `{r.get('fingerprint', '-')}` | {r['status']} | {r.get('note', '')} |")
    lines += ["", "## Checks and rules (rows flagged; a row can carry more than one reason)", "",
              "| Table | Check | Severity | Definition | Rows flagged |", "| --- | --- | --- | --- | ---: |"]
    for r in results:
        t = cfg["tables"][r["table"]]
        reasons, warnings = r.get("reasons") or {}, r.get("warnings") or {}
        generic = [("invalid_<type>:<column>", "value does not parse as the declared type"),
                   ("missing:<column>", f"NULL in a required column ({', '.join(t.get('required', []))})"),
                   ("exact_duplicate", f"identical copy of a row (key {', '.join(t['key'])})"),
                   ("key_conflict", f"different rows with the same key ({', '.join(t['key'])})")]
        generic += [(f"orphan:{'+'.join(ref['columns'])}->{ref['table']}", f"no matching {ref['table']} row")
                    for ref in t.get("references", [])]
        evaluated = "reasons" in r
        for check, definition in generic:
            pattern = "<" in check
            n = sum(v for k, v in reasons.items() if k == check or (pattern and k.startswith(check.split("<")[0])))
            lines.append(f"| {r['table']} | `{check}` | quarantine | {definition} | {fmt(n if evaluated else None)} |")
        for rule in t.get("rules", []):
            n = (reasons if rule["severity"] == "quarantine" else warnings).get(rule["id"], 0)
            lines.append(f"| {r['table']} | `{rule['id']}` | {rule['severity']} | `{rule['check']}`: "
                         f"{rule.get('note', '')} | {fmt(n if evaluated else None)} |")
    path = repo_root() / "docs" / "evidence" / f"silver_{source}.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(lines) + "\n")
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Silver: typed, validated, de-duplicated tables from Bronze.")
    parser.add_argument("--source", required=True)
    parser.add_argument("--tables", nargs="+", help="only these tables (referenced tables are read from Silver)")
    args = parser.parse_args(argv)
    spark = get_spark(f"silver_{args.source}")
    results, run = run_silver(spark, args.source, tables=args.tables)
    failed = [r for r in results if r["status"] == "FAIL"]
    for r in results:
        print(f"{r['status']:<4}  {r['table']:<14} bronze {fmt(r.get('bronze_rows')):>7}  silver "
              f"{fmt(r.get('silver_rows')):>7}  quarantine {fmt(r.get('quarantine_rows')):>5}  warnings "
              f"{fmt(sum((r.get('warnings') or {}).values()) if 'warnings' in r else None):>4}  {r.get('note', '')}")
    evidence = write_evidence(args.source, load_config(args.source), run, results)
    manifest = run.finish("failed" if failed else "succeeded")
    print(f"\n{'FAIL' if failed else 'PASS'}: {len(results) - len(failed)}/{len(results)} tables. Evidence -> "
          f"{evidence.relative_to(repo_root()).as_posix()}; run manifest -> "
          f"{manifest.relative_to(repo_root()).as_posix()}")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
