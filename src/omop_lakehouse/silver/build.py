"""Silver: Bronze text → typed, validated, de-duplicated rows (config/lakehouse/silver.yaml).

Usage (Spark container):
    python3.11 -m omop_lakehouse.silver.build --source mimic_iv_demo
    python3.11 -m omop_lakehouse.silver.build --source mimic_iv_demo --tables admissions diagnoses_icd

Per table, in config order: latest Bronze batch from the ledger → schema contract → strict typing → required
columns, key (exact duplicates, key conflicts), references, rules → rows with a reason go to quarantine (text as
received, with the reasons), the others to Silver → both written to temporary folders and read back →
silver + quarantine = bronze and the quarantine rate checked. Only when every selected table passed are they all
published (folder swaps) and one Silver snapshot committed (common/snapshot.py: the version of every table, checked
against the same parent versions); otherwise nothing is published and the previous Silver and snapshot stay in place.
Tables not selected (--tables) are carried over from the current snapshot. Evidence (counts only):
docs/evidence/silver_<source>.md.

A source with `adapter: fhir` (Bronze holds raw FHIR resources) gets its text columns from silver/fhir.py instead of
reading Bronze columns directly; the checks above are the same, and the balance is against the rows the adapter
produced, whose own accounting (resources read, rows left out, rows produced) is in the evidence.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from functools import reduce
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from omop_lakehouse.common import lake, snapshot
from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.runlog import RunContext, utc_now
from omop_lakehouse.common.spark import get_spark
from omop_lakehouse.ingestion.bronze import read_ledger
from omop_lakehouse.silver import fhir, incremental

TYPES = {"string", "smallint", "int", "bigint", "double", "date", "timestamp"}
SEVERITIES = {"quarantine", "warn"}
RAW = "__raw_"                                   # prefix of the text columns while typed columns are evaluated
LINEAGE = ("_source_file", "_source_sha256")     # carried over from Bronze
IDENTIFIER = re.compile(r"^[a-z][a-z0-9_]*$")
INCREMENTAL_KEYS = {"version_time", "business_date"}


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
    if cfg.get("adapter") not in (None, "fhir"):
        raise SilverError(f"unknown adapter {cfg['adapter']!r} (supported: fhir)")
    earlier: list[str] = []
    for name, t in cfg["tables"].items():
        if cfg.get("adapter") == "fhir":
            if name not in fhir.ADAPTERS:
                raise SilverError(f"{name}: no FHIR adapter for this table")
            if sorted(t.get("from", [])) != sorted(fhir.required_inputs(name)):
                raise SilverError(f"{name}: `from` must list the Bronze tables the adapter reads: "
                                  f"{list(fhir.required_inputs(name))}")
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
    check_incremental(cfg)


def check_incremental(cfg: dict[str, Any]) -> None:
    """Tables under `incremental:` (silver/incremental.py): Delta tables merged by key from Bronze change sets."""
    for name, spec in (cfg.get("incremental") or {}).items():
        t = cfg["tables"].get(name)
        if t is None:
            raise SilverError(f"incremental: {name!r} is not a table of this source")
        if cfg.get("adapter"):
            raise SilverError(f"incremental: {name}: not supported with an adapter")
        unknown = sorted(set(spec) - INCREMENTAL_KEYS)
        bad = [c for c in (*t["columns"], *t["key"]) if not IDENTIFIER.match(c)]
        if unknown or "version_time" not in spec or bad:
            raise SilverError(f"incremental: {name}: needs version_time (allowed keys {sorted(INCREMENTAL_KEYS)}, "
                              f"unknown {unknown}); column names must be identifiers {bad}")
        for setting in ("version_time", "business_date"):
            column = spec.get(setting)
            if column is None or (setting == "version_time" and column == incremental.EXTRACTED_AT):
                continue
            if t["columns"].get(column) not in ("date", "timestamp"):
                raise SilverError(f"incremental: {name}: {setting} {column!r} must be a date or timestamp column"
                                  + (f" or {incremental.EXTRACTED_AT}" if setting == "version_time" else ""))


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
    adapter_reasons = [fhir.REASONS] if fhir.REASONS in bronze.columns else []
    df = bronze.select(*[F.col(c).alias(RAW + c) for c in columns], *LINEAGE, *adapter_reasons)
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
    all_reasons = F.concat(F.col(fhir.REASONS), tags(reasons)) if adapter_reasons else tags(reasons)
    return df.withColumn("_reasons", all_reasons).withColumn("_dq_warnings", tags(warnings))


def counts(df: DataFrame, column: str) -> dict[str, int]:
    rows = df.select(F.explode(column).alias("tag")).groupBy("tag").count().collect()
    return {r["tag"]: r["count"] for r in sorted(rows, key=lambda r: r["tag"])}


def fingerprint(df: DataFrame) -> str:
    """Order-independent content fingerprint of a Silver table (row count + sum of 60-bit row-hash prefixes)."""
    row = df.agg(F.count(F.lit(1)).alias("n"),
                 F.sum(F.conv(F.substring("_row_hash", 1, 15), 16, 10).cast("decimal(38,0)")).alias("s")).first()
    return hashlib.sha256(f"{row['n']}:{row['s'] or 0}".encode()).hexdigest()[:16]


def build_table(spark: SparkSession, run: RunContext, source: str, cfg: dict[str, Any], table: str,
                ledger: list[dict[str, Any]], parents: dict[str, DataFrame], result: dict[str, Any]) -> None:
    t = cfg["tables"][table]
    adapted = None
    if cfg.get("adapter") == "fhir":
        try:
            adapted = fhir.adapt(spark, table, ledger, latest_batch)
        except fhir.AdapterError as exc:
            raise SilverError(str(exc)) from exc
        bronze, expected_rows = adapted.df, adapted.accounting["rows"]
        batch_info: dict[str, Any] = {"bronze_run_id": adapted.inputs[0]["run_id"], "bronze_inputs": adapted.inputs}
        result.update(bronze_run_id=adapted.inputs[0]["run_id"], bronze_rows=expected_rows, adapter=adapted.accounting)
    else:
        batch = latest_batch(ledger, table)
        result.update(bronze_run_id=batch["run_id"], bronze_rows=batch["rows"])
        bronze, expected_rows = spark.read.parquet(lake.data_location(batch["path"])), batch["rows"]
        batch_info = {"bronze_run_id": batch["run_id"], "bronze_file": batch["file"], "bronze_sha256": batch["sha256"]}
    data_columns = [c for c in bronze.columns if not c.startswith("_")]
    new = [c for c in data_columns if c not in t["columns"]]
    missing = [c for c in t["columns"] if c not in data_columns]
    if new or missing:
        if adapted:
            adapted.df.unpersist()
        raise SilverError(f"schema contract: new columns {new}, missing columns {missing}")
    bronze_rows = bronze.count()
    if bronze_rows != expected_rows:
        raise SilverError(f"Bronze batch has {bronze_rows:,} rows, the ledger recorded {expected_rows:,}")

    evaluated = evaluate(bronze, t, cfg, parents).persist()
    stamp = [F.lit(batch_info["bronze_run_id"]).alias("_bronze_run_id"), F.lit(run.run_id).alias("_silver_run_id")]
    silver = evaluated.where(F.size("_reasons") == 0).select(
        *t["columns"], "_dq_warnings", "_row_hash", *LINEAGE, *stamp)
    quarantine = evaluated.where(F.size("_reasons") > 0).select(
        *[F.col(RAW + c).alias(c) for c in t["columns"]], "_reasons", "_dq_warnings", "_row_hash", *LINEAGE, *stamp)
    files = int(t.get("files", 1))
    tmp_silver = lake.staged("silver", source, table, run.run_id)
    tmp_quarantine = lake.staged("quarantine", source, table, run.run_id)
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
        lineage = {"source": source, "table": table, "silver_run_id": run.run_id, **batch_info,
                   "bronze_rows": bronze_rows, "silver_rows": silver_rows, "quarantine_rows": quarantine_rows,
                   "fingerprint": result["fingerprint"], "config_sha256": config_sha256(),
                   "code_sha256": run.code_sha256, "built_at": utc_now()}
        lake.write_text(lake.join(tmp_silver, "_lineage.json"), json.dumps(lineage, indent=2) + "\n")
    finally:
        evaluated.unpersist()
        if adapted:
            adapted.df.unpersist()
    # Staged, not yet published: run_silver publishes every table of the run together, then commits the snapshot.
    # Later tables of this run check their references against these staged rows.
    parents[table] = spark.read.parquet(str(tmp_silver))
    inputs = batch_info.get("bronze_inputs") or [{"run_id": batch_info["bronze_run_id"]}]
    result["bronze"] = sorted({i["run_id"] for i in inputs})
    result["status"] = "PASS"


def parent_tables(spark: SparkSession, source: str, cfg: dict[str, Any], selected: list[str],
                  parents: dict[str, DataFrame], versions: dict[str, str], base: dict[str, Any] | None,
                  table: str) -> dict[str, str]:
    """Make every referenced table available: from this run, or, when not selected, the published table of the
    current snapshot. Returns the version of each parent the checks run against (`validated_against`)."""
    used = {}
    for ref in cfg["tables"][table].get("references", []):
        name = ref["table"]
        if name not in parents:
            if name in selected:
                raise SilverError(f"referenced table {name!r} failed in this run")
            entry = (base or {}).get("tables", {}).get(name)
            if entry is None:
                raise SilverError(f"referenced table {name!r} is not in the current Silver snapshot (run it first)")
            if entry["format"] == "delta":
                parents[name] = incremental.read_version(spark, incremental.location("silver", source, name),
                                                         entry["version"])
            else:
                info = snapshot.published_lineage(source, name)
                if info is None or info["silver_run_id"] != entry["version"]:
                    raise SilverError(f"referenced table {name!r}: the published table is not the version of the "
                                      f"current snapshot ({entry['version']}); rerun {name}")
                parents[name] = spark.read.parquet(info["path"])
            versions[name] = entry["version"]
        used[name] = versions[name]
    return used


def hold(result: dict[str, Any], why: str) -> None:
    """A table that passed but is not published. A Delta table already holds its merged version; it is not in a
    snapshot, so readers keep reading the version the current snapshot names."""
    if result.get("format") == "delta":
        result.update(status="HELD", note=f"merged into Delta version {result['version']}, not in a Silver snapshot: "
                                          f"{why}; readers keep the current snapshot's version")
    else:
        result.update(status="HELD", note=f"checks passed; not published: {why}")


def publish_run(run: RunContext, source: str, cfg: dict[str, Any], selected: list[str],
                results: list[dict[str, Any]], base: dict[str, Any] | None) -> dict[str, Any]:
    """After every selected table passed: check the new snapshot, publish the tables together, commit the snapshot.
    Returns the snapshot outcome for the evidence; a table that is not published gets status HELD."""
    built = {r["table"]: r for r in results}
    tables = {name: entry for name, entry in (base or {}).get("tables", {}).items() if name not in built}
    carried = sorted(tables)
    for name, r in built.items():
        tables[name] = snapshot.table_entry(version=r.get("version", run.run_id), fingerprint=r["fingerprint"],
                                            rows=r["silver_rows"], quarantine_rows=r["quarantine_rows"],
                                            bronze=r["bronze"], validated_against=r["validated_against"],
                                            built_by=run.run_id, fmt=r.get("format", "parquet"))
    manifest = {"snapshot_id": run.run_id, "source": source, "created_at": utc_now(),
                "parent_snapshot_id": (base or {}).get("snapshot_id"), "silver_run_id": run.run_id,
                "config_sha256": config_sha256(), "code_sha256": run.code_sha256, "git_commit": run.git_commit,
                "tables": {name: tables[name] for name in cfg["tables"] if name in tables}}
    found = snapshot.problems(manifest, list(cfg["tables"]))
    if found:
        for r in results:
            hold(r, "the Silver snapshot would not be consistent")
        return {"committed": False, "problems": found}
    for name in selected:
        if built[name].get("format", "parquet") == "parquet":   # Delta tables committed while merging
            lake.publish("quarantine", source, name, run.run_id)
            lake.publish("silver", source, name, run.run_id)
    snapshot.commit(source, manifest)
    return {"committed": True, "snapshot_id": run.run_id, "built": sorted(built), "carried_over": carried,
            "problems": []}


def run_silver(spark: SparkSession, source: str, *, tables: list[str] | None = None,
               run: RunContext | None = None) -> tuple[list[dict[str, Any]], RunContext]:
    """Build the selected tables; publish them together and commit a Silver snapshot only if every one passed.
    The snapshot outcome is the run's step `snapshot` (snapshot_outcome)."""
    run = run or RunContext(f"silver_{source}")
    cfg = load_config(source)
    unknown = sorted(set(tables or []) - set(cfg["tables"]))
    if unknown:
        raise SilverError(f"unknown tables: {unknown}")
    selected = [name for name in cfg["tables"] if not tables or name in tables]
    ledger = read_ledger(source)
    base = snapshot.current(source)
    parents: dict[str, DataFrame] = {}
    versions: dict[str, str] = {}
    results = []
    try:
        for table in selected:
            result: dict[str, Any] = {"table": table}
            try:
                with run.step(f"silver:{table}") as record:
                    result["validated_against"] = parent_tables(spark, source, cfg, selected, parents, versions,
                                                                base, table)
                    if table in (cfg.get("incremental") or {}):
                        incremental.merge_table(spark, run, source, cfg, table, ledger, parents, result,
                                                sys.modules[__name__])
                        record["metrics"] = {"incremental": result["incremental"]}
                    else:
                        build_table(spark, run, source, cfg, table, ledger, parents, result)
                    versions[table] = result.get("version", run.run_id)
                    record["inputs"] = {"bronze_run_id": result["bronze_run_id"],
                                        "bronze_rows": result["bronze_rows"]}
                    record["outputs"] = {k: result[k] for k in ("silver_rows", "quarantine_rows", "fingerprint")}
                    record["metrics"] = {**record.get("metrics", {}), "reasons": result["reasons"],
                                         "warnings": result["warnings"]}
            except (SilverError, incremental.IncrementalError) as exc:
                result.update(status="FAIL", note=str(exc))
            except Exception as exc:  # noqa: BLE001 - one failing table must not hide the others; reported as FAIL
                first_line = str(exc).strip().splitlines()[0] if str(exc).strip() else ""
                result.update(status="FAIL", note=f"{type(exc).__name__}: {first_line[:200]}")
            results.append(result)
        with run.step("snapshot") as record:
            failed = [r["table"] for r in results if r["status"] == "FAIL"]
            if failed:
                for r in results:
                    if r["status"] == "PASS":
                        hold(r, f"{failed} failed (a run publishes all its tables or none)")
                outcome: dict[str, Any] = {"committed": False, "problems": [f"failed tables: {failed}"]}
            else:
                outcome = publish_run(run, source, cfg, selected, results, base)
            record["outputs"] = outcome
    finally:
        for layer in ("silver", "quarantine"):
            lake.cleanup(layer, source, run.run_id, selected)
    return results, run


def snapshot_outcome(run: RunContext) -> dict[str, Any] | None:
    """What the run did with the Silver snapshot (committed or not, and why)."""
    return next((s["outputs"] for s in reversed(run.steps) if s["step"] == "snapshot"), None)


def fmt(n: int | None) -> str:
    return "-" if n is None else f"{n:,}"


def snapshot_line(outcome: dict[str, Any] | None) -> str:
    if not outcome:
        return "| Snapshot | - |"
    if outcome["committed"]:
        carried = ", ".join(outcome["carried_over"]) or "none"
        return (f"| Snapshot | `{outcome['snapshot_id']}` committed: `data/silver/<source>/_snapshots/` (tables built "
                f"in this run: {len(outcome['built'])}; carried over from the previous snapshot: {carried}) |")
    return "| Snapshot | **not committed**, nothing published: " + "; ".join(outcome["problems"]) + " |"


def incremental_evidence(results: list[dict[str, Any]]) -> list[str]:
    """Per merged batch of each incremental (Delta) table: what survivorship did with its rows."""
    merged = [r for r in results if r.get("incremental")]
    if not merged:
        return []
    lines = ["", "## Incremental tables (Delta Lake, merged by key; ADR-011)", "",
             "Each Bronze batch not yet in the table, in ledger order. inserted = new key (late = older business date "
             "than the newest already merged); unchanged = same version again (replay); corrected = newer version, "
             "updated; stale = older version, not applied (kept in `_superseded`).", "",
             "| Table | Delta version (commit) | Bronze batch | Ingest seq | Bronze rows | Inserted | Late | "
             "Corrected | Unchanged | Stale | Quarantined |",
             "| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for r in merged:
        info = r["incremental"]
        if not info["batches"]:
            lines.append(f"| {r['table']} | {r['version']} | no new batch ({info['skipped_batches']} already merged) "
                         "| - | - | - | - | - | - | - | - |")
        for b in info["batches"]:
            lines.append(f"| {r['table']} | {b['delta_version']} | `{b['bronze_run_id']}` | {b['ingest_seq']} | "
                         f"{b['bronze_rows']:,} | {b['inserted']:,} | {b['late_arriving']:,} | {b['corrected']:,} | "
                         f"{b['unchanged']:,} | {b['stale']:,} | {b['quarantined']:,} |")
    return lines


def write_evidence(source: str, cfg: dict[str, Any], run: RunContext, results: list[dict[str, Any]]) -> Path:
    failed = [r for r in results if r["status"] != "PASS"]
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
        (f"| Input | latest batch per table in `data/bronze/{source}/_ledger.jsonl` |" if not cfg.get("adapter") else
         f"| Input | latest batch of each FHIR resource table in `data/bronze/{source}/_ledger.jsonl`, turned into "
         "text columns by the FHIR adapter (`src/omop_lakehouse/silver/fhir.py`); Bronze rows below are the rows the "
         "adapter produced, see the adapter accounting |"),
        f"| Output | `data/silver/{source}/<table>/` (typed), `data/quarantine/{source}/<table>/` (text as "
        "received + `_reasons`); both carry `_row_hash`, `_dq_warnings`, Bronze lineage and run ids |",
        *([f"| Incremental | {', '.join(f'`{t}`' for t in cfg['incremental'])}: Delta Lake tables; every Bronze batch "
           "not yet merged, in ledger order, merged by key (latest version time wins); see the section below |"]
          if cfg.get("incremental") else []),
        f"| Gate | silver + quarantine = bronze per table; quarantine rate <= {cfg['max_quarantine_rate']:.0%}; "
        "a run publishes all its tables or none, then commits one Silver snapshot (consistent parent versions) |",
        f"| Result | {len(results) - len(failed)}/{len(results)} tables PASS |",
        snapshot_line(snapshot_outcome(run)), "",
        "| Table | Bronze batch | Bronze rows | Silver rows | Quarantine rows | Balance | Quarantine % | Warnings | "
        "Fingerprint | Status | Note |",
        "| --- | --- | ---: | ---: | ---: | --- | ---: | ---: | --- | --- | --- |"]
    for r in results:
        balance = "-"
        if r.get("format") == "delta" and r.get("incremental"):
            balance = "ok per batch"       # incremental.merge_table checks each batch before merging it
        elif r.get("silver_rows") is not None:
            balance = "ok" if r["silver_rows"] + r["quarantine_rows"] == r["bronze_rows"] else "MISMATCH"
        rate = f"{r['rate']:.2%}" if r.get("rate") is not None else "-"
        warned = sum((r.get("warnings") or {}).values()) if r.get("warnings") is not None else None
        lines.append(f"| {r['table']} | `{r.get('bronze_run_id', '-')}` | {fmt(r.get('bronze_rows'))} | "
                     f"{fmt(r.get('silver_rows'))} | {fmt(r.get('quarantine_rows'))} | {balance} | {rate} | "
                     f"{fmt(warned)} | `{r.get('fingerprint', '-')}` | {r['status']} | {r.get('note', '')} |")
    lines += incremental_evidence(results)
    if cfg.get("adapter") == "fhir":
        lines += ["", "## FHIR adapter: row accounting (counted on the data)", "",
                  "resources read - left out + added by expansion = rows produced (the rows Silver balances against).",
                  "", "| Table | Bronze inputs | Resources read | Left out | Added by expansion | Rows produced |",
                  "| --- | --- | ---: | --- | ---: | ---: |"]
        for r in results:
            a, inputs = r.get("adapter"), ", ".join(cfg["tables"][r["table"]].get("from", []))
            if not a:
                lines.append(f"| {r['table']} | {inputs} | - | - | - | - |")
                continue
            left = {k.split(":", 1)[1]: v for k, v in a.items() if k.startswith("left_out:")}
            left_text = "; ".join(f"{v:,} ({k.replace('_', ' ')})" for k, v in left.items()) or "0"
            lines.append(f"| {r['table']} | {inputs} | {a['resources']:,} | {left_text} | "
                         f"{a['added_by_expansion']:,} | {a['rows']:,} |")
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
        if cfg.get("adapter") == "fhir":
            generic.append(("unresolved_ref:<column>", "a FHIR reference that does not resolve to a Bronze resource"))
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
    parser.add_argument("--tables", nargs="+",
                        help="only these tables (the others, and referenced tables, come from the current snapshot)")
    args = parser.parse_args(argv)
    spark = get_spark(f"silver_{args.source}")
    results, run = run_silver(spark, args.source, tables=args.tables)
    failed = [r for r in results if r["status"] != "PASS"]
    for r in results:
        print(f"{r['status']:<4}  {r['table']:<14} bronze {fmt(r.get('bronze_rows')):>7}  silver "
              f"{fmt(r.get('silver_rows')):>7}  quarantine {fmt(r.get('quarantine_rows')):>5}  warnings "
              f"{fmt(sum((r.get('warnings') or {}).values()) if 'warnings' in r else None):>4}  {r.get('note', '')}")
    print(snapshot_line(snapshot_outcome(run)).strip("| ").replace(" | ", ": ", 1))
    evidence = write_evidence(args.source, load_config(args.source), run, results)
    manifest = run.finish("failed" if failed else "succeeded")
    print(f"\n{'FAIL' if failed else 'PASS'}: {len(results) - len(failed)}/{len(results)} tables. Evidence -> "
          f"{evidence.relative_to(repo_root()).as_posix()}; run manifest -> "
          f"{manifest.relative_to(repo_root()).as_posix()}")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
