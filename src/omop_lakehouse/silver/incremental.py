"""Incremental Silver tables: Bronze change sets merged into a Delta Lake table by business key (audit H3, ADR-011).

A table listed under `incremental:` of its source in config/lakehouse/silver.yaml is not rebuilt from the latest
Bronze batch. Every Bronze batch of the table that is not yet in the Delta table is merged, in ledger order (the
ingest sequence), each batch checked exactly like a full-load table (silver.build.evaluate: types, required
columns, exact duplicates and key conflicts within the batch, references, rules).

Survivorship (deterministic): per business key the version with the latest version time wins; with equal version
times, the later batch in the ledger wins. The version time is the delivery's `extracted_at` (`_extracted_at`) or a
date/timestamp column of the table. Against the table each valid row of a batch is one of:
- inserted: a key the table does not have (also counted late-arriving when its business date is older than the
  newest business date already in the table);
- unchanged: the table holds the same version (same `_row_hash`), for example a replayed delivery;
- corrected: a different version that wins; the row is updated (the earlier version stays in the Delta history);
- stale: a different version that loses (an older version delivered late); not applied, kept in
  data/silver/<source>/_superseded/<table> with its lineage.
Rows with a reason go to the quarantine Delta table, as for full-load tables.

Idempotency: every write of a batch carries {"bronze_run_id": ...} as Delta commit metadata. A batch whose id is
already in the Silver table's history is skipped; the quarantine and superseded appends are skipped the same way,
so a run that stopped part-way can be run again. The Silver table's commit is the last write of a batch. Delta does
not commit a MERGE or an append that changes no row, so a batch that changes nothing (a replay, only stale rows) is
recorded with a table-property commit (`omop_lakehouse.last_bronze_run_id`) carrying the same metadata.

Local storage only for now: Delta tables on S3 (AWS Glue) are not enabled (ADR-011).
"""

from __future__ import annotations

import json
import re
from collections import Counter
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from omop_lakehouse.common import lake
from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.common.spark import delta_enabled

USER_METADATA = "spark.databricks.delta.commitInfo.userMetadata"
EXTRACTED_AT = "_extracted_at"
STAMP = ("_bronze_run_id", "_silver_run_id", "_ingest_seq", "_version_time")
OUTCOMES = ("inserted", "corrected", "unchanged", "stale")
MARKER = "omop_lakehouse.last_bronze_run_id"
RUN_ID = re.compile(r"^[A-Za-z0-9_.:-]+$")


class IncrementalError(RuntimeError):
    """An incremental table cannot be merged; the Silver run fails for this table."""


def location(layer: str, source: str, table: str) -> str:
    if lake.is_s3():
        raise IncrementalError("incremental (Delta Lake) tables are local only for now; not enabled on S3 (ADR-011)")
    return lake.join(lake.root(layer, source), table)


def superseded_location(source: str, table: str) -> str:
    return lake.join(lake.root("silver", source), "_superseded", table)


def exists(spark: SparkSession, path: str) -> bool:
    return lake.exists(lake.join(path, "_delta_log"))


def history(spark: SparkSession, path: str) -> list[dict[str, Any]]:
    """Commits of a Delta table, oldest first: version, operation, metadata, metrics."""
    if not exists(spark, path):
        return []
    rows = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select(
        "version", "operation", "userMetadata", "operationMetrics").collect()
    return [{"version": r["version"], "operation": r["operation"],
             "metadata": json.loads(r["userMetadata"]) if r["userMetadata"] else {},
             "metrics": dict(r["operationMetrics"] or {})} for r in sorted(rows, key=lambda r: r["version"])]


def version(spark: SparkSession, path: str) -> int | None:
    commits = history(spark, path)
    return commits[-1]["version"] if commits else None


def recorded_batches(spark: SparkSession, path: str) -> set[str]:
    """The Bronze batches a table's history records. The whole history is needed: Delta drops log entries older than
    delta.logRetentionDuration when it writes a checkpoint (common/spark.py sets ten years for new tables), and a
    batch missing from a shortened history would be merged again."""
    commits = history(spark, path)
    if commits and commits[0]["version"] != 0:
        raise IncrementalError(f"{path}: the Delta history starts at version {commits[0]['version']}, not 0 (log "
                               "entries expired), so the merged batches cannot be told apart from new ones")
    return {c["metadata"]["bronze_run_id"] for c in commits if c["metadata"].get("bronze_run_id")}


def read_version(spark: SparkSession, path: str, at: int) -> DataFrame:
    return spark.read.format("delta").option("versionAsOf", at).load(path)


def with_metadata(spark: SparkSession, metadata: dict[str, Any], write: Any) -> None:
    """Run one Delta write with `metadata` as its commit metadata."""
    spark.conf.set(USER_METADATA, json.dumps(metadata, sort_keys=True))
    try:
        write()
    finally:
        spark.conf.unset(USER_METADATA)


def append_once(spark: SparkSession, df: DataFrame, path: str, metadata: dict[str, Any]) -> bool:
    """Append `df` unless this batch was already appended (crash-safe replay). False when skipped."""
    if metadata["bronze_run_id"] in recorded_batches(spark, path):
        return False
    with_metadata(spark, metadata, lambda: df.write.format("delta").mode("append").save(path))
    return True


def version_time(inc: dict[str, Any], entry: dict[str, Any]) -> Column:
    if inc["version_time"] == EXTRACTED_AT:
        if not entry.get("extracted_at"):
            raise IncrementalError(f"Bronze batch {entry['run_id']} has no extracted_at (deliveries only)")
        return F.lit(entry["extracted_at"]).cast("timestamp")
    return F.col(inc["version_time"]).cast("timestamp")


def classify(valid: DataFrame, target: DataFrame | None, key: list[str], business_date: str | None) -> DataFrame:
    """Each valid batch row with its outcome against the table (`_outcome`) and whether it arrives late (`_late`)."""
    if target is None:
        return valid.withColumn("_outcome", F.lit("inserted")).withColumn("_late", F.lit(False))
    current = target.select(*key, F.col("_row_hash").alias("__t_hash"), F.col("_version_time").alias("__t_time"),
                            F.col("_ingest_seq").alias("__t_seq"))
    wins = (F.col("_version_time") > F.col("__t_time")) | (
        (F.col("_version_time") == F.col("__t_time")) & (F.col("_ingest_seq") > F.col("__t_seq")))
    outcome = (F.when(F.col("__t_hash").isNull(), "inserted").when(F.col("__t_hash") == F.col("_row_hash"),
                                                                    "unchanged")
               .when(wins, "corrected").otherwise("stale"))
    df = valid.join(current, on=key, how="left").withColumn("_outcome", outcome)
    late = F.lit(False)
    if business_date:
        top = target.agg(F.max(business_date).alias("newest")).first()
        newest = top["newest"] if top else None
        if newest is not None:
            late = (F.col("_outcome") == "inserted") & (F.col(business_date) < F.lit(newest))
    return df.withColumn("_late", late).drop("__t_hash", "__t_time", "__t_seq")


def merge(spark: SparkSession, path: str, changes: DataFrame, key: list[str], columns: list[str],
          metadata: dict[str, Any]) -> None:
    """Insert new keys and update corrected ones in one Delta commit."""
    view = f"__changes_{abs(hash(path)) % 10**8}"
    changes.createOrReplaceTempView(view)
    on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in key)
    wins = ("(s._version_time > t._version_time OR "
            "(s._version_time = t._version_time AND s._ingest_seq > t._ingest_seq))")
    assignments = ", ".join(f"t.`{c}` = s.`{c}`" for c in columns)
    names = ", ".join(f"`{c}`" for c in columns)
    values = ", ".join(f"s.`{c}`" for c in columns)
    # Identifiers only (column names checked by silver.build.check_config, the path a lake location); the values come
    # through the temporary view.
    sql = (f"MERGE INTO delta.`{path}` t USING {view} s ON {on} "
           f"WHEN MATCHED AND s._row_hash <> t._row_hash AND {wins} THEN UPDATE SET {assignments} "
           f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})")
    try:
        with_metadata(spark, metadata, lambda: spark.sql(sql))
    finally:
        spark.catalog.dropTempView(view)


def mark(spark: SparkSession, path: str, metadata: dict[str, Any]) -> None:
    """Record a batch that changes no row: a table-property commit carrying the batch's metadata."""
    run_id = metadata["bronze_run_id"]
    if not RUN_ID.match(run_id):
        raise IncrementalError(f"Bronze run id {run_id!r} has characters a table property cannot hold")
    with_metadata(spark, metadata, lambda: spark.sql(
        f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES ('{MARKER}' = '{run_id}')"))


def committed(spark: SparkSession, path: str, before: int | None, run_id: str) -> dict[str, str]:
    """The metrics of the one commit the batch just made; an error if the table did not get exactly that commit."""
    commits = history(spark, path)
    expected = 0 if before is None else before + 1
    last = commits[-1] if commits else None
    if last is None or last["version"] != expected or last["metadata"].get("bronze_run_id") != run_id:
        found = (last["version"], last["metadata"].get("bronze_run_id")) if last else None
        raise IncrementalError(f"batch {run_id}: expected Delta version {expected} committed by this batch, the "
                               f"table's last commit is {found}")
    return last["metrics"]


def merge_table(spark: SparkSession, run: RunContext, source: str, cfg: dict[str, Any], table: str,
                ledger: list[dict[str, Any]], parents: dict[str, DataFrame], result: dict[str, Any],
                checks: Any) -> None:
    """Merge the table's pending Bronze batches, filling `result` like silver.build.build_table does. `checks` is
    the silver.build module (evaluate, counts, fingerprint, LINEAGE, RAW, SilverError), passed in to avoid an
    import cycle."""
    if not delta_enabled(spark):
        raise IncrementalError("incremental tables need Delta Lake (OMOP_DELTA_JARS; the omop-spark image sets it)")
    t = cfg["tables"][table]
    inc = cfg["incremental"][table]
    key, columns = list(t["key"]), list(t["columns"])
    path, qpath = location("silver", source, table), location("quarantine", source, table)
    spath = superseded_location(source, table)
    entries = [(seq, e) for seq, e in enumerate(ledger, start=1) if e["table"] == table]
    if not entries:
        raise IncrementalError(f"no Bronze batch for {table!r} (run the Bronze job first)")
    merged = recorded_batches(spark, path)
    pending = [(seq, e) for seq, e in entries if e["run_id"] not in merged]
    totals: Counter[str] = Counter()
    reasons: Counter[str] = Counter()
    warnings: Counter[str] = Counter()
    batches = []
    for seq, entry in pending:
        bronze = spark.read.parquet(lake.data_location(entry["path"]))
        data_columns = [c for c in bronze.columns if not c.startswith("_")]
        new = [c for c in data_columns if c not in columns]
        missing = [c for c in columns if c not in data_columns]
        if new or missing:
            raise IncrementalError(f"batch {entry['run_id']}: schema contract: new columns {new}, missing {missing}")
        bronze_rows = bronze.count()
        if bronze_rows != entry["rows"]:
            raise IncrementalError(f"batch {entry['run_id']} has {bronze_rows:,} rows, the ledger recorded "
                                   f"{entry['rows']:,}")
        evaluated = checks.evaluate(bronze, t, cfg, parents).persist()
        try:
            stamp = [F.lit(entry["run_id"]).alias("_bronze_run_id"), F.lit(run.run_id).alias("_silver_run_id"),
                     F.lit(seq).alias("_ingest_seq"), version_time(inc, entry).alias("_version_time")]
            valid = evaluated.where(F.size("_reasons") == 0).select(
                *columns, "_dq_warnings", "_row_hash", *checks.LINEAGE, *stamp)
            bad = evaluated.where(F.size("_reasons") > 0).select(
                *[F.col(checks.RAW + c).alias(c) for c in columns], "_reasons", "_dq_warnings", "_row_hash",
                *checks.LINEAGE, *stamp)
            if valid.where(F.col("_version_time").isNull()).limit(1).count():
                raise IncrementalError(f"batch {entry['run_id']}: rows without a version time "
                                       f"({inc['version_time']})")
            current = version(spark, path)
            target = read_version(spark, path, current) if current is not None else None
            classified = classify(valid, target, key, inc.get("business_date")).persist()
            try:
                outcome = {r["_outcome"]: r["count"] for r in classified.groupBy("_outcome").count().collect()}
                late = classified.where("_late").count()
                quarantined = bad.count()
                batch = {"bronze_run_id": entry["run_id"], "ingest_seq": seq, "bronze_rows": bronze_rows,
                         **{o: outcome.get(o, 0) for o in OUTCOMES}, "late_arriving": late,
                         "quarantined": quarantined}
                applied = sum(batch[o] for o in OUTCOMES)
                if applied + quarantined != bronze_rows:
                    raise IncrementalError(f"batch {entry['run_id']}: {applied:,} valid + {quarantined:,} "
                                           f"quarantined != bronze {bronze_rows:,}")
                rate = quarantined / bronze_rows if bronze_rows else 0.0
                if rate > cfg["max_quarantine_rate"]:
                    raise IncrementalError(f"batch {entry['run_id']}: quarantine rate {rate:.2%} above "
                                           f"{cfg['max_quarantine_rate']:.2%}; not merged")
                metadata = {"silver_run_id": run.run_id, "bronze_run_id": entry["run_id"], "ingest_seq": seq,
                            "counts": {k: batch[k] for k in (*OUTCOMES, "late_arriving", "quarantined")}}
                if quarantined:
                    append_once(spark, bad, qpath, metadata)
                stale = classified.where(F.col("_outcome") == "stale")
                if batch["stale"]:
                    append_once(spark, stale.drop("_outcome", "_late").withColumn(
                        "_reasons", F.array(F.lit("stale_version"))), spath, metadata)
                row_columns = [*columns, "_dq_warnings", "_row_hash", *checks.LINEAGE, *STAMP]
                if target is None:
                    initial = valid.select(*row_columns).write.format("delta").mode("errorifexists")
                    with_metadata(spark, metadata, lambda w=initial: w.save(path))
                    written = committed(spark, path, current, entry["run_id"]).get("numOutputRows", "0")
                    metrics = {"numTargetRowsInserted": written, "numTargetRowsUpdated": "0"}
                else:
                    if batch["inserted"] or batch["corrected"]:
                        changes = classified.where(F.col("_outcome").isin("inserted", "corrected")).select(
                            *row_columns)
                        merge(spark, path, changes, key, row_columns, metadata)
                    else:
                        mark(spark, path, metadata)
                    metrics = committed(spark, path, current, entry["run_id"])
                if (int(metrics.get("numTargetRowsInserted", 0)), int(metrics.get("numTargetRowsUpdated", 0))) != (
                        batch["inserted"], batch["corrected"]):
                    raise IncrementalError(f"batch {entry['run_id']}: Delta reports {metrics} for "
                                           f"{batch['inserted']} inserted and {batch['corrected']} corrected rows")
                batch["delta_version"] = 0 if current is None else current + 1
                reasons.update(checks.counts(evaluated, "_reasons"))
                warnings.update(checks.counts(evaluated, "_dq_warnings"))
            finally:
                classified.unpersist()
        finally:
            evaluated.unpersist()
        batches.append(batch)
        for k in (*OUTCOMES, "late_arriving", "quarantined", "bronze_rows"):
            totals[k] += batch[k]
    at = version(spark, path)
    if at is None:
        raise IncrementalError(f"{table}: no Delta table after merging")
    current_rows = read_version(spark, path, at)
    result.update(format="delta", version=at, bronze_run_id=",".join(b["bronze_run_id"] for b in batches) or "-",
                  bronze_rows=totals["bronze_rows"], silver_rows=current_rows.count(),
                  quarantine_rows=totals["quarantined"],
                  rate=totals["quarantined"] / totals["bronze_rows"] if totals["bronze_rows"] else 0.0,
                  reasons=dict(sorted(reasons.items())), warnings=dict(sorted(warnings.items())),
                  fingerprint=checks.fingerprint(current_rows), bronze=[b["bronze_run_id"] for b in batches],
                  incremental={"batches": batches, "totals": {k: totals[k] for k in (*OUTCOMES, "late_arriving")},
                               "skipped_batches": len(entries) - len(pending)},
                  status="PASS", note="" if batches else f"no new Bronze batch; table unchanged (Delta version {at})")
    parents[table] = current_rows
