"""Incremental Silver (audit H3, ADR-011): Bronze change sets merged into Delta tables by business key.

The acceptance scenarios of ADR-011 on small synthetic claims: initial full load, second incremental load, duplicate
replay, corrected record, late-arriving record (and an older version arriving late), failed run and recovery,
snapshot mismatch rejection, and the equivalence of the incremental result with a full load of the surviving rows.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from omop_lakehouse.common import snapshot
from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.ingestion import bronze
from omop_lakehouse.silver import build, incremental

pytestmark = pytest.mark.delta

CONFIG = """
sources:
  claims:
    timestamp_format: "yyyy-MM-dd HH:mm:ss"
    date_format: "yyyy-MM-dd"
    max_quarantine_rate: 0.5
    tables: &tables
      members:
        columns: {member_id: string, sex: string}
        required: [member_id]
        key: [member_id]
      claims:
        columns: {clm_id: string, segment: int, member_id: string, clm_from_dt: date, amount: double}
        required: [clm_id, segment, member_id, clm_from_dt]
        key: [clm_id, segment]
        references: [{columns: [member_id], table: members}]
      payments:
        columns: {pay_id: string, clm_id: string, paid: double}
        required: [pay_id, clm_id]
        key: [pay_id]
    incremental:
      claims: {version_time: _extracted_at, business_date: clm_from_dt}
      payments: {version_time: _extracted_at}
  claims_full:
    timestamp_format: "yyyy-MM-dd HH:mm:ss"
    date_format: "yyyy-MM-dd"
    max_quarantine_rate: 0.5
    tables: *tables
"""
COLUMNS = {"members": ["member_id", "sex"], "claims": ["clm_id", "segment", "member_id", "clm_from_dt", "amount"],
           "payments": ["pay_id", "clm_id", "paid"]}
MEMBERS = [("M1", "F"), ("M2", "M"), ("M3", "F")]
D1 = [("C1", "1", "M1", "2008-03-01", "100.0"), ("C2", "1", "M2", "2008-06-01", "200.0"),
      ("C3", "1", "M1", "2008-11-01", "50.0")]
D2 = [("C4", "1", "M2", "2009-02-01", "80.0"), ("C5", "1", "M3", "2009-07-01", "40.0")]
CORRECTION = [("C2", "1", "M2", "2008-06-01", "250.0")]
LATE = [("C6", "1", "M3", "2008-12-15", "30.0")]
STALE = [("C2", "1", "M2", "2008-06-01", "210.0")]


def deliver(spark, repo: Path, table: str, rows, run_id: str, extracted_at: str, source: str = "claims") -> None:
    """A Bronze batch from a delivery (text columns + ingestion columns) and its ledger entry with extracted_at."""
    path = repo / "data" / "bronze" / source / table / f"_run_id={run_id}"
    df = spark.createDataFrame(rows, ", ".join(f"{c} string" for c in COLUMNS[table]))
    (df.withColumn("_source_file", F.lit(f"deliveries/{run_id}/{table}.csv")).withColumn("_source_sha256",
                                                                                          F.lit(run_id))
       .withColumn("_ingested_at", F.lit("2026-12-14T00:00:00+00:00").cast("timestamp"))
       .coalesce(1).write.parquet(str(path)))
    entry = {"table": table, "file": f"deliveries/{run_id}/{table}.csv", "sha256": run_id, "rows": len(rows),
             "columns": COLUMNS[table], "run_id": run_id, "path": path.relative_to(repo).as_posix(),
             "delivery_id": run_id, "extracted_at": extracted_at}
    ledger = repo / "data" / "bronze" / source / "_ledger.jsonl"
    ledger.parent.mkdir(parents=True, exist_ok=True)
    with ledger.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(entry) + "\n")


def run(spark, source: str = "claims", tables=None):
    results, ctx = build.run_silver(spark, source, tables=tables)
    return {r["table"]: r for r in results}, ctx


def rows(spark, repo: Path, version: int | None = None) -> dict[str, float]:
    path = str(repo / "data" / "silver" / "claims" / "claims")
    reader = spark.read.format("delta")
    df = (reader.option("versionAsOf", version) if version is not None else reader).load(path)
    return {r["clm_id"]: r["amount"] for r in df.collect()}


@pytest.fixture
def repo(spark, tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    (tmp_path / "config" / "lakehouse").mkdir(parents=True)
    (tmp_path / "config" / "lakehouse" / "silver.yaml").write_text(CONFIG, encoding="utf-8")
    deliver(spark, tmp_path, "members", MEMBERS, "D1", "2009-01-15T00:00:00Z")
    deliver(spark, tmp_path, "claims", D1, "D1", "2009-01-15T00:00:00Z")
    deliver(spark, tmp_path, "payments", [("P1", "C1", "100.0")], "D1", "2009-01-15T00:00:00Z")
    return tmp_path


def test_initial_full_load(spark, repo):
    results, ctx = run(spark)
    assert {t: r["status"] for t, r in results.items()} == {"members": "PASS", "claims": "PASS", "payments": "PASS"}
    claims = results["claims"]
    assert (claims["format"], claims["version"], claims["silver_rows"]) == ("delta", 0, 3)
    assert claims["incremental"]["batches"][0] | {"bronze_run_id": "D1"} == {
        "bronze_run_id": "D1", "ingest_seq": 2, "bronze_rows": 3, "inserted": 3, "corrected": 0, "unchanged": 0,
        "stale": 0, "late_arriving": 0, "quarantined": 0, "delta_version": 0}
    entry = snapshot.current("claims")["tables"]["claims"]
    assert (entry["format"], entry["version"], entry["bronze"]) == ("delta", 0, ["D1"])
    assert entry["validated_against"] == {"members": ctx.run_id}
    assert rows(spark, repo) == {"C1": 100.0, "C2": 200.0, "C3": 50.0}
    path = str(repo / "data" / "silver" / "claims" / "claims")
    history = incremental.history(spark, path)
    assert [(h["version"], h["metadata"]["bronze_run_id"]) for h in history] == [(0, "D1")]
    properties = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES delta.`{path}`").collect()}
    assert properties["delta.logRetentionDuration"] == "interval 3650 days"


def test_a_shortened_history_stops_the_merge(spark, repo, monkeypatch):
    run(spark)
    real = incremental.history
    monkeypatch.setattr(incremental, "history", lambda s, p: real(s, p) and [
        {**c, "version": c["version"] + 5} for c in real(s, p)])
    with pytest.raises(incremental.IncrementalError, match="history starts at version 5, not 0"):
        incremental.recorded_batches(spark, str(repo / "data" / "silver" / "claims" / "claims"))


def test_second_incremental_load_merges_only_the_new_batch(spark, repo):
    _, first = run(spark)
    deliver(spark, repo, "claims", D2, "D2", "2010-01-15T00:00:00Z")
    results, second = run(spark)
    claims = results["claims"]
    assert claims["version"] == 1 and claims["incremental"]["skipped_batches"] == 1
    batch = claims["incremental"]["batches"][0]
    assert (batch["bronze_run_id"], batch["inserted"], batch["unchanged"]) == ("D2", 2, 0)
    assert results["payments"]["incremental"]["batches"] == [] and results["payments"]["version"] == 0
    assert len(rows(spark, repo)) == 5 and len(rows(spark, repo, version=0)) == 3
    # the first snapshot still reads its Delta version (time travel); a full-load Parquet table keeps no history
    frames, lineage, info = snapshot.read(spark, "claims", ("claims",), snapshot_id=first.run_id)
    assert frames["claims"].count() == 3 and lineage["claims"]["delta_version"] == 0 and info["consistent"]
    with pytest.raises(snapshot.SnapshotError, match="members: the published table is run"):
        snapshot.read(spark, "claims", ("members", "claims"), snapshot_id=first.run_id)
    frames, lineage, _ = snapshot.read(spark, "claims", ("members", "claims"))
    assert frames["claims"].count() == 5 and lineage["claims"]["delta_version"] == 1


def test_duplicate_replay_changes_nothing(spark, repo):
    run(spark)
    deliver(spark, repo, "claims", D2, "D2", "2010-01-15T00:00:00Z")
    run(spark)
    before = rows(spark, repo)
    # the same records delivered again (a new file, so a new Bronze batch), and the same run once more
    deliver(spark, repo, "claims", D2 + D1[:1], "D2R", "2010-02-01T00:00:00Z")
    results, _ = run(spark)
    batch = results["claims"]["incremental"]["batches"][0]
    assert (batch["unchanged"], batch["inserted"], batch["corrected"]) == (3, 0, 0)
    assert rows(spark, repo) == before
    replayed = results["claims"]["version"]
    commit = incremental.history(spark, str(repo / "data" / "silver" / "claims" / "claims"))[-1]
    assert (commit["version"], commit["operation"], commit["metadata"]["bronze_run_id"]) == (
        2, "SET TBLPROPERTIES", "D2R")
    results, _ = run(spark)
    assert results["claims"]["incremental"]["batches"] == [] and results["claims"]["version"] == replayed
    assert results["claims"]["incremental"]["skipped_batches"] == 3


def test_corrected_record_replaces_the_older_version(spark, repo):
    """Also: within one batch, two different rows with one key both go to quarantine (key_conflict), and the second
    identical copy of a row goes to quarantine (exact_duplicate); the rest of the batch is merged."""
    run(spark)
    conflict = [("C8", "1", "M1", "2009-05-01", "10.0"), ("C8", "1", "M1", "2009-05-01", "11.0")]
    copies = [("C9", "1", "M2", "2009-05-02", "12.0")] * 2
    deliver(spark, repo, "claims", [*CORRECTION, *conflict, *copies, ("C10", "1", "M3", "2009-05-03", "13.0")],
            "D3", "2010-06-01T00:00:00Z")
    results, _ = run(spark)
    batch = results["claims"]["incremental"]["batches"][0]
    assert (batch["corrected"], batch["inserted"], batch["quarantined"]) == (1, 2, 3)
    assert results["claims"]["reasons"] == {"exact_duplicate": 1, "key_conflict": 2}
    assert sorted(rows(spark, repo)) == ["C1", "C10", "C2", "C3", "C9"]
    assert rows(spark, repo)["C2"] == 250.0 and rows(spark, repo, version=0)["C2"] == 200.0
    current = spark.read.format("delta").load(str(repo / "data" / "silver" / "claims" / "claims"))
    lineage = current.where("clm_id = 'C2'").select("_bronze_run_id", "_ingest_seq").first()
    assert lineage["_bronze_run_id"] == "D3" and lineage["_ingest_seq"] == 4


def test_late_arriving_record_and_older_version_arriving_late(spark, repo):
    run(spark)
    deliver(spark, repo, "claims", D2, "D2", "2010-01-15T00:00:00Z")
    deliver(spark, repo, "claims", CORRECTION, "D3", "2010-06-01T00:00:00Z")
    run(spark)
    # a 2008 claim delivered after the 2009 claims, and a version of C2 extracted before the correction
    deliver(spark, repo, "claims", LATE, "D4", "2010-07-01T00:00:00Z")
    deliver(spark, repo, "claims", STALE, "D5", "2010-03-01T00:00:00Z")
    results, ctx = run(spark)
    late, stale = results["claims"]["incremental"]["batches"]
    assert (late["inserted"], late["late_arriving"]) == (1, 1)
    assert (stale["stale"], stale["corrected"], stale["inserted"]) == (1, 0, 0)
    assert rows(spark, repo)["C2"] == 250.0 and rows(spark, repo)["C6"] == 30.0
    assert (late["delta_version"], stale["delta_version"]) == (3, 4)      # v2 was the D3 correction
    text = build.write_evidence("claims", build.load_config("claims"), ctx, list(results.values())).read_text()
    assert "| claims | 3 | `D4` | 6 | 1 | 1 | 1 | 0 | 0 | 0 | 0 |" in text
    assert "| claims | 4 | `D5` | 7 | 1 | 0 | 0 | 0 | 0 | 1 | 0 |" in text
    assert "| payments | 0 | no new batch (1 already merged) |" in text
    assert "| Incremental | `claims`, `payments`: Delta Lake tables;" in text
    kept = spark.read.format("delta").load(str(repo / "data" / "silver" / "claims" / "_superseded" / "claims"))
    assert [(r["clm_id"], r["amount"], r["_bronze_run_id"], r["_reasons"]) for r in kept.collect()] == [
        ("C2", 210.0, "D5", ["stale_version"])]


def test_failed_incremental_run_recovers_without_duplicates(spark, repo, monkeypatch):
    """A run that stops after the quarantine append and before the MERGE: no snapshot is committed, the current
    snapshot still names the previous version, and the next run completes the batch without a second quarantine
    copy."""
    _, first = run(spark)
    deliver(spark, repo, "claims", [*D2, ("C7", "1", "M3", "2009-13-01", "5.0")], "D2", "2010-01-15T00:00:00Z")
    original = incremental.merge

    def crash(*args, **kwargs):
        raise RuntimeError("simulated crash before the MERGE")

    monkeypatch.setattr(incremental, "merge", crash)
    results, failed = run(spark)
    assert results["claims"]["status"] == "FAIL" and "simulated crash" in results["claims"]["note"]
    assert results["members"]["status"] == "HELD" and results["payments"]["status"] == "HELD"
    assert results["members"]["note"].startswith("checks passed; not published: ['claims'] failed")
    assert results["payments"]["note"].startswith("merged into Delta version 0, not in a Silver snapshot")
    assert snapshot.current("claims")["snapshot_id"] == first.run_id
    frames, _, info = snapshot.read(spark, "claims", ("members", "claims"))
    assert frames["claims"].count() == 3 and info["consistent"]
    quarantine = str(repo / "data" / "quarantine" / "claims" / "claims")
    assert spark.read.format("delta").load(quarantine).count() == 1       # appended before the crash

    monkeypatch.setattr(incremental, "merge", original)
    results, recovered = run(spark)
    batch = results["claims"]["incremental"]["batches"][0]
    assert results["claims"]["status"] == "PASS" and (batch["inserted"], batch["quarantined"]) == (2, 1)
    assert spark.read.format("delta").load(quarantine).count() == 1       # not appended twice
    assert snapshot.current("claims")["snapshot_id"] == recovered.run_id
    assert sorted(rows(spark, repo)) == ["C1", "C2", "C3", "C4", "C5"]


def test_snapshot_mismatch_of_a_delta_table_is_rejected(spark, repo):
    _, ctx = run(spark)
    manifest = snapshot.current("claims")
    tampered = {**manifest, "snapshot_id": "BAD", "tables": {
        **manifest["tables"], "claims": {**manifest["tables"]["claims"], "fingerprint": "0" * 16},
        "payments": {**manifest["tables"]["payments"], "version": 7}}}
    snapshot.commit("claims", tampered)
    with pytest.raises(snapshot.SnapshotError) as error:
        snapshot.read(spark, "claims", ("members", "claims", "payments"))
    assert "claims: Delta version 0 does not match the snapshot's rows and fingerprint" in str(error.value)
    assert "payments: Delta version 7 cannot be read" in str(error.value)


def test_incremental_result_equals_a_full_load_of_the_surviving_rows(spark, repo):
    """The fingerprint covers the text of every row as received, so the same rows give the same fingerprint however
    they arrived."""
    run(spark)
    for table_rows, run_id, extracted in ((D2, "D2", "2010-01-15"), (CORRECTION, "D3", "2010-06-01"),
                                          (LATE, "D4", "2010-07-01"), (STALE, "D5", "2010-03-01"),
                                          (D2, "D6", "2010-08-01")):
        deliver(spark, repo, "claims", table_rows, run_id, f"{extracted} 00:00:00")
    results, _ = run(spark)
    survivors = [D1[0], CORRECTION[0], D1[2], *D2, LATE[0]]
    deliver(spark, repo, "members", MEMBERS, "F1", "2026-12-14T00:00:00Z", source="claims_full")
    deliver(spark, repo, "claims", survivors, "F1", "2026-12-14T00:00:00Z", source="claims_full")
    deliver(spark, repo, "payments", [("P1", "C1", "100.0")], "F1", "2026-12-14T00:00:00Z", source="claims_full")
    full, _ = run(spark, "claims_full")
    assert full["claims"]["status"] == "PASS" and full["claims"].get("format") is None
    assert results["claims"]["fingerprint"] == full["claims"]["fingerprint"]
    assert results["claims"]["silver_rows"] == full["claims"]["silver_rows"] == 6


def test_bronze_deliveries_feed_the_merge(spark, tmp_path, monkeypatch):
    """The real path: two deliveries ingested by one Bronze run, then merged by one Silver run in delivery order,
    with each delivery's extracted_at as the version time."""
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    (tmp_path / "config" / "lakehouse").mkdir(parents=True)
    (tmp_path / "config" / "lakehouse" / "silver.yaml").write_text(CONFIG, encoding="utf-8")
    (tmp_path / "config" / "lakehouse" / "bronze.yaml").write_text(
        "sources:\n  claims:\n    landing: data/landing/claims\n    deliveries: deliveries\n"
        "    csv: {header: true, multiLine: true, quote: '\"', escape: '\"', encoding: UTF-8, mode: FAILFAST}\n",
        encoding="utf-8")
    for delivery_id, extracted_at, tables in (
            ("D001", "2009-01-15T00:00:00Z", {"members": MEMBERS, "claims": [*D1, *D2],
                                                       "payments": [("P1", "C1", "100.0")]}),
            ("D002", "2010-06-01T00:00:00Z", {"claims": [*CORRECTION, *LATE]})):
        folder = tmp_path / "data" / "landing" / "claims" / "deliveries" / delivery_id
        folder.mkdir(parents=True)
        files = []
        for table, table_rows in tables.items():
            text = "\n".join([",".join(COLUMNS[table]), *(",".join(r) for r in table_rows)]) + "\n"
            (folder / f"{table}.csv").write_text(text, encoding="utf-8")
            files.append({"path": f"{table}.csv", "table": table, "rows": len(table_rows),
                          "sha256": bronze.sha256_of(folder / f"{table}.csv")})
        (folder / "delivery.json").write_text(json.dumps(
            {"delivery_id": delivery_id, "extracted_at": extracted_at, "files": files}), encoding="utf-8")
    ingested, _ = bronze.run_bronze(spark, "claims", run=RunContext("bronze_claims", log_dir=tmp_path / "runs"))
    assert [r["status"] for r in ingested] == ["ingested"] * 4
    results, _ = run(spark)
    first, second = results["claims"]["incremental"]["batches"]
    assert (first["inserted"], second["corrected"], second["inserted"], second["late_arriving"]) == (5, 1, 1, 1)
    assert rows(spark, tmp_path) == {"C1": 100.0, "C2": 250.0, "C3": 50.0, "C4": 80.0, "C5": 40.0, "C6": 30.0}
    times = spark.read.format("delta").load(str(tmp_path / "data" / "silver" / "claims" / "claims"))
    assert {r["clm_id"]: str(r["_version_time"]) for r in times.collect()}["C2"] == "2010-06-01 00:00:00"


def test_incremental_config_is_checked(repo):
    cfg = build.load_config("claims")
    for bad, message in (({"nope": {"version_time": "_extracted_at"}}, "not a table of this source"),
                         ({"claims": {}}, "needs version_time"),
                         ({"claims": {"version_time": "amount"}}, "must be a date or timestamp column"),
                         ({"claims": {"version_time": "_extracted_at", "business_date": "member_id"}},
                          "business_date 'member_id' must be a date or timestamp column")):
        with pytest.raises(build.SilverError, match=message):
            build.check_config({**cfg, "incremental": bad})
    build.check_config(cfg)
