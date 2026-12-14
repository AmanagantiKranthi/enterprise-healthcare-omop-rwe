"""Silver on small synthetic Bronze batches: every row ends in Silver or quarantine with its reasons, strict typing,
duplicates and key conflicts, references against the new Silver rows, rules and warnings, the publish gates and
reruns."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from pyspark.sql import functions as F

from omop_lakehouse.common import snapshot
from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.silver import build

CONFIG = """
sources:
  demo:
    timestamp_format: "yyyy-MM-dd HH:mm:ss"
    date_format: "yyyy-MM-dd"
    max_quarantine_rate: {rate}
    tables:
      patients:
        columns: {{subject_id: int, gender: string, dod: date}}
        required: [subject_id, gender]
        key: [subject_id]
      admissions:
        columns: {{subject_id: int, hadm_id: int, admittime: timestamp, dischtime: timestamp}}
        required: [subject_id, hadm_id, admittime]
        key: [hadm_id]
        references: [{{columns: [subject_id], table: patients}}]
        rules:
          - {{id: ADM-1, severity: quarantine, check: "dischtime >= admittime"}}
          - {{id: ADM-W1, severity: warn, check: "dischtime IS NOT NULL"}}
"""
PATIENTS = [("1", "F", "2150-01-01"), ("2", "M", None), ("2", "M", None), ("3", "F", "2150-02-30"),
            ("x", "F", None), (None, "M", None), ("4", "F", None), ("4", "M", None), ("5", None, None)]
ADMISSIONS = [("1", "10", "2150-01-01 10:00:00", "2150-01-03 12:00:00"),
              ("2", "20", "2150-01-01 10:00:00", None),
              ("1", "30", "2150-01-05 10:00:00", "2150-01-04 10:00:00"),
              ("9", "40", "2150-01-01 10:00:00", "2150-01-02 10:00:00"),
              ("3", "50", "2150-01-01 10:00:00", "2150-01-02 10:00:00"),
              ("1", "60", "2150-1-1 10:00:00", "2150-01-02 10:00:00")]
COLUMNS = {"patients": ["subject_id", "gender", "dod"],
           "admissions": ["subject_id", "hadm_id", "admittime", "dischtime"]}


def add_batch(spark, repo: Path, table: str, rows, run_id: str, columns=None) -> None:
    """Write a Bronze batch the way the Bronze job does (text columns + ingestion columns) and its ledger entry."""
    columns = columns or COLUMNS[table]
    path = repo / "data" / "bronze" / "demo" / table / f"_run_id={run_id}"
    df = spark.createDataFrame(rows, ", ".join(f"{c} string" for c in columns))
    (df.withColumn("_source_file", F.lit(f"hosp/{table}.csv.gz")).withColumn("_source_sha256", F.lit(run_id))
       .withColumn("_ingested_at", F.lit("2026-12-03T00:00:00+00:00").cast("timestamp"))
       .coalesce(1).write.parquet(str(path)))
    entry = {"table": table, "file": f"hosp/{table}.csv.gz", "sha256": run_id, "rows": len(rows), "columns": columns,
             "run_id": run_id, "path": path.relative_to(repo).as_posix()}
    with (repo / "data" / "bronze" / "demo" / "_ledger.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(entry) + "\n")


def set_rate(repo: Path, rate: float) -> None:
    (repo / "config" / "lakehouse" / "silver.yaml").write_text(CONFIG.format(rate=rate), encoding="utf-8")


@pytest.fixture
def repo(spark, tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    (tmp_path / "config" / "lakehouse").mkdir(parents=True)
    set_rate(tmp_path, 0.9)
    (tmp_path / "data" / "bronze" / "demo").mkdir(parents=True)
    add_batch(spark, tmp_path, "patients", PATIENTS, "B1")
    add_batch(spark, tmp_path, "admissions", ADMISSIONS, "B1")
    return tmp_path


def run(spark, repo, **kwargs):
    ctx = RunContext("silver_demo", log_dir=repo / "data" / "_runs")
    results, ctx = build.run_silver(spark, "demo", run=ctx, **kwargs)
    ctx.finish()
    return {r["table"]: r for r in results}, ctx


def silver(spark, repo, table, layer="silver"):
    return spark.read.parquet(str(repo / "data" / layer / "demo" / table))


def test_every_row_ends_in_silver_or_quarantine_with_reasons(spark, repo):
    results, _ = run(spark, repo)
    p, a = results["patients"], results["admissions"]
    assert (p["status"], p["bronze_rows"], p["silver_rows"], p["quarantine_rows"]) == ("PASS", 9, 2, 7)
    assert p["reasons"] == {"exact_duplicate": 1, "invalid_date:dod": 1, "invalid_int:subject_id": 1,
                            "key_conflict": 2, "missing:gender": 1, "missing:subject_id": 1}
    # subject 3 was quarantined, so its admission is an orphan against the new Silver patients
    assert (a["status"], a["bronze_rows"], a["silver_rows"], a["quarantine_rows"]) == ("PASS", 6, 2, 4)
    assert a["reasons"] == {"ADM-1": 1, "invalid_timestamp:admittime": 1, "orphan:subject_id->patients": 2}
    assert a["warnings"] == {"ADM-W1": 1}


def test_silver_is_typed_and_quarantine_keeps_the_text(spark, repo):
    run(spark, repo)
    pats = silver(spark, repo, "patients")
    assert dict(pats.dtypes)["subject_id"] == "int" and dict(pats.dtypes)["dod"] == "date"
    assert sorted((r["subject_id"], str(r["dod"])) for r in pats.collect()) == [(1, "2150-01-01"), (2, "None")]
    adm = silver(spark, repo, "admissions")
    assert dict(adm.dtypes)["admittime"] == "timestamp"
    shown = adm.select("hadm_id", F.date_format("admittime", "yyyy-MM-dd HH:mm:ss").alias("t"), "_dq_warnings")
    assert sorted((r["hadm_id"], r["t"], r["_dq_warnings"]) for r in shown.collect()) == [
        (10, "2150-01-01 10:00:00", []), (20, "2150-01-01 10:00:00", ["ADM-W1"])]
    q = {r["subject_id"]: r for r in silver(spark, repo, "patients", "quarantine").collect()}
    assert dict(silver(spark, repo, "patients", "quarantine").dtypes)["subject_id"] == "string"
    assert q["3"]["dod"] == "2150-02-30" and q["3"]["_reasons"] == ["invalid_date:dod"]
    assert {r["_bronze_run_id"] for r in pats.collect()} == {"B1"}


def test_rerun_gives_the_same_content(spark, repo):
    first, ctx1 = run(spark, repo)
    second, ctx2 = run(spark, repo)
    assert first["admissions"]["fingerprint"] == second["admissions"]["fingerprint"]
    lineage = json.loads((repo / "data" / "silver" / "demo" / "patients" / "_lineage.json").read_text())
    assert lineage["silver_run_id"] == ctx2.run_id != ctx1.run_id
    assert (lineage["bronze_run_id"], lineage["silver_rows"], lineage["quarantine_rows"]) == ("B1", 2, 7)
    assert sorted(p.name for p in (repo / "data" / "silver" / "demo").iterdir()) == [
        "_snapshots", "admissions", "patients"]
    assert sorted(p.name for p in (repo / "data" / "quarantine" / "demo").iterdir()) == ["admissions", "patients"]


def test_latest_bronze_batch_is_used(spark, repo):
    run(spark, repo)
    add_batch(spark, repo, "patients", [("1", "F", None), ("2", "M", None), ("3", "F", None)], "B2")
    results, _ = run(spark, repo)
    assert (results["patients"]["bronze_run_id"], results["patients"]["silver_rows"]) == ("B2", 3)
    assert results["admissions"]["reasons"] == {"ADM-1": 1, "invalid_timestamp:admittime": 1,
                                                "orphan:subject_id->patients": 1}


def test_schema_change_fails_and_keeps_the_previous_silver(spark, repo):
    run(spark, repo)
    add_batch(spark, repo, "patients", [("1", "F", None, "x")], "B2", columns=[*COLUMNS["patients"], "extra"])
    results, _ = run(spark, repo)
    assert results["patients"]["status"] == "FAIL" and "new columns ['extra']" in results["patients"]["note"]
    assert results["admissions"]["status"] == "FAIL" and "failed in this run" in results["admissions"]["note"]
    assert silver(spark, repo, "patients").count() == 2


def test_quarantine_rate_gate_blocks_publishing(spark, repo):
    set_rate(repo, 0.5)
    results, _ = run(spark, repo)
    assert results["patients"]["status"] == "FAIL" and "quarantine rate" in results["patients"]["note"]
    assert not (repo / "data" / "silver" / "demo" / "patients").exists()
    assert [p.name for p in (repo / "data" / "silver" / "demo").iterdir()] == []


def test_selected_table_reads_its_parent_from_silver(spark, repo):
    _, first = run(spark, repo)
    results, second = run(spark, repo, tables=["admissions"])
    assert list(results) == ["admissions"] and results["admissions"]["silver_rows"] == 2
    current = snapshot.current("demo")
    assert current["snapshot_id"] == second.run_id and current["parent_snapshot_id"] == first.run_id
    assert current["tables"]["patients"]["version"] == first.run_id          # carried over
    assert current["tables"]["admissions"]["version"] == second.run_id
    assert current["tables"]["admissions"]["validated_against"] == {"patients": first.run_id}
    assert build.snapshot_outcome(second)["carried_over"] == ["patients"]


def test_a_passing_run_commits_one_snapshot_naming_every_table(spark, repo):
    results, ctx = run(spark, repo)
    current = snapshot.current("demo")
    assert current["snapshot_id"] == ctx.run_id and current["parent_snapshot_id"] is None
    for table in ("patients", "admissions"):
        entry = current["tables"][table]
        lineage = json.loads((repo / "data" / "silver" / "demo" / table / "_lineage.json").read_text())
        assert (entry["version"], entry["fingerprint"], entry["rows"], entry["bronze"]) == (
            lineage["silver_run_id"], results[table]["fingerprint"], results[table]["silver_rows"], ["B1"])
    assert current["tables"]["admissions"]["validated_against"] == {"patients": ctx.run_id}
    assert current["tables"]["patients"]["validated_against"] == {}


def test_a_failing_table_holds_the_others_and_keeps_the_snapshot(spark, repo):
    """M2: a run in which one table fails publishes none, so Silver never mixes two runs."""
    _, first = run(spark, repo)
    add_batch(spark, repo, "patients", [("1", "F", None), ("2", "M", None), ("3", "F", None)], "B2")
    add_batch(spark, repo, "admissions", [("1", "10", "2150-01-01 10:00:00", None, "x")], "B2",
              columns=[*COLUMNS["admissions"], "extra"])
    results, second = run(spark, repo)
    assert results["admissions"]["status"] == "FAIL"
    assert results["patients"]["status"] == "HELD" and "not published" in results["patients"]["note"]
    lineage = json.loads((repo / "data" / "silver" / "demo" / "patients" / "_lineage.json").read_text())
    assert lineage["silver_run_id"] == first.run_id and silver(spark, repo, "patients").count() == 2
    assert snapshot.current("demo")["snapshot_id"] == first.run_id
    assert build.snapshot_outcome(second) == {"committed": False, "problems": ["failed tables: ['admissions']"]}
    assert not (repo / "data" / "silver" / "demo" / "_staging").exists()


def test_a_parent_rebuilt_without_its_children_is_not_published(spark, repo):
    _, first = run(spark, repo)
    results, second = run(spark, repo, tables=["patients"])
    assert results["patients"]["status"] == "HELD"
    outcome = build.snapshot_outcome(second)
    assert outcome["committed"] is False
    assert outcome["problems"] == [f"admissions was checked against patients {first.run_id}, the snapshot has "
                                   f"patients {second.run_id} (rebuild admissions)"]
    assert snapshot.current("demo")["snapshot_id"] == first.run_id


def test_a_partial_run_needs_a_snapshot_to_carry_over(spark, repo):
    results, ctx = run(spark, repo, tables=["patients"])
    assert results["patients"]["status"] == "HELD"
    assert build.snapshot_outcome(ctx)["problems"] == ["tables missing from the snapshot: ['admissions']"]
    assert snapshot.current("demo") is None and not (repo / "data" / "silver" / "demo" / "patients").exists()


@pytest.mark.parametrize(("change", "message"), [
    (("admissions", "references", [{"columns": ["subject_id"], "table": "later"}]), "listed earlier"),
    (("patients", "columns", {"subject_id": "integer"}), "unknown types"),
    (("patients", "key", ["nope"]), "undeclared columns"),
])
def test_config_errors_fail_fast(change, message):
    cfg = yaml.safe_load(CONFIG.format(rate=0.1))["sources"]["demo"]
    table, field, value = change
    cfg["tables"][table][field] = value
    with pytest.raises(build.SilverError, match=message):
        build.check_config(cfg)


def test_evidence_has_counts_not_values(spark, repo):
    results, ctx = run(spark, repo)
    path = build.write_evidence("demo", build.load_config("demo"), ctx, list(results.values()))
    text = path.read_text(encoding="utf-8")
    assert "**PASS**" in text and "| patients |" in text and "| admissions | `ADM-W1` | warn |" in text
    assert f"| Snapshot | `{ctx.run_id}` committed" in text
    assert "2150-02-30" not in text and "2150-01-01" not in text
