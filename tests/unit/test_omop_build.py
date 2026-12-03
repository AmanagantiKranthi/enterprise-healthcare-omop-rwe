"""OMOP build end to end on a temporary repository (Silver Parquet + vocabulary snapshot + the real specs and DDL):
gates, staged publishing, lineage, reruns, and a gate failure that publishes nothing. The PostgreSQL load runs only
when OMOP_TEST_PG=1 (a throwaway database given by the POSTGRES_* variables)."""

from __future__ import annotations

import json
import os
import shutil
import uuid
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from omop_lakehouse.common import jdbc
from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.omop import build

REAL = repo_root()


def write_silver(spark, root: Path, silver: dict, admissions=None) -> None:
    for table in build.SILVER_TABLES:
        df = admissions if (table == "admissions" and admissions is not None) else silver[table]
        path = root / "data" / "silver" / "mimic_iv_demo" / table
        df.coalesce(1).write.parquet(str(path))
        (path / "_lineage.json").write_text(json.dumps(
            {"silver_run_id": "S1", "silver_rows": df.count(), "fingerprint": f"fp-{table}"}))
    vocab = root / "data" / "silver" / "vocab"
    silver["concept_source"].coalesce(1).write.parquet(str(vocab / "concept_source"))
    silver["maps_to"].coalesce(1).write.parquet(str(vocab / "maps_to"))
    (vocab / "_snapshot.json").write_text(json.dumps({"run_id": "V1", "versions": {"None": "v5.0 TEST"}}))


@pytest.fixture
def repo(spark, tmp_path, monkeypatch, silver):
    for rel in ("config/mappings/mimic_iv_demo", "config/mappings/coverage.yaml",
                "sql/ddl/postgresql/rendered/cdm_mimic/01_tables.sql"):
        src, dst = REAL / rel, tmp_path / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        (shutil.copytree if src.is_dir() else shutil.copy)(src, dst)
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "HEAD").write_text("0123456789abcdef0123456789abcdef01234567\n")
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    build.cdm_ddl.tables.cache_clear()
    write_silver(spark, tmp_path, silver)
    yield tmp_path
    build.cdm_ddl.tables.cache_clear()


def run(spark, repo, **kwargs):
    ctx = RunContext("omop_test", log_dir=repo / "data" / "_runs")
    schema, result, ctx = build.run_build(spark, "mimic_iv_demo", skip_database=True, run=ctx, **kwargs)
    ctx.finish()
    return schema, result, ctx


def test_build_publishes_every_table_with_lineage(spark, repo):
    schema, result, ctx = run(spark, repo)
    assert (schema, result["status"]) == ("cdm_mimic", "PASS"), result.get("note")
    assert {k: v["rows"] for k, v in result["written"].items()} == {
        "cdm_source": 1, "person": 3, "observation_period": 2, "visit_occurrence": 3, "condition_occurrence": 6}
    assert all(g["ok"] for g in result["gates"])
    out = repo / "data" / "omop" / "cdm_mimic"
    assert sorted(p.name for p in out.iterdir()) == sorted(build.TABLES)
    lineage = json.loads((out / "condition_occurrence" / "_lineage.json").read_text())
    assert lineage["inputs"]["vocabulary"]["release"] == "v5.0 TEST" and lineage["run_id"] == ctx.run_id
    cdm_source = spark.read.parquet(str(out / "cdm_source")).first()
    assert cdm_source["cdm_etl_reference"].endswith("@ 0123456789abcdef0123456789abcdef01234567")


def test_rerun_gives_identical_tables(spark, repo):
    _, first, _ = run(spark, repo)
    _, second, _ = run(spark, repo)
    assert {k: v["fingerprint"] for k, v in first["written"].items() if k != "cdm_source"} == \
        {k: v["fingerprint"] for k, v in second["written"].items() if k != "cdm_source"}


def test_failed_gate_publishes_nothing(spark, repo, silver):
    shutil.rmtree(repo / "data" / "silver")
    write_silver(spark, repo, silver, admissions=silver["admissions"].withColumn(
        "dischtime", F.when(F.col("hadm_id") == 11, None).otherwise(F.col("dischtime"))))
    _, result, _ = run(spark, repo)
    assert result["status"] == "FAIL" and "gate(s) failed" in result["note"]
    failed = [(g["table"], g["check"]) for g in result["gates"] if not g["ok"]]
    assert ("visit_occurrence", "NOT NULL and varchar length (rows rejected by PostgreSQL)") in failed
    assert not (repo / "data" / "omop").exists()


def test_missing_inputs_fail_clearly(spark, repo):
    shutil.rmtree(repo / "data" / "silver" / "vocab")
    _, result, _ = run(spark, repo)
    assert result["status"] == "FAIL" and "vocabulary snapshot not found" in result["note"]


def test_evidence_counts_only(spark, repo):
    schema, result, ctx = run(spark, repo)
    text = build.write_evidence(schema, ctx, result).read_text(encoding="utf-8")
    assert "**PASS**" in text and "| condition_occurrence | 6 | - |" in text
    assert "| Identity: 6 + 2 − 2 = 6 | = source |" in text
    assert "A000" not in text and "WHITE" not in text


@pytest.mark.skipif(os.environ.get("OMOP_TEST_PG") != "1", reason="needs a throwaway PostgreSQL (OMOP_TEST_PG=1)")
def test_load_database_twice_with_foreign_keys(spark, repo):
    _, result, _ = run(spark, repo)
    assert result["status"] == "PASS"
    schema = f"omop_it_{uuid.uuid4().hex[:8]}"
    ddl = (REAL / "sql/ddl/postgresql/rendered/cdm_mimic/01_tables.sql").read_text().replace("cdm_mimic.", f"{schema}.")
    fks = [line.replace("cdm_mimic.", f"{schema}.") for line in
           (REAL / "sql/ddl/postgresql/rendered/cdm_mimic/04_foreign_keys.sql").read_text().splitlines()
           if "REFERENCES cdm_mimic.PERSON " in line or "REFERENCES cdm_mimic.VISIT_OCCURRENCE " in line]
    pks = [line.replace("cdm_mimic.", f"{schema}.") for line in
           (REAL / "sql/ddl/postgresql/rendered/cdm_mimic/02_primary_keys.sql").read_text().splitlines()
           if "PRIMARY KEY" in line]
    jdbc.execute(spark, [f"CREATE SCHEMA {schema}", ddl, *pks, *fks])
    try:
        frames = {t: spark.read.parquet(str(repo / "data" / "omop" / "cdm_mimic" / t)) for t in build.TABLES}
        expected = {t: v["rows"] for t, v in result["written"].items()}
        assert build.load_database(spark, schema, frames) == expected
        assert build.load_database(spark, schema, frames) == expected     # TRUNCATE works with the FKs in place
    finally:
        jdbc.execute(spark, [f"DROP SCHEMA {schema} CASCADE"])
