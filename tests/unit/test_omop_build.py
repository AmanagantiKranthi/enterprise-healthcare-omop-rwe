"""OMOP build end to end on a temporary repository (Silver Parquet + vocabulary snapshot + the real specs and DDL):
gates, staged publishing, lineage, reruns, and a gate failure that publishes nothing. The PostgreSQL load (atomic
swap; a foreign-key error rolls it back) runs only when OMOP_TEST_PG=1 (a throwaway database given by the POSTGRES_*
variables)."""

from __future__ import annotations

import json
import shutil
import uuid

import pytest
from pyspark.sql import functions as F

from omop_lakehouse.common import jdbc
from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.omop import build

REAL = repo_root()


@pytest.fixture
def repo(omop_repo):
    return omop_repo


def run(spark, repo, **kwargs):
    ctx = RunContext("omop_test", log_dir=repo / "data" / "_runs")
    schema, result, ctx = build.run_build(spark, "mimic_iv_demo", skip_database=True, run=ctx, **kwargs)
    ctx.finish()
    return schema, result, ctx


# The two helpers below build SQL from a schema name made by the test (omop_it_<hex>) and from build.TABLES.
def rows(spark, schema, table):
    return sorted(map(tuple, jdbc.read_query(spark, f"SELECT * FROM {schema}.{table}").collect()))  # noqa: S608


def table_count(spark, schema):
    sql = f"SELECT count(*) AS n FROM information_schema.tables WHERE table_schema = '{schema}'"  # noqa: S608
    return jdbc.read_query(spark, sql).first()["n"]


def test_build_publishes_every_table_with_lineage(spark, repo):
    schema, result, ctx = run(spark, repo)
    assert (schema, result["status"]) == ("cdm_mimic", "PASS"), result.get("note")
    assert {k: v["rows"] for k, v in result["written"].items()} == {
        "cdm_source": 1, "person": 3, "observation_period": 2, "visit_occurrence": 3, "condition_occurrence": 6,
        "procedure_occurrence": 4, "drug_exposure": 10, "measurement": 4, "observation": 15, "death": 2,
        "condition_era": 4, "drug_era": 5}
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


def test_failed_gate_publishes_nothing(spark, repo, silver, write_silver):
    shutil.rmtree(repo / "data" / "silver")
    write_silver(spark, repo, silver, admissions=silver["admissions"].withColumn(
        "dischtime", F.when(F.col("hadm_id") == 11, None).otherwise(F.col("dischtime"))))
    _, result, _ = run(spark, repo)
    assert result["status"] == "FAIL" and "gate(s) failed" in result["note"]
    failed = [(g["table"], g["check"]) for g in result["gates"] if not g["ok"]]
    assert ("visit_occurrence", "NOT NULL and varchar length (rows rejected by PostgreSQL)") in failed
    assert not (repo / "data" / "omop").exists()


def test_build_reads_one_silver_snapshot_and_rejects_a_mismatch(spark, repo):
    """M2: the CDM is built from the tables of one Silver snapshot; a published table that the snapshot does not
    name stops the build, unless the override is given (and then the evidence says so)."""
    lineage = repo / "data" / "silver" / "mimic_iv_demo" / "labevents" / "_lineage.json"
    lineage.write_text(json.dumps({**json.loads(lineage.read_text()), "silver_run_id": "S2"}))
    _, result, _ = run(spark, repo)
    assert result["status"] == "FAIL" and "labevents: the published table is run S2" in result["note"]
    assert not (repo / "data" / "omop").exists()
    schema, result, ctx = run(spark, repo, allow_snapshot_mismatch=True)
    assert result["status"] == "PASS", result.get("note")
    info = result["lineage"]["silver_snapshot"]
    assert (info["snapshot_id"], info["consistent"]) == ("SNAP1", False)
    text = build.write_evidence(schema, ctx, result).read_text(encoding="utf-8")
    assert "| Input Silver snapshot | `SNAP1` **NOT consistent, read with --allow-snapshot-mismatch**" in text


def test_missing_inputs_fail_clearly(spark, repo):
    shutil.rmtree(repo / "data" / "silver" / "vocab")
    _, result, _ = run(spark, repo)
    assert result["status"] == "FAIL" and "vocabulary snapshot not found" in result["note"]


def test_evidence_counts_only(spark, repo):
    schema, result, ctx = run(spark, repo)
    text = build.write_evidence(schema, ctx, result).read_text(encoding="utf-8")
    assert "**PASS**" in text and "| condition_occurrence | 6 | - |" in text
    assert "| Input Silver snapshot | `SNAP1` (consistent: every table at the version it names) |" in text
    assert "| Identity: 6 + 2 − 2 = 6 | = source |" in text
    assert "| prescriptions | 7 | 0 | 1 | 9 | 0 | 0 | 0 |" in text and "Not written: Device 1, Episode 0." in text
    assert "| measurement | 4 | 1 (25.00%) | 5% | 4 (100.00%) | 10% |" in text
    assert "A000" not in text and "WHITE" not in text and "Heparin" not in text and "Medicare" not in text


@pytest.mark.postgres
def test_load_database_is_atomic_with_foreign_keys(spark, repo):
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
        assert table_count(spark, build.load_schema(schema)) == 0          # shadow tables dropped after the swap

        # A load that breaks a foreign key (a condition for an unknown person) fails inside the swap transaction:
        # the CDM schema keeps the previous content, row for row.
        before = {t: rows(spark, schema, t) for t in build.TABLES}
        orphan = frames["condition_occurrence"].limit(1).withColumn("condition_occurrence_id", F.lit(999_999)) \
            .withColumn("person_id", F.lit(999_999)).withColumn("visit_occurrence_id", F.lit(None).cast("int"))
        broken = {**frames, "condition_occurrence": frames["condition_occurrence"].unionByName(orphan)}
        with pytest.raises(Exception, match="(?i)foreign key"):
            build.load_database(spark, schema, broken)
        after = {t: rows(spark, schema, t) for t in build.TABLES}
        assert after == before
    finally:
        jdbc.execute(spark, [f"DROP SCHEMA {schema} CASCADE", f"DROP SCHEMA IF EXISTS {schema}_load CASCADE"])


def test_matching_rule_skips_entries_without_a_spec(tmp_path, monkeypatch):
    (tmp_path / "config" / "mappings").mkdir(parents=True)
    (tmp_path / "config" / "mappings" / "coverage.yaml").write_text(
        "sources:\n  s:\n    entries:\n      - {name: hcpcs}\n      - {name: diagnoses, spec: condition_occurrence}\n",
        encoding="utf-8")
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    assert build.matching_rule("s", "condition_occurrence")["name"] == "diagnoses"
    with pytest.raises(build.BuildError, match="exactly one entry"):
        build.matching_rule("s", "drug_exposure")
