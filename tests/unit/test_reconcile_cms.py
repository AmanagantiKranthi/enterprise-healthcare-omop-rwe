"""Claims reconciliation (omop_lakehouse.quality.reconcile_cms): the SQL second implementation of the claims ETL.

Without a database: every check's SQL builds against the cdm_synpuf DDL. With a throwaway PostgreSQL
(OMOP_TEST_PG=1): the tiny synthetic DE-SynPUF of test_claims_build is built by Spark, loaded into PostgreSQL next to
TEXT staging tables and a vocabulary stand-in; the SQL recomputes every CDM table and must agree row for row; a
changed CDM row must be found. No real data."""

from __future__ import annotations

import os
import shutil
import uuid
from datetime import date

import pytest
import yaml
from test_claims_build import (
    CONCEPTS,
    DATA,
    MAPS,
    SOURCE,
    repo,  # noqa: F401  (fixture)
)

from omop_lakehouse.common import jdbc
from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.omop import build, cdm_ddl, claims_build
from omop_lakehouse.quality import reconcile_cms


def test_every_check_builds_against_the_ddl():
    sql = reconcile_cms.checks("cdm_synpuf", "src_cms", "vocab")
    differ = {name for name in sql if name.endswith("_rows_differ")}
    assert differ == {f"{t}_rows_differ" for t in reconcile_cms.TABLES}
    assert differ <= set(reconcile_cms.DESCRIPTIONS)
    assert all(s.count("(") == s.count(")") for s in sql.values())
    work = dict(reconcile_cms.work_statements("src_cms", "vocab"))
    assert list(work) == ["rc_bene", "rc_claims", "rc_keys", "rc_cv", "rc_visits", "rc_codes", "rc_heads", "rc_map",
                          "rc_events"]
    assert all(s.count("(") == s.count(")") for s in work.values())
    codes = work["rc_codes"]          # 62 code fields per facility claim, 34 per carrier claim (restated field lists)
    assert codes.count("x.hcpcs_cd_45") == 2 and codes.count("x.line_icd9_dgns_cd_13") == 2


def test_unknown_expected_column_is_rejected():
    with pytest.raises(ValueError, match="not in the DDL"):
        reconcile_cms.differ("cdm_synpuf", "person", {"no_such_column": "1"}, "x")


def as_text(value):
    if value is None:
        return None
    if isinstance(value, date):
        return value.strftime("%Y%m%d")
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def staging_frames(spark):
    """DATA as the staging schema sees it: every column TEXT, dates as YYYYMMDD (COPY of the landing CSV)."""
    silver = yaml.safe_load(open(os.path.join(os.environ["OMOP_REPO_ROOT"], "config", "lakehouse", "silver.yaml"),
                                 encoding="utf-8"))["sources"]["cms_desynpuf_sample1"]["tables"]
    frames = {}
    for table, rows in DATA.items():
        columns = list(silver[table]["columns"])
        frames[table] = spark.createDataFrame([tuple(as_text(r.get(c)) for c in columns) for r in rows],
                                              ", ".join(f"`{c}` string" for c in columns))
    return frames


def vocabulary_frames(spark):
    targets = {t: d for _, t, d in MAPS}
    rows = {}
    for concept_id, domain, vocabulary, code in CONCEPTS:
        rows[concept_id] = (concept_id, f"name {concept_id}", domain, vocabulary, "x",
                            "S" if concept_id in targets else None, code)
    for target, domain in targets.items():
        rows.setdefault(target, (target, f"name {target}", domain, "SNOMED", "x", "S", str(target)))
    for ingredient in (1503297, 1518254):           # the drug targets are their own ingredients (drug_era)
        rows[ingredient] = (ingredient, f"name {ingredient}", "Drug", "RxNorm", "Ingredient", "S", str(ingredient))
    concept = spark.createDataFrame(
        [(*r, date(1970, 1, 1), date(2099, 12, 31), None) for r in rows.values()],
        "concept_id int, concept_name string, domain_id string, vocabulary_id string, concept_class_id string, "
        "standard_concept string, concept_code string, valid_start_date date, valid_end_date date, "
        "invalid_reason string")
    relationship = spark.createDataFrame(
        [(s, t, "Maps to", date(1970, 1, 1), date(2099, 12, 31), None) for s, t, _ in MAPS],
        "concept_id_1 int, concept_id_2 int, relationship_id string, valid_start_date date, valid_end_date date, "
        "invalid_reason string")
    ancestor = spark.createDataFrame([(i, i, 0, 0) for i in (1503297, 1518254)],
                                     "ancestor_concept_id int, descendant_concept_id int, "
                                     "min_levels_of_separation int, max_levels_of_separation int")
    vocabulary = spark.createDataFrame([("None", "OMOP", "test 1")],
                                       "vocabulary_id string, vocabulary_name string, vocabulary_version string")
    return {"concept": concept, "concept_relationship": relationship, "concept_ancestor": ancestor,
            "vocabulary": vocabulary}


@pytest.mark.skipif(os.environ.get("OMOP_TEST_PG") != "1", reason="needs a throwaway PostgreSQL (OMOP_TEST_PG=1)")
def test_second_implementation_agrees_and_finds_a_change(spark, repo):  # noqa: F811
    tag = uuid.uuid4().hex[:8]
    cdm, stg, voc = f"rc_it_{tag}", f"rc_it_{tag}_stg", f"rc_it_{tag}_voc"
    rendered = repo / "sql" / "ddl" / "postgresql" / "rendered"
    shutil.copytree(rendered / "cdm_synpuf", rendered / cdm)
    for f in (rendered / cdm).glob("*.sql"):
        f.write_text(f.read_text(encoding="utf-8").replace("cdm_synpuf.", f"{cdm}."), encoding="utf-8")
    cdm_ddl.tables.cache_clear()
    (repo / "config" / "quality").mkdir(parents=True, exist_ok=True)
    (repo / "config" / "quality" / "reconciliation.yaml").write_text(yaml.safe_dump({"sources": {SOURCE: {
        "cdm_schema": cdm, "staging_schema": stg, "vocab_schema": voc,
        "expected": {"staging_rows": {"value": sum(len(r) for r in DATA.values()), "basis": "test data"},
                     "rows_person": {"value": 3, "basis": "test data"}}}}}), encoding="utf-8")

    run = RunContext("claims_test", log_dir=repo / "data" / "_runs")
    run.git_commit = "test"
    _, result, run = claims_build.run_build(spark, SOURCE, cdm, skip_database=True, run=run)
    run.finish()
    assert result["status"] == "PASS"
    ddl = (rendered / cdm / "01_tables.sql").read_text(encoding="utf-8")
    jdbc.execute(spark, [f"CREATE SCHEMA {cdm}", f"CREATE SCHEMA {stg}", f"CREATE SCHEMA {voc}", ddl])
    try:
        for table, df in staging_frames(spark).items():
            jdbc.write_table(df, stg, table, truncate_first=True)
        for table, df in vocabulary_frames(spark).items():
            jdbc.write_table(df, voc, table, truncate_first=True)
        frames = {t: spark.read.parquet(str(repo / "data" / "omop" / cdm / t)) for t in claims_build.TABLES}
        build.load_database(spark, cdm, frames, claims_build.TABLES)

        def reconcile(**kw):
            return reconcile_cms.run_reconcile(
                spark, SOURCE, execute=lambda s: jdbc.execute(spark, s), read_sql=lambda q: jdbc.read_query(spark, q),
                write_table=lambda df, schema, table: jdbc.write_table(df, schema, table, truncate_first=False),
                read_table=lambda schema, table: jdbc.read_table(spark, schema, table),
                run=RunContext("reconcile_test", log_dir=repo / "data" / "_runs"), **kw)[0]

        first = reconcile()
        failed = [(c["check"], c["actual"]) for c in first["checks"] if not c["ok"]]
        assert first["status"] == "PASS", failed
        assert len([c for c in first["checks"] if c["check"].endswith("_rows_differ")]) == 16
        left = ("SELECT count(*) AS n FROM information_schema.tables "  # noqa: S608 (generated test schema name)
                f"WHERE table_schema = '{stg}' AND table_name LIKE 'rc%'")
        assert jdbc.read_query(spark, left).first()["n"] == 0

        # One changed concept in the CDM: the row is in one side only, in each direction (2), and the copy differs.
        change = (f"UPDATE {cdm}.condition_occurrence SET condition_concept_id = 0 "  # noqa: S608 (test schema)
                  "WHERE condition_occurrence_id = 1")
        jdbc.execute(spark, [change])
        second = {c["check"]: c for c in reconcile()["checks"]}
        assert second["condition_occurrence_rows_differ"]["actual"] == 2
        assert second["condition_era_rows_differ"]["actual"] > 0        # the eras no longer follow the occurrences
        assert second["tables_whose_copies_differ"]["actual"] == 1
        assert second["person_rows_differ"]["actual"] == 0
    finally:
        jdbc.execute(spark, [f"DROP SCHEMA IF EXISTS {s} CASCADE" for s in (cdm, f"{cdm}_load", stg, voc)])
        cdm_ddl.tables.cache_clear()
