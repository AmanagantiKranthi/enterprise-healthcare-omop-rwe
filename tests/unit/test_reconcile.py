"""Reconciliation on the OMOP fixture: the SQL second implementation runs in Spark SQL over views that stand in for
the staging schema (TEXT columns), the vocabulary and the CDM (portable SQL; PostgreSQL runs the same statements)."""

from __future__ import annotations

import pytest
import yaml
from omop_fixture import CONCEPTS, INGREDIENTS, MAPS_TO, SILVER_ROWS, SILVER_SCHEMAS, STCM, UNITS, prepare_repo
from pyspark.sql import functions as F

from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.omop import build, cdm_ddl
from omop_lakehouse.quality import reconcile

EXPECTED = {"rows_cdm_source": 1, "rows_person": 3, "rows_visit_occurrence": 3, "rows_observation_period": 2,
            "rows_condition_occurrence": 6, "condition_concept_0": 2, "source_diagnoses": 6,
            "routed_other_domains": 2, "extra_one_to_many": 2, "visits_er_and_inpatient": 2,
            "rows_procedure_occurrence": 4, "rows_measurement": 4, "rows_observation": 15, "rows_drug_exposure": 10,
            "rows_death": 2, "procedure_concept_0": 2, "measurement_concept_0": 1, "drug_rows_device_not_written": 1}
INFO = {"rows_condition_era": None, "rows_drug_era": None}    # no independent count: information only


def text(rows):
    return [tuple(None if v is None else str(v) for v in row) for row in rows]


def views(spark, root, change=None):
    """Staging (all TEXT), vocabulary and CDM stand-ins; `change` = (table, function) alters one CDM table."""
    for table, rows in SILVER_ROWS.items():
        schema = ", ".join(f"{c.split()[0]} string" for c in SILVER_SCHEMAS[table].split(", "))
        spark.createDataFrame(text(rows), schema).createOrReplaceGlobalTempView(table)
    concepts = {(i, "Condition", v, None, code, "class") for i, v, code in CONCEPTS}
    concepts |= {(b, d, "SNOMED", s, str(b), "class") for _, b, d, s in MAPS_TO}
    concepts |= {(i, "Unit", "UCUM", "S", code, "Unit") for i, code in UNITS}
    concepts |= {(t, d, "X", "S", str(t), "class") for _, _, t, d in STCM}
    concepts |= {(i, "Drug", "RxNorm", "S", str(i), "Ingredient") for _, i in INGREDIENTS}
    spark.createDataFrame(sorted(concepts), "concept_id int, domain_id string, vocabulary_id string, "
                          "standard_concept string, concept_code string, concept_class_id string") \
        .withColumn("invalid_reason", F.lit(None).cast("string")).createOrReplaceGlobalTempView("concept")
    spark.createDataFrame([(a, b, "Maps to", None) for a, b, _, _ in MAPS_TO],
                          "concept_id_1 int, concept_id_2 int, relationship_id string, invalid_reason string") \
        .createOrReplaceGlobalTempView("concept_relationship")
    spark.createDataFrame(INGREDIENTS, "descendant_concept_id int, ancestor_concept_id int") \
        .createOrReplaceGlobalTempView("concept_ancestor")
    spark.createDataFrame([("None", "v5.0 TEST")], "vocabulary_id string, vocabulary_version string") \
        .createOrReplaceGlobalTempView("vocabulary")
    for table in build.TABLES:
        df = spark.read.parquet(str(root / "data" / "omop" / "cdm_mimic" / table))
        if change and change[0] == table:
            df = change[1](df)
        df.createOrReplaceGlobalTempView(table)


def sql_reader(spark):
    def read(sql):
        for schema in ("cdm_mimic.", "src_mimic.", "vocab."):
            sql = sql.replace(schema, "global_temp.")
        return spark.sql(sql)
    return read


def write_config(root, expected=EXPECTED):
    config = {"sources": {"mimic_iv_demo": {
        "cdm_schema": "cdm_mimic", "staging_schema": "src_mimic", "vocab_schema": "vocab",
        "expected": {k: {"value": v, "basis": "fixture"} for k, v in {**expected, **INFO}.items()}}}}
    (root / "config" / "quality").mkdir(parents=True, exist_ok=True)
    (root / "config" / "quality" / "reconciliation.yaml").write_text(yaml.safe_dump(config), encoding="utf-8")


@pytest.fixture(scope="module")
def repo(spark, silver, tmp_path_factory):
    """Built once per module: a build and a rebuild from the same inputs (the reruns check needs two)."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        root = prepare_repo(spark, tmp_path_factory.mktemp("reconcile"), silver, monkeypatch)
        for _ in range(2):
            ctx = RunContext("omop_mimic_iv_demo", log_dir=root / "data" / "_runs")
            _, result, ctx = build.run_build(spark, "mimic_iv_demo", skip_database=True, run=ctx)
            ctx.finish("succeeded" if result["status"] == "PASS" else "failed")
            assert result["status"] == "PASS", result.get("note")
        write_config(root)
        yield root
    cdm_ddl.tables.cache_clear()


def reconcile_now(spark, repo, read_table=None):
    def parquet(schema, table):
        return spark.read.parquet(str(repo / "data" / "omop" / schema / table))
    ctx = RunContext("reconcile_test", log_dir=repo / "data" / "_runs")
    result, ctx = reconcile.run_reconcile(spark, "mimic_iv_demo", read_sql=sql_reader(spark),
                                          read_table=read_table or parquet, dialect="spark", run=ctx,
                                          write_table=lambda df, _, table: df.createOrReplaceGlobalTempView(table))
    ctx.finish()
    return {c["check"]: c for c in result["checks"]}, result, ctx


def query(spark, check):
    """One SQL check on its own (the full reconciliation runs once, in the first test)."""
    sql = reconcile.queries("cdm_mimic", "src_mimic", "vocab", "spark")[check]
    return sql_reader(spark)(sql).first()["n"]


def test_cdm_agrees_with_the_second_implementation(spark, repo):
    views(spark, repo)
    checks, result, ctx = reconcile_now(spark, repo)
    assert result["status"] == "PASS", [c for c in checks.values() if not c["ok"]]
    assert {k: checks[k]["actual"] for k in EXPECTED} == EXPECTED
    assert (checks["rows_condition_era"]["actual"], checks["rows_drug_era"]["actual"]) == (4, 5)
    assert all(checks[k]["actual"] == 0 for k in reconcile.DESCRIPTIONS)
    assert result["reruns"]["reruns_compared"] == 1 and result["reruns"]["reruns_differ"] == 0
    text_ = reconcile.write_evidence("mimic_iv_demo", ctx, result).read_text(encoding="utf-8")
    assert "**PASS**" in text_ and "| `condition_rows_differ` | 0 | 0 |" in text_
    assert "| `rows_drug_era` | n/a | 5 | fixture | INFO |" in text_
    assert "A000" not in text_ and "WHITE" not in text_ and "Heparin" not in text_
    assert "1 rebuild(s) compared" in text_


def test_a_wrong_concept_is_found_row_by_row(spark, repo):
    views(spark, repo, change=("condition_occurrence", lambda df: df.withColumn(
        "condition_concept_id", F.when(F.col("condition_occurrence_id") == 1, 903)
        .otherwise(F.col("condition_concept_id")))))
    assert query(spark, "condition_rows_differ") == 2          # missing expected row + unexpected actual row


def test_a_shifted_id_order_is_found(spark, repo):
    views(spark, repo, change=("condition_occurrence", lambda df: df.withColumn(
        "condition_occurrence_id", F.when(F.col("condition_occurrence_id") == 2, 3)
        .when(F.col("condition_occurrence_id") == 3, 2).otherwise(F.col("condition_occurrence_id")))))
    assert query(spark, "condition_rows_differ") == 4


def test_database_copy_that_differs_is_found(spark, repo):
    def database(schema, table):
        df = spark.read.parquet(str(repo / "data" / "omop" / schema / table))
        return df.withColumn("year_of_birth", F.col("year_of_birth") + 1) if table == "person" else df

    rows = reconcile.copies(spark, "cdm_mimic", database)
    assert [r["table"] for r in rows if not r["ok"]] == ["person"]


def test_expected_value_without_a_check_is_refused(spark, repo):
    write_config(repo, {**EXPECTED, "rows_unknown": 1})
    try:
        with pytest.raises(ValueError, match="rows_unknown"):
            reconcile_now(spark, repo)
    finally:
        write_config(repo)


@pytest.mark.parametrize(("table", "column", "check"), [
    ("measurement", "unit_concept_id", "measurement_rows_differ"),
    ("drug_exposure", "route_concept_id", "drug_rows_differ"),
    ("observation", "value_as_concept_id", "observation_rows_differ"),
    ("procedure_occurrence", "procedure_source_concept_id", "procedure_rows_differ"),
    ("drug_era", "gap_days", "drug_era_rows_differ"),
    ("condition_era", "condition_occurrence_count", "condition_era_rows_differ"),
    ("death", "death_type_concept_id", "death_rows_differ")])
def test_a_changed_value_in_a_week4_table_is_found(spark, repo, table, column, check):
    views(spark, repo, change=(table, lambda df: df.withColumn(column, F.coalesce(F.col(column), F.lit(0)) + 1)))
    assert query(spark, check) > 0


def test_observation_period_follows_every_event_table(spark, repo):
    views(spark, repo, change=("measurement", lambda df: df.withColumn(
        "measurement_date", F.date_sub(F.col("measurement_date"), 400))))
    assert query(spark, "observation_periods_differ") > 0      # a measurement before the period start
