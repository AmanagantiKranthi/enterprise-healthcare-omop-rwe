"""OMOP transforms on a tiny Silver + vocabulary fixture, with the real reviewed specs and the real CDM DDL:
lookups, visit classes and preceding visits, condition mapping (one-to-many, routing, no source concept, no standard
target), deterministic IDs, observation periods and the CDM_SOURCE row."""

from __future__ import annotations

from datetime import date

import pytest
from pyspark.sql import functions as F

from omop_lakehouse.common.specs import load_spec
from omop_lakehouse.omop import build, cdm_ddl, transforms

SOURCE = "mimic_iv_demo"
@pytest.fixture(scope="module")
def specs():
    return {t: load_spec(SOURCE, t) for t in build.TABLES}


@pytest.fixture(scope="module")
def built(silver, specs):
    visits = transforms.visit_occurrence(silver["admissions"], specs["visit_occurrence"])
    conditions, metrics = transforms.condition_occurrence(
        silver["diagnoses_icd"], silver["admissions"], silver["concept_source"], silver["maps_to"],
        specs["condition_occurrence"], build.matching_rule(SOURCE, "condition_occurrence"))
    return {"person": transforms.person(silver["patients"], silver["admissions"], specs["person"]),
            "visit_occurrence": visits, "condition_occurrence": conditions, "metrics": metrics,
            "observation_period": transforms.observation_period(
                {"visit_occurrence": visits, "condition_occurrence": conditions}, specs["observation_period"])}


def rows(df, key):
    return {r[key]: r for r in df.collect()}


def test_person_lookups_and_first_admission_race(built):
    p = rows(built["person"], "person_id")
    assert (p[1]["gender_concept_id"], p[1]["year_of_birth"], p[1]["race_concept_id"], p[1]["ethnicity_concept_id"]) \
        == (8532, 2090, 8527, 0)
    assert p[1]["race_source_value"] == "WHITE"          # earliest admission, not the later one
    assert (p[2]["gender_concept_id"], p[2]["race_concept_id"], p[2]["ethnicity_concept_id"]) == (8507, 0, 38003563)
    assert (p[3]["race_concept_id"], p[3]["ethnicity_concept_id"], p[3]["race_source_value"]) == (0, 0, None)


def test_visit_class_start_and_preceding_visit(built):
    v = rows(built["visit_occurrence"].select(
        "*", F.date_format("visit_start_datetime", "yyyy-MM-dd HH:mm").alias("start")), "visit_occurrence_id")
    assert (v[10]["visit_concept_id"], v[10]["start"], v[10]["preceding_visit_occurrence_id"]) == \
        (262, "2150-01-05 08:00", None)
    assert (v[11]["visit_concept_id"], v[11]["preceding_visit_occurrence_id"]) == (9201, 10)
    assert (v[20]["visit_concept_id"], v[20]["start"]) == (262, "2160-06-01 10:00")   # ED after admission
    assert (v[10]["admitted_from_concept_id"], v[11]["admitted_from_concept_id"],
            v[20]["admitted_from_concept_id"]) == (8870, 38004207, 0)
    assert (v[10]["discharged_to_concept_id"], v[11]["discharged_to_concept_id"],
            v[20]["discharged_to_concept_id"]) == (581476, None, 0)


def test_condition_mapping_routing_and_ids(built):
    got = sorted((r["condition_occurrence_id"], r["visit_occurrence_id"], r["condition_source_value"],
                  r["condition_concept_id"], r["condition_source_concept_id"], r["condition_status_concept_id"])
                 for r in built["condition_occurrence"].collect())
    assert got == [(1, 10, "A000", 900, 100, 32902), (2, 11, "25000", 902, 103, 32902),
                   (3, 11, "25000", 903, 103, 32902), (4, 11, "78650", 904, 105, 32908),
                   (5, 20, "XYZ", 0, 0, 32902), (6, 20, "0019", 0, 104, 32908)]
    m = built["metrics"]
    assert (m["source_rows"], m["written"], m["routed"], m["extra_one_to_many"]) == (6, 6, 2, 2)
    assert m["routed_by_domain"] == {"Observation": 2}
    assert (m["written_concept_0"], m["no_source_concept"], m["ambiguous_source_codes"]) == (2, 1, 0)


def test_condition_dates_are_visit_dates(built):
    c = built["condition_occurrence"].where("condition_occurrence_id = 1").first()
    assert (str(c["condition_start_date"]), str(c["condition_end_date"])) == ("2150-01-05", "2150-01-08")


def test_ambiguous_source_code_is_counted(silver, specs):
    extra = silver["concept_source"].limit(1).withColumn("concept_id", F.lit(107)).withColumn(
        "concept_code", F.lit("A0.00"))
    _, metrics = transforms.condition_occurrence(
        silver["diagnoses_icd"], silver["admissions"], silver["concept_source"].unionByName(extra),
        silver["maps_to"], specs["condition_occurrence"], build.matching_rule(SOURCE, "condition_occurrence"))
    assert metrics["ambiguous_source_codes"] == 1


def test_observation_period_spans_first_to_last_event(built):
    o = rows(built["observation_period"], "person_id")
    assert set(o) == {1, 2}                                  # person 3 has no event: no period invented
    assert (str(o[1]["observation_period_start_date"]), str(o[1]["observation_period_end_date"])) == \
        ("2150-01-05", "2150-03-02")
    assert (o[1]["observation_period_id"], o[1]["period_type_concept_id"]) == (1, 32828)


def test_cdm_source_literals_come_from_the_spec(spark, specs):
    row = transforms.cdm_source(spark, specs["cdm_source"], vocabulary_version="v5.0 TEST",
                                run_date=date(2026, 12, 3), git_commit="abc123").first()
    assert row["cdm_source_name"] == "MIMIC-IV Clinical Database Demo 2.2"
    assert row["cdm_source_abbreviation"] == "MIMIC-IV-Demo-2.2"
    assert row["cdm_etl_reference"] == "https://github.com/AmanagantiKranthi/enterprise-healthcare-omop-rwe @ abc123"
    assert (row["source_release_date"], row["cdm_release_date"]) == (date(2023, 1, 31), date(2026, 12, 3))
    assert (row["cdm_version"], row["cdm_version_concept_id"]) == ("5.4", 756265)
    assert row["vocabulary_version"] == "v5.0 TEST"
    assert row["source_description"].startswith("MIMIC-IV Clinical Database Demo 2.2 (PhysioNet, ODbL-1.0)")


def test_every_table_conforms_to_the_ddl(spark, built, specs):
    tables = {name: built[name] for name in ("person", "visit_occurrence", "condition_occurrence",
                                              "observation_period")}
    tables["cdm_source"] = transforms.cdm_source(spark, specs["cdm_source"], vocabulary_version="v5.0 TEST",
                                                 run_date=date(2026, 12, 3), git_commit="abc123")
    for name, df in tables.items():
        conformed = cdm_ddl.conform(df, "cdm_mimic", name)
        assert conformed.columns == [c.name for c in cdm_ddl.columns("cdm_mimic", name)]
        assert cdm_ddl.violations(conformed, "cdm_mimic", name) == {}, name


def test_ddl_violations_are_counted(spark):
    df = spark.createDataFrame([(1, None, "x" * 60)],
                               "person_id int, gender_concept_id int, gender_source_value string")
    cols = {c.name for c in cdm_ddl.columns("cdm_mimic", "person")}
    for name in cols - set(df.columns):
        df = df.withColumn(name, F.lit(0) if name in {"year_of_birth", "race_concept_id", "ethnicity_concept_id"}
                           else F.lit(None))
    found = cdm_ddl.violations(cdm_ddl.conform(df, "cdm_mimic", "person"), "cdm_mimic", "person")
    assert found == {"not_null:gender_concept_id": 1, "too_long:gender_source_value": 1}


def test_spec_literal_requires_a_quoted_value():
    with pytest.raises(Exception, match="no quoted literal"):
        transforms.spec_literal({"spec": "x", "fields": {"a": {"rule": "UTC date of the run"}}}, "a")


def test_timestamps_untouched_by_id_assignment(built):
    c = built["condition_occurrence"].where("condition_occurrence_id = 5").select(
        F.date_format("condition_start_datetime", "yyyy-MM-dd HH:mm:ss").alias("t")).first()
    assert c["t"] == "2160-06-01 10:00:00"


def test_condition_ids_do_not_depend_on_input_order(silver, specs, built):
    shuffled = silver["diagnoses_icd"].orderBy(F.col("icd_code").desc()).repartition(3)
    again, _ = transforms.condition_occurrence(
        shuffled, silver["admissions"], silver["concept_source"], silver["maps_to"], specs["condition_occurrence"],
        build.matching_rule(SOURCE, "condition_occurrence"))
    key = ["condition_occurrence_id", "visit_occurrence_id", "condition_source_value", "condition_concept_id"]
    assert sorted(again.select(key).collect()) == sorted(built["condition_occurrence"].select(key).collect())
