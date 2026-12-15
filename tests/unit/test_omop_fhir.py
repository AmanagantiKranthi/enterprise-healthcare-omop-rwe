"""OMOP build for the FHIR source (cdm_mimic_fhir) end to end on a temporary repository: FHIR-shaped Silver tables,
the shared test vocabulary of omop_fixture, the real FHIR delta specs, coverage rules and CDM DDL. Checks the FHIR
decisions (FH-*) and that every gate passes. Made-up rows only; no real patient data."""

from __future__ import annotations

import json
import shutil
from datetime import date

import pytest
from omop_fixture import VOCAB_TABLES, silver_frames, write_snapshot
from pyspark.sql import functions as F

from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.omop import build, cdm_ddl

SOURCE = "mimic_iv_fhir_demo"
WHITE, BLACK, HISPANIC, NOT_HISPANIC = 8527, 8516, 38003563, 38003564

SCHEMAS = {
    "patients": "subject_id int, gender string, birth_date date, dod date, race_code string, race_text string, "
                "ethnicity_code string, marital_status string, resource_id string",
    "admissions": "subject_id int, hadm_id int, admittime string, dischtime string, encounter_class string, "
                  "priority string, admission_location string, discharge_location string, edregtime string, "
                  "edouttime string, resource_id string",
    "diagnoses_icd": "subject_id int, hadm_id int, icd_code string, icd_version smallint, resource_id string",
    "procedures_icd": "subject_id int, hadm_id int, chartdate string, icd_code string, icd_version smallint, "
                      "resource_id string",
    "labevents": "labevent_id int, subject_id int, hadm_id int, itemid int, charttime string, storetime string, "
                 "value string, valuenum double, comparator string, valueuom string, ref_range_lower double, "
                 "ref_range_upper double, priority string, status string, resource_id string",
    "prescriptions": "subject_id int, hadm_id int, pharmacy_id int, ingredient_seq smallint, starttime string, "
                     "stoptime string, authored_on string, drug string, ndc string, formulary_drug_cd string, "
                     "route string, status string, medication_resource_id string, resource_id string",
}
ROWS = {
    "patients": [(1, "F", date(2090, 5, 5), None, "2106-3", "White", "2186-5", "M", "pa"),
                 (2, "M", date(2069, 1, 1), date(2160, 6, 3), "UNK", "Unknown", "2135-2", "S", "pb"),
                 (3, "F", date(2130, 7, 7), date(2171, 1, 1), "2054-5", "Black", None, None, "pc")],
    "admissions": [
        (1, 10, "2150-01-05 10:00:00", "2150-01-08 12:00:00", "EMER", "EM", "EMERGENCY ROOM", "HOME",
         "2150-01-05 08:00:00", "2150-01-05 10:30:00", "ea"),
        (1, 11, "2150-03-01 09:00:00", "2150-03-02 09:00:00", "AMB", "EL", "PHYSICIAN REFERRAL", None, None, None,
         "eb"),
        (2, 20, "2160-06-01 10:00:00", "2160-06-03 10:00:00", "EMER", "UR", "WALK-IN/SELF REFERRAL", "DIED",
         "2160-06-01 11:00:00", "2160-06-01 12:00:00", "ec")],
    "diagnoses_icd": [(1, 10, "A000", 10, "c1"), (1, 10, "A000", 10, "c2"), (1, 10, "Z9981", 10, "c3"),
                      (1, 11, "25000", 9, "c4"), (2, 20, "XYZ", 10, "c5")],
    "procedures_icd": [(1, 10, "2150-01-06", "9904", 9, "x1"), (2, 20, "2160-06-02", "0DTJ4ZZ", 10, "x2")],
    "labevents": [
        (1001, 1, 10, 50001, "2150-01-06 07:00:00", None, "135", 135.0, None, "mEq/L", 133.0, 145.0, "ROUTINE",
         "final", "o1"),
        (1002, 1, None, 50001, "2150-01-07 08:00:00", None, "<0.5", None, "<", "mg/dL", None, None, None, "final",
         "o2"),
        (1005, 2, None, 50001, "2160-06-02 12:00:00", None, "1.5", 1.5, None, "mmol/L", 1.0, 2.0, None, "final",
         "o3")],
    "prescriptions": [
        (1, 10, 5001, 1, "2150-01-05 12:00:00", "2150-01-07 12:00:00", "2150-01-05 11:00:00", "Metformin",
         "00002751001", None, "PO", "completed", "m1", "r1"),
        # no validityPeriod in FHIR: the start falls back to authored_on (FH-D1)
        (1, 10, 5002, 1, None, None, "2150-01-06 08:00:00", "Heparin", None, None, "IV", "stopped", "m2", "r2"),
        # a MedicationMix of two medications; "Insulin" alone does not match the label map (FH-D2)
        (1, 11, 5003, 1, "2150-03-01 10:00:00", "2150-03-02 10:00:00", "2150-03-01 09:30:00", "Insulin",
         "11111111111", None, "SC", "completed", "m3", "r3"),
        (1, 11, 5003, 2, "2150-03-01 10:00:00", "2150-03-02 10:00:00", "2150-03-01 09:30:00", "Insulin", None,
         None, "SC", "completed", "m4", "r3")],
}
TIMESTAMPS = {"admittime", "dischtime", "edregtime", "edouttime", "charttime", "storetime", "starttime", "stoptime",
              "authored_on"}


@pytest.fixture(scope="module")
def frames(spark):
    vocab = silver_frames(spark)
    out = {t: vocab[t] for t in VOCAB_TABLES}
    for table, rows in ROWS.items():
        df = spark.createDataFrame(rows, SCHEMAS[table])
        out[table] = df.select(*[F.to_timestamp(c).alias(c) if c in TIMESTAMPS else
                                 F.to_date(c).alias(c) if c == "chartdate" else F.col(c) for c in df.columns])
    return out


@pytest.fixture(scope="module")
def repo(spark, tmp_path_factory, frames):
    """One temporary repository for the module: the build runs once and every test reads its output."""
    root = tmp_path_factory.mktemp("fhir_repo")
    for rel in (f"config/mappings/{SOURCE}", "config/mappings/coverage.yaml",
                "sql/ddl/postgresql/rendered/cdm_mimic_fhir/01_tables.sql"):
        src, dst = repo_root() / rel, root / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        (shutil.copytree if src.is_dir() else shutil.copy)(src, dst)
    (root / ".git").mkdir()
    (root / ".git" / "HEAD").write_text("0123456789abcdef0123456789abcdef01234567\n")
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("OMOP_REPO_ROOT", str(root))
        cdm_ddl.tables.cache_clear()
        for table in ROWS:
            path = root / "data" / "silver" / SOURCE / table
            frames[table].coalesce(1).write.parquet(str(path))
            (path / "_lineage.json").write_text(json.dumps({"silver_run_id": "S1", "silver_rows": frames[table].count(),
                                                            "fingerprint": f"fp-{table}"}))
        write_snapshot(root, SOURCE)
        vocab = root / "data" / "silver" / "vocab"
        for table in VOCAB_TABLES:
            frames[table].coalesce(1).write.parquet(str(vocab / table))
        (vocab / "_snapshot.json").write_text(json.dumps({"run_id": "V1", "versions": {"None": "v5.0 TEST"},
                                                          "stcm_sha256": "f" * 64}))
        yield root
    cdm_ddl.tables.cache_clear()


@pytest.fixture(scope="module")
def built(spark, repo):
    ctx = RunContext("omop_fhir_test", log_dir=repo / "data" / "_runs")
    schema, result, ctx = build.run_build(spark, SOURCE, skip_database=True, run=ctx)
    ctx.finish()
    assert (schema, result["status"]) == ("cdm_mimic_fhir", "PASS"), result.get("note")
    assert all(g["ok"] for g in result["gates"]), [g for g in result["gates"] if not g["ok"]]

    def table(name):
        return {r[0]: r for r in spark.read.parquet(str(repo / "data" / "omop" / schema / name)).collect()}
    return result, table


def test_every_table_is_built_and_every_gate_passes(built):
    result, _ = built
    assert sorted(result["written"]) == sorted(build.TABLES)
    assert result["written"]["person"]["rows"] == 3 and result["written"]["visit_occurrence"]["rows"] == 3


def test_person_uses_birth_date_and_omb_codes(built):
    _, table = built
    person = table("person")
    assert {p: (r["year_of_birth"], r["race_concept_id"], r["ethnicity_concept_id"], r["race_source_value"])
            for p, r in person.items()} == {1: (2090, WHITE, NOT_HISPANIC, "2106-3"), 2: (2069, 0, HISPANIC, "UNK"),
                                            3: (2130, BLACK, 0, "2054-5")}


def test_visit_source_is_the_encounter_class_and_ed_time_sets_the_concept(built):
    _, table = built
    visits = table("visit_occurrence")
    assert {v: (r["visit_concept_id"], r["visit_source_value"]) for v, r in visits.items()} == {
        10: (262, "EMER"), 11: (9201, "AMB"), 20: (262, "EMER")}
    assert str(visits[10]["visit_start_date"]) == "2150-01-05"                    # the ED registration (V-2)


def test_conditions_have_status_0_and_distinct_ids_for_a_repeated_code(built):
    result, table = built
    conditions = list(table("condition_occurrence").values())
    assert {r["condition_status_concept_id"] for r in conditions} == {0}
    assert {r["condition_status_source_value"] for r in conditions} == {None}
    repeated = [r for r in conditions if r["condition_source_value"] == "A000"]
    assert len(repeated) == 2 and len({r["condition_occurrence_id"] for r in repeated}) == 2
    assert result["metrics"]["fhir"]["condition_status_0"] == len(conditions)


def test_drug_start_falls_back_to_authored_on_and_mixes_give_one_row_per_medication(built):
    result, table = built
    drugs = list(table("drug_exposure").values())
    heparin = [r for r in drugs if r["drug_source_value"] == "Heparin"]
    assert len(heparin) == 1 and str(heparin[0]["drug_exposure_start_date"]) == "2150-01-06"
    assert heparin[0]["drug_exposure_end_date"] == heparin[0]["drug_exposure_start_date"]
    assert result["metrics"]["fhir"]["drug_start_from_authored_on"] == 1
    assert result["metrics"]["fhir"]["drug_start_missing"] == 0
    insulin = [r for r in drugs if r["visit_occurrence_id"] == 11]
    assert len(insulin) == 2 and {r["quantity"] for r in drugs} == {None}
    label_only = [r for r in insulin if r["drug_source_value"] == "Insulin"]
    assert [r["drug_concept_id"] for r in label_only] == [0]          # "Insulin" without strength: no label match


def test_death_has_type_ehr_and_no_datetime(built):
    _, table = built
    deaths = table("death")
    assert set(deaths) == {2, 3}
    assert {(r["death_type_concept_id"], r["death_datetime"]) for r in deaths.values()} == {(32817, None)}


def test_evidence_has_the_fhir_section_and_no_values(spark, repo, built):
    result, _ = built
    run = RunContext("omop_fhir_evidence", log_dir=repo / "data" / "_runs")
    text = build.write_evidence("cdm_mimic_fhir", run, result).read_text()
    run.finish()
    assert "## FHIR source" in text and "authored_on" in text and "Metformin" not in text


def test_the_csv_source_still_reads_its_own_silver_tables():
    assert build.silver_tables("mimic_iv_demo") == build.SILVER_TABLES
    assert "pharmacy" not in build.silver_tables(SOURCE)
