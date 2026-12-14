"""The tiny OMOP fixture (synthetic, no real patient data): rows, and helpers that lay out a temporary repository.
Shared by conftest and the tests. Every Silver table is given as (schema, rows) with timestamps as text; the same
rows, all as text, stand in for the staging schema in the reconciliation tests."""

from __future__ import annotations

import json
import shutil
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.omop import cdm_ddl

PATIENTS = [(1, "F", 60, 2150, "2150 - 2152", None), (2, "M", 91, 2160, "2158 - 2160", date(2160, 6, 3)),
            (3, "F", 40, 2170, "2170 - 2172", date(2171, 1, 1))]
ADMISSIONS = [  # subject, hadm, admit, disch, edreg, type, admission_location, discharge_location, race,
    #             insurance, marital_status, language, deathtime
    (1, 10, "2150-01-05 10:00:00", "2150-01-08 12:00:00", "2150-01-05 08:00:00", "EW EMER.", "EMERGENCY ROOM",
     "HOME", "WHITE", "Medicare", "MARRIED", "ENGLISH", None),
    (1, 11, "2150-03-01 09:00:00", "2150-03-02 09:00:00", None, "ELECTIVE", "PHYSICIAN REFERRAL", None,
     "BLACK/AFRICAN AMERICAN", "Other", None, "?", None),
    (2, 20, "2160-06-01 10:00:00", "2160-06-03 10:00:00", "2160-06-01 11:00:00", "URGENT", "WALK-IN/SELF REFERRAL",
     "DIED", "HISPANIC/LATINO - PUERTO RICAN", "Medicaid", "SINGLE", "ENGLISH", "2160-06-03 09:00:00"),
]
DIAGNOSES = [(1, 10, 1, "A000", 10), (1, 10, 2, "Z9981", 10), (1, 11, 1, "25000", 9), (1, 11, 2, "78650", 9),
             (2, 20, 1, "XYZ", 10), (2, 20, 2, "0019", 9)]
PROCEDURES = [  # subject, hadm, seq_num, chartdate, icd_code, icd_version
    (1, 10, 1, "2150-01-06", "9904", 9), (1, 10, 2, "2150-01-06", "9918", 9),
    (2, 20, 1, "2160-06-02", "0DTJ4ZZ", 10), (2, 20, 2, "2160-06-02", "XXXXXXX", 10)]
HCPCS = [(1, 10, "2150-01-05", "G0378", 1), (2, 20, "2160-06-01", "99223", 1)]  # subject, hadm, chartdate, code, seq
LABS = [  # labevent_id, subject, hadm, itemid, charttime, value, valuenum, valueuom, ref low, ref high
    (1001, 1, 10, 50001, "2150-01-06 07:00:00", "135", 135.0, "mEq/L", 133.0, 145.0),
    (1002, 1, None, 50001, "2150-01-07 08:00:00", "<0.5", None, "mg/dL", None, None),     # in visit 10's window
    (1003, 1, None, 50003, "2149-12-01 09:00:00", "abc", None, None, None, None),        # outpatient, no item map
    (1004, 2, 20, 50002, "2160-06-02 10:00:00", "POS", None, "xyz", None, None),         # item -> Observation
    (1005, 2, None, 50001, "2160-06-02 12:00:00", "1.5", 1.5, "mmol/L", 1.0, 2.0)]
PRESCRIPTIONS = [  # subject, hadm, pharmacy_id, start, stop, drug_type, drug, ndc, prod_strength, form_val_disp,
    #                form_unit_disp, route
    (1, 10, 5001, "2150-01-05 12:00:00", "2150-01-07 12:00:00", "MAIN", "Metformin", "00002751001", "500mg Tab",
     "1", "TAB", "PO"),                                                    # NDC -> two drug concepts
    (1, 10, 5002, "2150-01-06 09:00:00", "2150-01-05 09:00:00", "MAIN", "Bag", "0", "5000 UNIT", "1-2", "BAG",
     "IV"),                                                                # stop < start; container -> medication
    (1, 11, 5003, "2150-03-01 10:00:00", None, "MAIN", "Insulin", "11111111111", "100 units/mL", "10", "mL", "SC"),
    (2, 20, 5004, "2160-06-01 12:00:00", "2160-06-02 12:00:00", "MAIN", "Syringe", "00409487701", None, "2", "SYR",
     None),                                                                # NDC -> Device: not written
    (2, 20, 5005, "2160-06-02 08:00:00", "2160-06-02 20:00:00", "MAIN", "Mystery", None, None, None, None, "IV"),
    (1, 11, 5006, "2150-03-01 12:00:00", "2150-03-02 08:00:00", "MAIN", "Metformin", "00002751001", "500mg Tab",
     "2", "TAB", "PO"),
    (1, 10, 5007, "2150-01-25 08:00:00", "2150-01-26 08:00:00", "MAIN", "Metformin", "00002751001", "500mg Tab",
     "1", "TAB", "PO")]
PHARMACY = [(5001, "Metformin"), (5002, "Heparin"), (5003, "Insulin"), (5004, "Syringe"), (5005, "Mystery"),
            (5006, "Metformin"), (5007, "Metformin")]
DRGCODES = [(1, 10, "HCFA", "291", "HEART FAILURE"), (1, 10, "APR", "194", "Heart Failure"),
            (2, 20, "HCFA", "999", None)]

CONCEPTS = [(100, "ICD10CM", "A00.0"), (101, "ICD10CM", "Z99.81"), (103, "ICD9CM", "250.00"),
            (104, "ICD9CM", "001.9"), (105, "ICD9CM", "786.50"), (110, "ICD9Proc", "99.04"),
            (112, "ICD9Proc", "99.18"), (111, "ICD10PCS", "0DTJ4ZZ"), (120, "HCPCS", "G0378"),
            (130, "NDC", "00002751001"), (131, "NDC", "00409487701"), (132, "NDC", "11111111111")]
MAPS_TO = [  # source, target, target domain, target standard
    (100, 900, "Condition", "S"), (101, 901, "Observation", "S"), (103, 902, "Condition", "S"),
    (103, 903, "Condition", "S"), (104, 906, "Condition", None), (105, 904, "Condition", "S"),
    (105, 905, "Observation", "S"), (110, 910, "Procedure", "S"), (112, 913, "Drug", "S"),
    (111, 911, "Procedure", "S"), (120, 920, "Observation", "S"), (130, 930, "Drug", "S"), (130, 931, "Drug", "S"),
    (131, 932, "Device", "S")]
UNITS = [(410, "mg/dL"), (411, "mmol/L")]                                   # valid standard UCUM concepts
STCM = [  # source_vocabulary_id, source_code, target, target domain
    ("mimiciv_meas_lab_loinc", "50001", 300, "Measurement"), ("mimiciv_meas_lab_loinc", "50002", 301, "Observation"),
    ("mimiciv_meas_unit", "mEq/L", 400, "Unit"), ("mimiciv_drug_ndc", "Insulin 100 units/mL", 500, "Drug"),
    ("mimiciv_drug_ndc", "Heparin 5000 UNIT", 501, "Drug"), ("mimiciv_drug_route", "IV", 600, "Route"),
    ("mimiciv_drug_route", "PO", 601, "Route"), ("mimiciv_obs_insurance", "Medicare", 700, "Meas Value"),
    ("mimiciv_obs_insurance", "Medicaid", 701, "Meas Value"), ("mimiciv_obs_marital", "MARRIED", 702, "Meas Value"),
    ("mimiciv_obs_language", "ENGLISH", 703, "Language"), ("mimiciv_obs_drgcodes", "HEART FAILURE", 704,
                                                           "Observation")]
INGREDIENTS = [(930, 1001), (931, 1001), (500, 1002), (501, 1003), (913, 1004)]   # drug -> ingredient

SILVER_SCHEMAS = {
    "patients": "subject_id int, gender string, anchor_age smallint, anchor_year smallint, anchor_year_group string, "
                "dod date",
    "admissions": "subject_id int, hadm_id int, admittime string, dischtime string, edregtime string, "
                  "admission_type string, admission_location string, discharge_location string, race string, "
                  "insurance string, marital_status string, language string, deathtime string",
    "diagnoses_icd": "subject_id int, hadm_id int, seq_num int, icd_code string, icd_version smallint",
    "procedures_icd": "subject_id int, hadm_id int, seq_num int, chartdate string, icd_code string, "
                      "icd_version smallint",
    "hcpcsevents": "subject_id int, hadm_id int, chartdate string, hcpcs_cd string, seq_num int",
    "labevents": "labevent_id int, subject_id int, hadm_id int, itemid int, charttime string, value string, "
                 "valuenum double, valueuom string, ref_range_lower double, ref_range_upper double",
    "prescriptions": "subject_id int, hadm_id int, pharmacy_id int, starttime string, stoptime string, "
                     "drug_type string, drug string, ndc string, prod_strength string, form_val_disp string, "
                     "form_unit_disp string, route string",
    "pharmacy": "pharmacy_id int, medication string",
    "drgcodes": "subject_id int, hadm_id int, drg_type string, drg_code string, description string",
}
SILVER_ROWS = {"patients": PATIENTS, "admissions": ADMISSIONS, "diagnoses_icd": DIAGNOSES,
               "procedures_icd": PROCEDURES, "hcpcsevents": HCPCS, "labevents": LABS, "prescriptions": PRESCRIPTIONS,
               "pharmacy": PHARMACY, "drgcodes": DRGCODES}
TIMESTAMPS = {"admittime", "dischtime", "edregtime", "deathtime", "charttime", "starttime", "stoptime"}
DATES = {"chartdate"}
SILVER_TABLES = tuple(SILVER_ROWS)
CONCEPT_SCHEMA = ("concept_id int, concept_name string, domain_id string, vocabulary_id string, "
                  "concept_class_id string, standard_concept string, concept_code string, valid_start_date date, "
                  "valid_end_date date, invalid_reason string")


def silver_frames(spark) -> dict:
    """Typed Silver tables and the vocabulary snapshot tables of the fixture."""
    frames = {}
    for table, rows in SILVER_ROWS.items():
        df = spark.createDataFrame(rows, SILVER_SCHEMAS[table])
        frames[table] = df.select(*[F.to_timestamp(c).alias(c) if c in TIMESTAMPS else
                                    F.to_date(c).alias(c) if c in DATES else F.col(c) for c in df.columns])
    start, end = date(2000, 1, 1), date(2099, 12, 31)
    frames["concept_source"] = spark.createDataFrame(
        [(i, f"name {i}", "Condition", v, "class", None, code, start, end, None) for i, v, code in CONCEPTS],
        CONCEPT_SCHEMA)
    frames["maps_to"] = spark.createDataFrame(
        [(a, b, "Maps to", start, end, None, d, "SNOMED", "Clinical Finding", s, None) for a, b, d, s in MAPS_TO],
        "concept_id_1 int, concept_id_2 int, relationship_id string, valid_start_date date, valid_end_date date, "
        "invalid_reason string, target_domain_id string, target_vocabulary_id string, "
        "target_concept_class_id string, target_standard_concept string, target_invalid_reason string")
    frames["concept_unit"] = spark.createDataFrame(
        [(i, code, "Unit", "UCUM", "Unit", "S", code, start, end, None) for i, code in UNITS], CONCEPT_SCHEMA)
    frames["stcm"] = spark.createDataFrame(
        [(code, 0, voc, code, target, "X", start, end, None) for voc, code, target, _ in STCM],
        "source_code string, source_concept_id int, source_vocabulary_id string, source_code_description string, "
        "target_concept_id int, target_vocabulary_id string, valid_start_date date, valid_end_date date, "
        "invalid_reason string")
    frames["stcm_target"] = spark.createDataFrame(
        sorted({(t, f"name {t}", d, "X", "class", "S", str(t), start, end, None) for _, _, t, d in STCM}),
        CONCEPT_SCHEMA)
    frames["drug_ingredient"] = spark.createDataFrame(INGREDIENTS, "drug_concept_id int, ingredient_concept_id int")
    return frames


VOCAB_TABLES = ("concept_source", "maps_to", "concept_unit", "stcm", "stcm_target", "drug_ingredient")


def write_snapshot(root: Path, source: str, snapshot_id: str = "SNAP1") -> None:
    """A committed Silver snapshot naming every Silver table of the source as published (its `_lineage.json`), the
    way a passing Silver run leaves it (common/snapshot.py)."""
    silver_dir = root / "data" / "silver" / source
    tables = {}
    for lineage in sorted(silver_dir.glob("*/_lineage.json")):
        info = json.loads(lineage.read_text())
        tables[lineage.parent.name] = {"format": "parquet", "version": info["silver_run_id"],
                                       "fingerprint": info["fingerprint"], "rows": info["silver_rows"],
                                       "quarantine_rows": 0, "bronze": ["B1"], "validated_against": {},
                                       "built_by": info["silver_run_id"]}
    snapshots = silver_dir / "_snapshots"
    snapshots.mkdir(parents=True, exist_ok=True)
    (snapshots / f"{snapshot_id}.json").write_text(json.dumps(
        {"snapshot_id": snapshot_id, "source": source, "created_at": "2026-12-14T00:00:00+00:00", "tables": tables}))
    (snapshots / "_current.json").write_text(json.dumps({"snapshot_id": snapshot_id}))


def write_silver(spark, root: Path, silver: dict, **replace) -> None:
    """Silver tables (with _lineage.json) and the vocabulary snapshot; `replace` swaps in a changed table."""
    for table in SILVER_TABLES:
        df = replace.get(table, silver[table])
        path = root / "data" / "silver" / "mimic_iv_demo" / table
        df.coalesce(1).write.parquet(str(path))
        (path / "_lineage.json").write_text(json.dumps(
            {"silver_run_id": "S1", "silver_rows": df.count(), "fingerprint": f"fp-{table}"}))
    write_snapshot(root, "mimic_iv_demo")
    vocab = root / "data" / "silver" / "vocab"
    for table in VOCAB_TABLES:
        silver[table].coalesce(1).write.parquet(str(vocab / table))
    (vocab / "_snapshot.json").write_text(json.dumps({"run_id": "V1", "versions": {"None": "v5.0 TEST"},
                                                      "stcm_sha256": "f" * 64}))


def prepare_repo(spark, root: Path, silver: dict, monkeypatch) -> Path:
    """A temporary repository with the real specs, matching rule and CDM DDL, and the fixture's Silver + vocabulary
    (OMOP_REPO_ROOT points at it until the monkeypatch is undone)."""
    for rel in ("config/mappings/mimic_iv_demo", "config/mappings/coverage.yaml",
                "sql/ddl/postgresql/rendered/cdm_mimic/01_tables.sql"):
        src, dst = repo_root() / rel, root / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        (shutil.copytree if src.is_dir() else shutil.copy)(src, dst)
    (root / ".git").mkdir()
    (root / ".git" / "HEAD").write_text("0123456789abcdef0123456789abcdef01234567\n")
    monkeypatch.setenv("OMOP_REPO_ROOT", str(root))
    cdm_ddl.tables.cache_clear()
    write_silver(spark, root, silver)
    return root
