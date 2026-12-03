"""Shared fixtures for the OMOP tests: a tiny typed Silver + vocabulary snapshot (no real patient data)."""

from __future__ import annotations

from datetime import date

import pytest
from pyspark.sql import functions as F

PATIENTS = [(1, "F", 60, 2150, "2150 - 2152", None), (2, "M", 91, 2160, "2158 - 2160", date(2160, 6, 3)),
            (3, "F", 40, 2170, "2170 - 2172", None)]
ADMISSIONS = [  # subject, hadm, admit, disch, edreg, type, admission_location, discharge_location, race
    (1, 10, "2150-01-05 10:00:00", "2150-01-08 12:00:00", "2150-01-05 08:00:00", "EW EMER.", "EMERGENCY ROOM",
     "HOME", "WHITE"),
    (1, 11, "2150-03-01 09:00:00", "2150-03-02 09:00:00", None, "ELECTIVE", "PHYSICIAN REFERRAL", None,
     "BLACK/AFRICAN AMERICAN"),
    (2, 20, "2160-06-01 10:00:00", "2160-06-03 10:00:00", "2160-06-01 11:00:00", "URGENT", "WALK-IN/SELF REFERRAL",
     "DIED", "HISPANIC/LATINO - PUERTO RICAN"),
]
DIAGNOSES = [(1, 10, 1, "A000", 10), (1, 10, 2, "Z9981", 10), (1, 11, 1, "25000", 9), (1, 11, 2, "78650", 9),
             (2, 20, 1, "XYZ", 10), (2, 20, 2, "0019", 9)]
CONCEPTS = [(100, "ICD10CM", "A00.0"), (101, "ICD10CM", "Z99.81"), (103, "ICD9CM", "250.00"),
            (104, "ICD9CM", "001.9"), (105, "ICD9CM", "786.50")]
MAPS_TO = [  # source, target, target domain, target standard
    (100, 900, "Condition", "S"), (101, 901, "Observation", "S"), (103, 902, "Condition", "S"),
    (103, 903, "Condition", "S"), (104, 906, "Condition", None), (105, 904, "Condition", "S"),
    (105, 905, "Observation", "S")]


@pytest.fixture(scope="session")
def silver(spark):
    patients = spark.createDataFrame(PATIENTS, "subject_id int, gender string, anchor_age smallint, "
                                     "anchor_year smallint, anchor_year_group string, dod date")
    raw = spark.createDataFrame(ADMISSIONS, "subject_id int, hadm_id int, admittime string, dischtime string, "
                                "edregtime string, admission_type string, admission_location string, "
                                "discharge_location string, race string")
    admissions = raw.select("subject_id", "hadm_id", *[F.to_timestamp(c).alias(c)
                                                       for c in ("admittime", "dischtime", "edregtime")],
                            "admission_type", "admission_location", "discharge_location", "race")
    diagnoses = spark.createDataFrame(DIAGNOSES, "subject_id int, hadm_id int, seq_num int, icd_code string, "
                                      "icd_version smallint")
    concept_source = spark.createDataFrame(
        [(i, f"name {i}", "Condition", v, "class", None, code, date(2000, 1, 1), date(2099, 12, 31), None)
         for i, v, code in CONCEPTS],
        "concept_id int, concept_name string, domain_id string, vocabulary_id string, concept_class_id string, "
        "standard_concept string, concept_code string, valid_start_date date, valid_end_date date, "
        "invalid_reason string")
    maps_to = spark.createDataFrame(
        [(a, b, "Maps to", date(2000, 1, 1), date(2099, 12, 31), None, d, "SNOMED", "Clinical Finding", s, None)
         for a, b, d, s in MAPS_TO],
        "concept_id_1 int, concept_id_2 int, relationship_id string, valid_start_date date, valid_end_date date, "
        "invalid_reason string, target_domain_id string, target_vocabulary_id string, "
        "target_concept_class_id string, target_standard_concept string, target_invalid_reason string")
    return {"patients": patients, "admissions": admissions, "diagnoses_icd": diagnoses,
            "concept_source": concept_source, "maps_to": maps_to}
