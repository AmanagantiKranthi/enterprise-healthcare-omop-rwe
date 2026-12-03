"""Shared fixtures for the OMOP tests: a tiny typed Silver + vocabulary snapshot (no real patient data)."""

from __future__ import annotations

from datetime import date

import pytest
from omop_fixture import ADMISSIONS, CONCEPTS, DIAGNOSES, MAPS_TO, PATIENTS, prepare_repo, write_silver
from pyspark.sql import functions as F

from omop_lakehouse.omop import cdm_ddl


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


@pytest.fixture
def omop_repo(spark, tmp_path, monkeypatch, silver):
    yield prepare_repo(spark, tmp_path, silver, monkeypatch)
    cdm_ddl.tables.cache_clear()


@pytest.fixture(name="write_silver")
def write_silver_fixture():
    """Writes Silver tables (with _lineage.json) and a vocabulary snapshot into a temporary repository."""
    return write_silver
