"""The tiny OMOP fixture (synthetic, no real patient data): rows, and helpers that lay out a temporary repository.
Shared by conftest and the tests."""

from __future__ import annotations

import json
import shutil
from datetime import date
from pathlib import Path

from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.omop import cdm_ddl

SILVER_TABLES = ("patients", "admissions", "diagnoses_icd")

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


def write_silver(spark, root: Path, silver: dict, admissions=None) -> None:
    for table in SILVER_TABLES:
        df = admissions if (table == "admissions" and admissions is not None) else silver[table]
        path = root / "data" / "silver" / "mimic_iv_demo" / table
        df.coalesce(1).write.parquet(str(path))
        (path / "_lineage.json").write_text(json.dumps(
            {"silver_run_id": "S1", "silver_rows": df.count(), "fingerprint": f"fp-{table}"}))
    vocab = root / "data" / "silver" / "vocab"
    silver["concept_source"].coalesce(1).write.parquet(str(vocab / "concept_source"))
    silver["maps_to"].coalesce(1).write.parquet(str(vocab / "maps_to"))
    (vocab / "_snapshot.json").write_text(json.dumps({"run_id": "V1", "versions": {"None": "v5.0 TEST"}}))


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
