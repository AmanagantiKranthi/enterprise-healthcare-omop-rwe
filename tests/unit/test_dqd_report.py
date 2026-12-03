"""Evidence for DQD and Achilles from synthetic tool output: statuses, small-count masking, errors, verdict."""

from __future__ import annotations

import json

import pytest

from omop_lakehouse.quality import dqd_report

CHECKS = [
    {"checkName": "isPrimaryKey", "checkLevel": "FIELD", "cdmTableName": "PERSON", "cdmFieldName": "PERSON_ID",
     "category": "Conformance", "subcategory": "Relational", "numViolatedRows": 0, "pctViolatedRows": 0,
     "failed": 0, "passed": 1, "isError": 0, "notApplicable": 0, "thresholdValue": 0},
    {"checkName": "plausibleTemporalAfter", "checkLevel": "FIELD", "cdmTableName": "PERSON",
     "cdmFieldName": "BIRTH_DATETIME", "category": "Plausibility", "subcategory": "Temporal", "numViolatedRows": 3,
     "pctViolatedRows": 0.03, "failed": 1, "passed": 0, "isError": 0, "notApplicable": 0, "thresholdValue": 1},
    {"checkName": "standardConceptRecordCompleteness", "checkLevel": "FIELD", "cdmTableName": "CONDITION_OCCURRENCE",
     "cdmFieldName": "CONDITION_CONCEPT_ID", "category": "Completeness", "subcategory": None, "numViolatedRows": 120,
     "pctViolatedRows": 0.0303, "failed": 1, "passed": 0, "isError": 0, "notApplicable": 0, "thresholdValue": 5},
    {"checkName": "measureValueCompleteness", "checkLevel": "FIELD", "cdmTableName": "DEATH",
     "cdmFieldName": "DEATH_DATE", "category": "Completeness", "numViolatedRows": 0, "failed": 0, "passed": 0,
     "isError": 0, "notApplicable": 1, "thresholdValue": 0},
]
RUN = {"versions": {"DataQualityDashboard": "2.8.9", "DatabaseConnector": "8.0.0"}, "r": "R version 4.6.1",
       "started_at": "2026-12-03T09:00:00Z", "seconds": 60, "cdm_schema": "cdm_mimic", "vocab_schema": "vocab",
       "results_schema": "results"}
ACHILLES = {"versions": {"Achilles": "1.7.2"}, "analyses": 120, "result_rows": 3000, "dist_rows": 400,
            "results_schema": "results", "small_cell_count": 5, "rows_below_small_cell_count": 0,
            "error_reports": {"expected": ["errorReportSql.txt"], "unexpected": []},
            "seconds": 30}
OVERVIEW = {"countTotal": [4], "countPassed": [2], "countOverallFailed": [2], "countThresholdFailed": [2],
            "countErrorFailed": [0], "percentPassed": [50.0]}       # DQD writes one-element lists


def test_report_lists_failures_with_small_counts_masked():
    verdict, text = dqd_report.report("cdm_mimic", {"CheckResults": CHECKS, "Overview": OVERVIEW}, RUN, ACHILLES)
    assert verdict == "RAN"
    assert "| Completeness | 0 | 1 | 1 | 0 |" in text and "| **Total** | 1 | 2 | 1 | 0 |" in text
    assert "| PERSON.BIRTH_DATETIME | - | <5 | - | 1 |" in text           # 3 rows: count and percentage hidden
    assert "| CONDITION_OCCURRENCE.CONDITION_CONCEPT_ID | - | 120 | 3.03% | 5 |" in text
    assert "## Failed checks (2)" in text and "1.7.2: 120 analyses" in text
    assert "4 checks: 2 passed, 2 failed (2 over threshold, 0 errors); 50.0% passed" in text
    assert "unexpected error reports 0 (expected 1" in text


def test_unexpected_achilles_error_report_needs_attention():
    achilles = dict(ACHILLES, error_reports={"expected": [], "unexpected": ["errorReportSql.txt"]})
    verdict, _ = dqd_report.report("cdm_mimic", {"CheckResults": CHECKS, "Overview": OVERVIEW}, RUN, achilles)
    assert verdict == "ATTENTION"


def test_errors_and_missing_achilles_need_attention():
    error = dict(CHECKS[0], isError=1, error="ERROR: relation \"x\" does not exist\nSQL: SELECT ...")
    verdict, text = dqd_report.report("cdm_mimic", {"CheckResults": [error], "Overview": OVERVIEW}, RUN, None)
    assert verdict == "ATTENTION"
    assert "## Checks that ended with an error (1)" in text and 'relation "x" does not exist' in text
    assert "SQL: SELECT" not in text


@pytest.mark.parametrize(("value", "shown"), [(None, "-"), (0, "0"), (1, "<5"), (4, "<5"), (5, "5"), (12345, "12,345")])
def test_masked(value, shown):
    assert dqd_report.masked(value) == shown


def test_main_writes_evidence(tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    base = tmp_path / "data" / "quality" / "cdm_mimic"
    (base / "dqd").mkdir(parents=True)
    (base / "achilles").mkdir(parents=True)
    (base / "dqd" / "dqd_results.json").write_text(json.dumps({"CheckResults": CHECKS, "Overview": OVERVIEW}))
    (base / "dqd" / "run_summary.json").write_text(json.dumps(RUN))
    (base / "achilles" / "summary.json").write_text(json.dumps(ACHILLES))
    assert dqd_report.main(["--cdm", "cdm_mimic"]) == 0
    assert "**RAN**" in (tmp_path / "docs" / "evidence" / "dqd_cdm_mimic.md").read_text(encoding="utf-8")
