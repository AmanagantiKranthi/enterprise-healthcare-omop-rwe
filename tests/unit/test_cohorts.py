"""scripts/cohorts.py: the committed cohort definitions, their SQL checks and the small-count masking."""

from __future__ import annotations

import importlib.util
import json

import pytest

from omop_lakehouse.common.paths import repo_root


@pytest.fixture(scope="module")
def cohorts():
    spec = importlib.util.spec_from_file_location("cohorts", repo_root() / "scripts" / "cohorts.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_masking(cohorts):
    assert [cohorts.masked(n) for n in (None, 0, 1, 4, 5, 1234)] == ["-", "0", "<5", "<5", "5", "1,234"]


def test_percent_is_suppressed_with_small_counts(cohorts):
    assert cohorts.percent(3, "6.82%") == "suppressed"
    assert cohorts.percent(0, "0.00%") == "0.00%"
    assert cohorts.percent(44, "100.00%") == "100.00%"
    assert cohorts.percent(None, None) == "-"


def test_base_count_is_hidden_when_a_rule_removes_few_events(cohorts):
    assert cohorts.base_hidden(30, [29, 29])  # 1 event removed would be revealed
    assert not cohorts.base_hidden(30, [30, 30])
    assert not cohorts.base_hidden(30, [20, 20])
    assert not cohorts.base_hidden(None, [None])


def test_webapi_description_carries_the_config_digest(cohorts):
    d = cohorts.definitions()["t2dm"]
    assert len(d["source_digest"]) == 64
    text = cohorts.webapi_description("t2dm", d)
    assert text.startswith(d["description"])
    assert text.endswith(f"config/cohorts/t2dm.json (sha256 {d['source_digest'][:16]}).")


def test_every_definition_has_a_check_and_the_same_concepts(cohorts):
    definitions = cohorts.definitions()
    assert "t2dm" in definitions
    for key, d in definitions.items():
        assert {"name", "description", "expressionType", "expression"} <= set(d)
        check = (repo_root() / "sql" / "cohorts" / f"{key}_check.sql").read_text(encoding="utf-8")
        concepts = {item["concept"]["CONCEPT_ID"] for cs in d["expression"]["ConceptSets"]
                    for item in cs["expression"]["items"]}
        for concept_id in concepts:
            assert f"ancestor_concept_id = {concept_id}" in check, (key, concept_id)
        assert ";" not in check  # embedded in a WITH clause by the check step


def test_t2dm_definition_shape():
    d = json.loads((repo_root() / "config" / "cohorts" / "t2dm.json").read_text(encoding="utf-8"))
    expression = d["expression"]
    assert expression["PrimaryCriteria"]["CriteriaList"] == [{"ConditionOccurrence": {"CodesetId": 0, "First": True}}]
    rule = expression["InclusionRules"][0]["expression"]["CriteriaList"][0]
    assert rule["Criteria"]["ConditionOccurrence"]["CodesetId"] == 1
    assert rule["Occurrence"] == {"Type": 0, "Count": 0, "IsDistinct": False}  # exactly 0 = none
    assert rule["StartWindow"]["End"] == {"Days": 0, "Coeff": 1}  # up to the index date
    assert "EndStrategy" not in expression  # exit = end of the observation period


def test_check_sql_runs_on_each_source(cohorts):
    mimic, synpuf = cohorts.check_sql("t2dm", "MIMIC"), cohorts.check_sql("t2dm", "SYNPUF")
    assert "cdm_mimic.condition_occurrence" in mimic and "cdm_synpuf." not in mimic
    assert "cdm_synpuf.observation_period" in synpuf and "cdm_mimic." not in synpuf
    assert "@cdm" not in mimic + synpuf
    assert set(cohorts.CAVEATS) == set(cohorts.SOURCES)


def test_upsert_finds_a_definition_under_a_previous_name(cohorts, monkeypatch):
    ids = {"T2DM (MIMIC-IV Demo)": 2}
    monkeypatch.setattr(cohorts, "definition_id", ids.get)
    assert cohorts.existing_id({"name": "T2DM", "previous_names": ["T2DM (MIMIC-IV Demo)"]}) == (2, True)
    ids["T2DM"] = 2
    assert cohorts.existing_id({"name": "T2DM", "previous_names": ["T2DM (MIMIC-IV Demo)"]}) == (2, False)
    assert cohorts.existing_id({"name": "new"}) == (None, False)
