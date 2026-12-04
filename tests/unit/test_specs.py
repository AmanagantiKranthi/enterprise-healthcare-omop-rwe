"""Spec loading: status gate, lookup checks, constants."""

from __future__ import annotations

import pytest

from omop_lakehouse.common.specs import SpecError, check_lookup, constant_concept, load_spec


@pytest.mark.parametrize(("table", "version"), [("person", "1.0.0"), ("visit_occurrence", "1.0.0"),
                                              ("condition_occurrence", "1.0.1"), ("cdm_source", "1.0.0")])
def test_week3_specs_are_reviewed_and_tested(table, version):
    spec = load_spec("mimic_iv_demo", table)
    assert spec["status"] == "tested"
    assert spec["version"] == version and spec["review"]["reviewed_by"] == "project owner"


@pytest.mark.parametrize("table", ["observation_period", "procedure_occurrence", "measurement", "observation",
                                   "drug_exposure", "death", "condition_era", "drug_era"])
def test_week4_specs_are_reviewed_under_the_delegation(table):
    spec = load_spec("mimic_iv_demo", table)
    assert spec["status"] == "tested" and spec["tested"]["commit"] == "bec507c"
    assert spec["review"]["reviewed_by"].startswith("mentor, under the project owner's delegation")
    decided = {d["id"] for d in spec.get("decisions", [])}
    assert set(spec["review"]["approved_decisions"]) <= decided | {"O-1", "O-2", "O-3"}


def test_draft_spec_is_refused(tmp_path, monkeypatch):
    folder = tmp_path / "config" / "mappings" / "src"
    folder.mkdir(parents=True)
    (folder / "t.yaml").write_text("spec: t\nstatus: draft\nfields: {}\n", encoding="utf-8")
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    with pytest.raises(SpecError, match="draft"):
        load_spec("src", "t")
    assert load_spec("src", "t", require_status=("draft",))["spec"] == "t"


@pytest.mark.parametrize("lookup", [
    {"match": "regex"},
    {"values": [{"source_value": "A", "concept_id": "8532"}]},
    {"values": [{"concept_id": 1}]},
    {"default": {"concept_id": None}},
    {"otherwise": 5},
])
def test_bad_lookups_are_refused(lookup):
    with pytest.raises(SpecError):
        check_lookup("x", lookup)


def test_constant_concept():
    spec = load_spec("mimic_iv_demo", "condition_occurrence")
    assert constant_concept(spec, "condition_type_concept_id") == 32821
    with pytest.raises(SpecError):
        constant_concept(spec, "person_id")
