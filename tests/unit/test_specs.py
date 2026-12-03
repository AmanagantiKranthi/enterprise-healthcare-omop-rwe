"""Spec loading: status gate, lookup checks, constants."""

from __future__ import annotations

import pytest

from omop_lakehouse.common.specs import SpecError, check_lookup, constant_concept, load_spec


@pytest.mark.parametrize("table", ["person", "visit_occurrence", "condition_occurrence", "observation_period",
                                   "cdm_source"])
def test_mimic_specs_are_reviewed_and_implemented(table):
    spec = load_spec("mimic_iv_demo", table)
    assert spec["status"] == "implemented"
    assert spec["version"] == "1.0.0" and spec["review"]["reviewed_by"] == "project owner"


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
