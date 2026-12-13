"""Spec loading: status gate, lookup checks, constants."""

from __future__ import annotations

import pytest
import yaml

from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.specs import SpecError, check_lookup, constant_concept, load_spec


@pytest.mark.parametrize(("table", "version"), [("person", "1.0.0"), ("visit_occurrence", "1.0.0"),
                                              ("condition_occurrence", "1.0.1"), ("cdm_source", "1.0.0")])
def test_week3_specs_are_reviewed_and_tested(table, version):
    spec = load_spec("mimic_iv_demo", table)
    assert spec["status"] == "tested"
    assert spec["version"] == version and spec["review"]["reviewed_by"] == "project owner"


@pytest.mark.parametrize("table", ["observation_period", "procedure_occurrence", "measurement", "observation",
                                   "drug_exposure", "death", "condition_era", "drug_era"])
def test_week4_specs_record_ai_review_and_owner_approval(table):
    spec = load_spec("mimic_iv_demo", table)
    assert spec["status"] == "tested" and spec["tested"]["commit"] == "bec507c"
    assert spec["review"]["reviewed_by"] == "Claude (AI assistant)"
    assert spec["review"]["approved_by"].startswith("project owner, blanket approval of 2026-12-03")
    decided = {d["id"] for d in spec.get("decisions", [])}
    assert set(spec["review"]["approved_decisions"]) <= decided | {"O-1", "O-2", "O-3"}


def test_every_spec_names_its_reviewer_and_approver():
    """docs/project_roles.md: a spec reviewed by the AI assistant must also name the owner's approval."""
    specs = [(path, yaml.safe_load(path.read_text(encoding="utf-8")))
             for path in sorted((repo_root() / "config" / "mappings").glob("*/*.yaml"))]
    specs = [(path, spec) for path, spec in specs if isinstance(spec, dict) and "spec" in spec]
    assert len(specs) >= 40
    for path, spec in specs:
        review = spec["review"]
        assert review["reviewed_by"] in {"project owner", "Claude (AI assistant)"}, path.name
        if review["reviewed_by"] == "Claude (AI assistant)":
            assert review["approved_by"].startswith("project owner"), path.name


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
