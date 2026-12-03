"""scripts/custom_mappings.py with the vocabulary lookups stubbed: pins, remapping, reviewed exclusions, domain gate."""

from __future__ import annotations

import csv
import hashlib
import importlib.util

import pytest
import yaml

from omop_lakehouse.common.paths import repo_root

HEADER = ["concept_name", "source_concept_id", "source_vocabulary_id", "source_domain_id", "source_concept_class_id",
          "standard_concept", "concept_code", "valid_start_date", "valid_end_date", "invalid_reason",
          "target_concept_id", "relationship_id", "reverese_relationship_id", "relationship_valid_start_date",
          "relationship_end_date", "invalid_reason_cr"]
# concept_id -> (domain, vocabulary, standard, invalid_reason)
VOCAB = {10: ("Unit", "UCUM", "S", ""), 11: ("Meas Value", "SNOMED", "S", ""), 20: ("Drug", "RxNorm", "S", ""),
         21: ("Drug", "RxNorm", "", "U"), 22: ("Drug", "RxNorm", "S", ""), 23: ("Device", "HCPCS", "S", "")}
MAPS_TO = {21: [22]}
UNITS = [("mg/dL", 10), ("None", 11)]
DRUGS = [("metformin 500mg", 20), ("old drug", 21), ("gone drug", 99), ("Fat Emulsion 20% 1 Syringe", 23)]


def write_csv(path, rows, vocabulary):
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(HEADER)
        for code, target in rows:
            writer.writerow([code, "2000000001", vocabulary, "x", "x", "", code, "1970-01-01", "2099-12-31", "",
                             str(target), "Maps to", "Mapped from", "1970-01-01", "2099-12-31", ""])


@pytest.fixture
def cm(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("custom_mappings", repo_root() / "scripts" / "custom_mappings.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    folder = tmp_path / "gcpt"
    folder.mkdir()
    write_csv(folder / "units.csv", UNITS, "mimiciv_meas_unit")
    write_csv(folder / "drugs.csv", DRUGS, "mimiciv_drug_ndc")
    pin = {n: hashlib.sha256((folder / n).read_bytes()).hexdigest() for n in ("units.csv", "drugs.csv")}
    config = {"sources": {"src": {
        "folder": "gcpt", "output": "out/stcm.csv",
        "origin": {"repository": "https://example.org/repo", "commit": "a" * 40, "folder": "f", "license": "MIT"},
        "files": [{"file": "units.csv", "sha256": pin["units.csv"], "role": "value", "domains": ["Unit"],
                   "exclude": [{"source_code": "None", "target_concept_id": 11, "reason": "not a unit"}]},
                  {"file": "drugs.csv", "sha256": pin["drugs.csv"], "role": "target", "domains": ["Drug"],
                   "exclude": [{"source_code": "Fat Emulsion 20% 1 Syringe", "target_concept_id": 23,
                                "reason": "device target"}]}]}}}
    (tmp_path / "custom_mappings.yaml").write_text(yaml.safe_dump(config), encoding="utf-8")
    monkeypatch.setattr(module, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(module, "CONFIG", tmp_path / "custom_mappings.yaml")
    keys = ("domain", "vocabulary", "standard", "invalid")
    monkeypatch.setattr(module, "concepts", lambda ids: {
        i: dict(zip(keys, VOCAB[i], strict=True)) for i in ids if i in VOCAB})
    monkeypatch.setattr(module, "maps_to", lambda ids: {i: MAPS_TO[i] for i in ids if i in MAPS_TO})
    monkeypatch.setattr(module._pg, "query", lambda sql: [("v5.0 TEST",)])
    return module, tmp_path, config


def stcm(root):
    with (root / "out" / "stcm.csv").open(encoding="utf-8", newline="") as handle:
        return [(r["source_vocabulary_id"], r["source_code"], r["target_concept_id"], r["target_vocabulary_id"])
                for r in csv.DictReader(handle)]


def test_remap_drop_and_reviewed_exclusions(cm):
    module, root, _ = cm
    assert module.main(["--source", "src"]) == 0
    assert stcm(root) == [("mimiciv_drug_ndc", "metformin 500mg", "20", "RxNorm"),
                          ("mimiciv_drug_ndc", "old drug", "22", "RxNorm"),   # invalid target -> its valid 'Maps to'
                          ("mimiciv_meas_unit", "mg/dL", "10", "UCUM")]       # excluded and dropped rows are absent
    text = (root / "docs" / "evidence" / "custom_mappings_src.md").read_text(encoding="utf-8")
    assert "**PASS**" in text and "| dropped: not in vocabulary | 1 |" in text
    assert "| `units.csv` | None | 11 | not a unit |" in text and "device target" in text


def test_target_outside_the_domains_fails_and_publishes_nothing(cm):
    module, root, config = cm
    config["sources"]["src"]["files"][1]["exclude"] = []
    (root / "custom_mappings.yaml").write_text(yaml.safe_dump(config), encoding="utf-8")
    assert module.main(["--source", "src"]) == 1
    assert not (root / "out" / "stcm.csv").exists()
    text = (root / "docs" / "evidence" / "custom_mappings_src.md").read_text(encoding="utf-8")
    assert "**FAIL**" in text and "domain: drugs.csv Fat Emulsion 20% 1 Syringe → 23 (Device)" in text


def test_stale_exclusion_or_changed_file_fails(cm):
    module, root, config = cm
    config["sources"]["src"]["files"][0]["exclude"][0]["target_concept_id"] = 12
    (root / "custom_mappings.yaml").write_text(yaml.safe_dump(config), encoding="utf-8")
    assert module.main(["--source", "src"]) == 1
    assert "exclusion: units.csv: None → 12 matches no row" in \
        (root / "docs" / "evidence" / "custom_mappings_src.md").read_text(encoding="utf-8")
    config["sources"]["src"]["files"][0]["exclude"][0]["target_concept_id"] = 11
    (root / "custom_mappings.yaml").write_text(yaml.safe_dump(config), encoding="utf-8")
    with (root / "gcpt" / "units.csv").open("a", encoding="utf-8") as handle:
        handle.write("extra,1,mimiciv_meas_unit,x,x,,extra,1970-01-01,2099-12-31,,10,Maps to,Mapped from,,,\n")
    assert module.main(["--source", "src"]) == 1
    assert "- pin: units.csv" in (root / "docs" / "evidence" / "custom_mappings_src.md").read_text(encoding="utf-8")
