"""scripts/usagi_record.py on small Usagi save files: the gate rules and a record without frequencies."""

from __future__ import annotations

import csv
import importlib.util

import pytest

from omop_lakehouse.common.paths import repo_root

HEADER = ["sourceCode", "sourceName", "sourceFrequency", "sourceAutoAssignedConceptIds",
          "ADD_INFO:source_vocabulary_id", "matchScore", "mappingStatus", "equivalence", "statusSetBy", "statusSetOn",
          "conceptId", "conceptName", "domainId", "mappingType", "comment", "createdBy", "createdOn",
          "assignedReviewer"]


def line(code, status="APPROVED", equivalence="UNMATCHED", concept="0", comment="no equivalent concept"):
    return [code, f"name of {code}", "7", "", "ICD10CM", "0.5", status, equivalence, "reviewer", "1796300991144",
            concept, "Unmapped" if concept == "0" else "Some concept", "", "MAPS_TO", comment, "", "0", ""]


@pytest.fixture
def usagi(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("usagi_record", repo_root() / "scripts" / "usagi_record.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    root = tmp_path
    (root / "mappings" / "usagi").mkdir(parents=True)
    (root / "config" / "tools").mkdir(parents=True)
    (root / "config" / "tools" / "tools.yaml").write_text(
        "tools:\n  usagi: {version: v1.4.3, sha256: " + "a" * 64 + ", extract_to: tools/Usagi_v1.4.3}\n")
    monkeypatch.setattr(module, "REPO_ROOT", root)

    def write(lines):
        with (root / "mappings" / "usagi" / "src_dx_usagi.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(HEADER)
            writer.writerows(lines)
    return module, write, root


def test_finished_review_passes_and_drops_frequencies(usagi):
    module, write, root = usagi
    write([line("Y92230"), line("E119", equivalence="EQUAL", concept="201826", comment="")])
    assert module.main(["--source", "src", "--entry", "dx"]) == 0
    record = (root / "config" / "mappings" / "src" / "usagi_dx.csv").read_text(encoding="utf-8")
    assert record.splitlines()[0] == ",".join(module.COLUMNS)
    assert "E119" in record and "201826" in record and "2026-" in record
    assert ",7," not in record                                   # the frequency column is not copied
    evidence = (root / "docs" / "evidence" / "usagi_review_src_dx.md").read_text(encoding="utf-8")
    assert "**PASS**" in evidence and "| Source codes / lines | 2 / 2 |" in evidence


@pytest.mark.parametrize(("bad", "message"), [
    (line("A1", status="UNCHECKED"), "review not finished"),
    (line("A1", equivalence="NARROWER", concept="123"), "approved as NARROWER"),
    (line("A1", equivalence="EQUAL"), "must be UNMATCHED"),
    (line("A1", comment=""), "must be UNMATCHED with a comment"),
])
def test_gate_rejects_unfinished_or_unsafe_decisions(usagi, capsys, bad, message):
    module, write, _ = usagi
    write([line("Y92230"), bad])
    assert module.main(["--source", "src", "--entry", "dx"]) == 1
    assert message in capsys.readouterr().out
