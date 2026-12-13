"""scripts/validate_sources.py: FHIR NDJSON counting and the silent-zero rule, on small made-up resources
(no real patient data)."""

from __future__ import annotations

import gzip
import hashlib
import importlib.util
import json

import pytest

from omop_lakehouse.common.paths import repo_root


@pytest.fixture(scope="module")
def validate():
    spec = importlib.util.spec_from_file_location("validate_sources", repo_root() / "scripts" / "validate_sources.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def add_source(validate, tmp_path, monkeypatch):
    """Points the script at a temporary landing zone; returns a helper that writes files plus a matching manifest."""
    landing = tmp_path / "data" / "landing"
    monkeypatch.setattr(validate, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(validate, "LANDING_DIR", landing)
    monkeypatch.setattr(validate, "MANIFEST_DIR", landing / "_manifests")
    monkeypatch.setattr(validate, "EVIDENCE_PATH", tmp_path / "docs" / "evidence" / "source_row_counts.md")

    def write(source_id: str, files: dict[str, bytes]) -> None:
        records = []
        for rel, payload in files.items():
            target = landing / source_id / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(payload)
            records.append({"path": rel, "sha256": hashlib.sha256(payload).hexdigest()})
        (landing / "_manifests").mkdir(parents=True, exist_ok=True)
        manifest = {"source_id": source_id, "files": records}
        (landing / "_manifests" / f"{source_id}.json").write_text(json.dumps(manifest), encoding="utf-8")

    return write


def ndjson(*resources: dict) -> str:
    return "".join(json.dumps(resource) + "\n" for resource in resources)


def test_counts_resources_and_distinct_top_level_keys(validate, tmp_path):
    path = tmp_path / "MimicPatient.ndjson.gz"
    text = ndjson({"resourceType": "Patient", "id": "p1", "gender": "female"}, {"resourceType": "Patient", "id": "p2"})
    text += "\n" + ndjson({"resourceType": "Patient", "id": "p3", "birthDate": "2000-01-01"}) + "\n"
    with gzip.open(path, "wt", encoding="utf-8") as handle:
        handle.write(text)
    assert validate.count_ndjson(path) == (3, 4)  # blank lines skipped; resourceType, id, gender, birthDate


def test_counts_uncompressed_ndjson(validate, tmp_path):
    path = tmp_path / "MimicEncounter.ndjson"
    path.write_text(ndjson({"resourceType": "Encounter", "id": "e1"}), encoding="utf-8")
    assert validate.count_ndjson(path) == (1, 2)


@pytest.mark.parametrize(
    ("bad_line", "message"),
    [("not json", "line 2: invalid JSON"), ('{"id": "x"}', "line 2: not a FHIR resource"), ("[1, 2]", "line 2: not a")],
)
def test_bad_line_is_reported_with_its_line_number(validate, tmp_path, bad_line, message):
    path = tmp_path / "MimicCondition.ndjson"
    path.write_text(ndjson({"resourceType": "Condition", "id": "c1"}) + bad_line + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match=message):
        validate.count_ndjson(path)


def test_data_files_picks_up_ndjson_next_to_csv(validate, tmp_path):
    for name in ("a.ndjson.gz", "b.csv", "SHA256SUMS.txt", "README_DEMO.md"):
        (tmp_path / name).write_bytes(b"")
    assert [path.name for path in validate.data_files(tmp_path)] == ["a.ndjson.gz", "b.csv"]


def test_fhir_source_is_counted_and_reference_checked(validate, add_source, monkeypatch, capsys):
    pytest.importorskip("duckdb")  # main() opens a DuckDB connection; CI installs it, the Spark image does not
    monkeypatch.setitem(validate.EXPECTED_ROWS, ("fhir_toy", "", "mimicpatient.ndjson.gz"), 2)
    patients = ndjson({"resourceType": "Patient", "id": "p1"}, {"resourceType": "Patient", "id": "p2"})
    files = {"README_DEMO.md": b"toy\n", "fhir/MimicPatient.ndjson.gz": gzip.compress(patients.encode())}
    add_source("fhir_toy", files)
    assert validate.main(["--source", "fhir_toy"]) == 0
    out = capsys.readouterr().out
    assert "OK       fhir_toy" in out
    assert "PASS fhir/MimicPatient.ndjson.gz rows=2 expected=2" in out


def test_source_without_data_files_is_a_problem(validate, add_source, capsys):
    pytest.importorskip("duckdb")
    add_source("docs_only", {"README_DEMO.md": b"no data here\n"})
    assert validate.main(["--source", "docs_only"]) == 1
    assert "PROBLEM  docs_only" in capsys.readouterr().out
