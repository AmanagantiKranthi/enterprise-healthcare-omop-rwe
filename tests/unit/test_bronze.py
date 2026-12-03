"""Bronze ingestion on a small synthetic landing folder: exact text values, ingestion columns, chain-of-custody checks,
idempotent reruns, forced re-ingestion and schema-change notes."""

from __future__ import annotations

import gzip
import hashlib
import json
import shutil
from pathlib import Path

import pytest

from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.ingestion import bronze

ADMISSIONS = (
    'subject_id,hadm_id,admission_location,race\r\n'
    '1,100,"TRANSFER FROM HOSPITAL, OTHER","WHITE"\r\n'
    '2,200,,"He said ""hi"""\r\n'
    '3,300,"line one\nline two",ASIAN\r\n'
)
PATIENTS = "subject_id,gender\n1,F\n2,M\n"
CONFIG = """
sources:
  demo:
    landing: data/landing/demo
    manifest: data/landing/_manifests/demo.json
    rowcounts: data/landing/_manifests/demo.rowcounts.json
    csv: {header: true, multiLine: true, quote: '"', escape: '"', encoding: UTF-8, mode: FAILFAST}
    files:
      - {glob: "hosp/*.csv.gz", table: "{stem}"}
"""


def write_gz(path: Path, text: str) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wb") as handle:
        handle.write(text.encode("utf-8"))
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def repo(tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    (tmp_path / "config" / "lakehouse").mkdir(parents=True)
    (tmp_path / "config" / "lakehouse" / "bronze.yaml").write_text(CONFIG, encoding="utf-8")
    landing = tmp_path / "data" / "landing" / "demo"
    files = {"hosp/admissions.csv.gz": (ADMISSIONS, 3), "hosp/patients.csv.gz": (PATIENTS, 2)}
    manifest, rowcounts = [], []
    for rel, (text, rows) in files.items():
        manifest.append({"path": rel, "sha256": write_gz(landing / rel, text)})
        rowcounts.append({"container": "", "file": rel, "rows": rows})
    manifests = tmp_path / "data" / "landing" / "_manifests"
    manifests.mkdir(parents=True)
    (manifests / "demo.json").write_text(json.dumps({"files": manifest}))
    (manifests / "demo.rowcounts.json").write_text(json.dumps({"tables": rowcounts}))
    return tmp_path


def run(spark, repo, **kwargs):
    ctx = RunContext("bronze_demo", log_dir=repo / "data" / "_runs")
    results, ctx = bronze.run_bronze(spark, "demo", run=ctx, **kwargs)
    ctx.finish()
    return {r["table"]: r for r in results}, ctx


def test_ingest_keeps_text_exactly(spark, repo):
    results, ctx = run(spark, repo)
    assert {t: r["status"] for t, r in results.items()} == {"admissions": "ingested", "patients": "ingested"}
    path = repo / "data" / "bronze" / "demo" / "admissions"
    df = spark.read.parquet(str(path))
    data_columns = ["subject_id", "hadm_id", "admission_location", "race"]
    assert all(dict(df.dtypes)[c] == "string" for c in data_columns)
    rows = {r["subject_id"]: r for r in df.collect()}
    assert rows["1"]["admission_location"] == "TRANSFER FROM HOSPITAL, OTHER"
    assert rows["2"]["race"] == 'He said "hi"'
    assert rows["2"]["admission_location"] is None
    assert rows["3"]["admission_location"] == "line one\nline two"
    assert {r["_run_id"] for r in rows.values()} == {ctx.run_id}
    assert {r["_source_file"] for r in rows.values()} == {"hosp/admissions.csv.gz"}
    assert len({r["_source_sha256"] for r in rows.values()}) == 1
    ledger = bronze.read_ledger("demo")
    assert [e["table"] for e in ledger] == ["admissions", "patients"]


def test_rerun_is_a_no_op_and_force_adds_a_batch(spark, repo):
    run(spark, repo)
    again, _ = run(spark, repo)
    assert {r["status"] for r in again.values()} == {"skipped"}
    assert len(list((repo / "data" / "bronze" / "demo" / "patients").glob("_run_id=*"))) == 1
    forced, ctx = run(spark, repo, tables=["patients"], force=True)
    assert forced["patients"]["status"] == "ingested"
    assert len(list((repo / "data" / "bronze" / "demo" / "patients").glob("_run_id=*"))) == 2


def test_sha_mismatch_fails_without_writing(spark, repo):
    write_gz(repo / "data" / "landing" / "demo" / "hosp" / "patients.csv.gz", PATIENTS + "3,F\n")
    results, _ = run(spark, repo)
    assert results["patients"]["status"] == "FAIL"
    assert results["patients"]["sha_check"] == "MISMATCH"
    assert not (repo / "data" / "bronze" / "demo" / "patients").exists()
    assert [e["table"] for e in bronze.read_ledger("demo")] == ["admissions"]


def test_row_count_mismatch_removes_the_batch(spark, repo):
    counts = repo / "data" / "landing" / "_manifests" / "demo.rowcounts.json"
    doc = json.loads(counts.read_text())
    doc["tables"][1]["rows"] = 99
    counts.write_text(json.dumps(doc))
    results, ctx = run(spark, repo)
    assert results["patients"]["status"] == "FAIL" and "99" in results["patients"]["note"]
    assert not (repo / "data" / "bronze" / "demo" / "patients" / f"_run_id={ctx.run_id}").exists()
    assert [e["table"] for e in bronze.read_ledger("demo")] == ["admissions"]


def test_changed_file_becomes_a_new_batch_with_schema_note(spark, repo):
    run(spark, repo)
    landing = repo / "data" / "landing" / "demo" / "hosp" / "patients.csv.gz"
    sha = write_gz(landing, "subject_id,gender,anchor_age\n1,F,52\n2,M,60\n")
    manifest = repo / "data" / "landing" / "_manifests" / "demo.json"
    doc = json.loads(manifest.read_text())
    doc["files"][1]["sha256"] = sha
    manifest.write_text(json.dumps(doc))
    results, _ = run(spark, repo, tables=["patients"])
    assert results["patients"]["status"] == "ingested"
    assert "schema differs" in results["patients"]["note"]


def test_duplicate_table_names_are_refused(spark, repo):
    shutil.copy(repo / "data" / "landing" / "demo" / "hosp" / "patients.csv.gz",
                repo / "data" / "landing" / "demo" / "hosp" / "patients.backup.csv.gz")
    with pytest.raises(bronze.BronzeError, match="same bronze table"):
        bronze.plan(bronze.load_config("demo"))


def test_evidence_counts_only(spark, repo):
    results, ctx = run(spark, repo)
    path = bronze.write_evidence("demo", bronze.load_config("demo"), ctx, list(results.values()))
    text = path.read_text()
    assert "**PASS**" in text and "| admissions |" in text
    assert "TRANSFER FROM HOSPITAL" not in text and "He said" not in text


def test_mixed_case_header_is_lower_cased_and_recorded(spark, repo):
    landing = repo / "data" / "landing" / "demo" / "hosp" / "patients.csv.gz"
    sha = write_gz(landing, "subject_id,ORIGINALAMOUNT\n1,5\n2,7\n")
    manifest = repo / "data" / "landing" / "_manifests" / "demo.json"
    doc = json.loads(manifest.read_text())
    doc["files"][1]["sha256"] = sha
    manifest.write_text(json.dumps(doc))
    results, _ = run(spark, repo)
    assert results["patients"]["status"] == "ingested"
    assert "lower-cased: ORIGINALAMOUNT" in results["patients"]["note"]
    df = spark.read.parquet(str(repo / "data" / "bronze" / "demo" / "patients"))
    assert "originalamount" in df.columns and sorted(r["originalamount"] for r in df.collect()) == ["5", "7"]
    entry = [e for e in bronze.read_ledger("demo") if e["table"] == "patients"][0]
    assert entry["renamed_columns"] == ["ORIGINALAMOUNT"]


@pytest.mark.parametrize("header", ["subject_id,bad name", "subject_id,Subject_ID"])
def test_unusable_header_fails(spark, repo, header):
    landing = repo / "data" / "landing" / "demo" / "hosp" / "patients.csv.gz"
    sha = write_gz(landing, f"{header}\n1,x\n2,y\n")
    manifest = repo / "data" / "landing" / "_manifests" / "demo.json"
    doc = json.loads(manifest.read_text())
    doc["files"][1]["sha256"] = sha
    manifest.write_text(json.dumps(doc))
    results, _ = run(spark, repo)
    assert results["patients"]["status"] == "FAIL" and "unusable column names" in results["patients"]["note"]
