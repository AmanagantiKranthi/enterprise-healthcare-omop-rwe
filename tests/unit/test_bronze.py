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


ARCHIVE_CONFIG = """
sources:
  claims:
    landing: data/landing/claims
    manifest: data/landing/_manifests/claims.json
    rowcounts: data/landing/_manifests/claims.rowcounts.json
    csv: {header: true, multiLine: false, quote: '"', escape: '"', encoding: UTF-8, mode: FAILFAST}
    files:
      - {archive: Bene_Sample_1.zip, table: beneficiary}
      - {path: DE_0/Claims_Sample_0.csv, table: claims}
"""
BENE = '"DESYNPUF_ID","BENE_BIRTH_DT"\n00013D2EFD8E45D1,19230501\n00016F745862898F,19430101\n'
CLAIMS = '"DESYNPUF_ID","CLM_ID","ICD9_DGNS_CD_1"\n00013D2EFD8E45D1,1,0416\n'


@pytest.fixture
def claims_repo(tmp_path, monkeypatch):
    """A zip holding one CSV (Week 1 counts it under the zip's stem) and a plain CSV given by path."""
    import zipfile

    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    (tmp_path / "config" / "lakehouse").mkdir(parents=True)
    (tmp_path / "config" / "lakehouse" / "bronze.yaml").write_text(ARCHIVE_CONFIG, encoding="utf-8")
    landing = tmp_path / "data" / "landing" / "claims"
    (landing / "DE_0").mkdir(parents=True)
    with zipfile.ZipFile(landing / "Bene_Sample_1.zip", "w") as zf:
        zf.writestr("Bene_Sample_1.csv", BENE)
    (landing / "DE_0" / "Claims_Sample_0.csv").write_text(CLAIMS, encoding="utf-8")
    manifest = [{"path": p, "sha256": hashlib.sha256((landing / p).read_bytes()).hexdigest()}
                for p in ("Bene_Sample_1.zip", "DE_0/Claims_Sample_0.csv")]
    rowcounts = [{"container": "Bene_Sample_1", "file": "Bene_Sample_1.csv", "rows": 2},
                 {"container": "", "file": "DE_0/Claims_Sample_0.csv", "rows": 1}]
    manifests = tmp_path / "data" / "landing" / "_manifests"
    manifests.mkdir(parents=True)
    (manifests / "claims.json").write_text(json.dumps({"files": manifest}))
    (manifests / "claims.rowcounts.json").write_text(json.dumps({"tables": rowcounts}))
    return tmp_path


def run_claims(spark, repo):
    ctx = RunContext("bronze_claims", log_dir=repo / "data" / "_runs")
    results, ctx = bronze.run_bronze(spark, "claims", run=ctx)
    ctx.finish()
    return {r["table"]: r for r in results}


def test_archive_and_path_entries(spark, claims_repo):
    results = run_claims(spark, claims_repo)
    assert {t: (r["status"], r["rows"]) for t, r in results.items()} == {"beneficiary": ("ingested", 2),
                                                                        "claims": ("ingested", 1)}
    bene = spark.read.parquet(str(claims_repo / "data" / "bronze" / "claims" / "beneficiary"))
    assert {r["desynpuf_id"]: r["bene_birth_dt"] for r in bene.collect()} == {
        "00013D2EFD8E45D1": "19230501", "00016F745862898F": "19430101"}
    assert {r["_source_file"] for r in bene.collect()} == {"Bene_Sample_1.zip"}
    claims = spark.read.parquet(str(claims_repo / "data" / "bronze" / "claims" / "claims")).collect()
    assert claims[0]["icd9_dgns_cd_1"] == "0416"            # leading zero kept: codes stay text
    assert not (claims_repo / "data" / "bronze" / "claims" / "_extract").exists() or not any(
        (claims_repo / "data" / "bronze" / "claims" / "_extract").iterdir())    # temporary extract removed


def test_archive_with_two_members_fails(spark, claims_repo):
    import zipfile

    landing = claims_repo / "data" / "landing" / "claims"
    with zipfile.ZipFile(landing / "Bene_Sample_1.zip", "w") as zf:
        zf.writestr("Bene_Sample_1.csv", BENE)
        zf.writestr("extra.csv", BENE)
    manifest_path = claims_repo / "data" / "landing" / "_manifests" / "claims.json"
    doc = json.loads(manifest_path.read_text())
    doc["files"][0]["sha256"] = hashlib.sha256((landing / "Bene_Sample_1.zip").read_bytes()).hexdigest()
    manifest_path.write_text(json.dumps(doc))
    results = run_claims(spark, claims_repo)
    assert results["beneficiary"]["status"] == "FAIL" and "exactly one CSV" in results["beneficiary"]["note"]
    assert results["claims"]["status"] == "ingested"


# FHIR NDJSON (format: ndjson). Made-up resources only; no real patient data.
FHIR_CONFIG = """
sources:
  fhir:
    landing: data/landing/fhir
    manifest: data/landing/_manifests/fhir.json
    rowcounts: data/landing/_manifests/fhir.rowcounts.json
    format: ndjson
    files:
      - {glob: "fhir/*.ndjson.gz", table: "{snake}"}
"""
PATIENT_1 = '{"resourceType": "Patient", "id": "p1", "name": [{"family": "Toyname"}]}'
PATIENT_2 = '{"resourceType": "Patient", "id": "p2", "gender": "female"}'
ENCOUNTER = '{"resourceType": "Encounter", "id": "e1", "length": {"value": 1.10, "unit": "d"}}'


def set_fhir_file(repo: Path, rel: str, lines: list[str], rows: int) -> None:
    """Write a gzipped NDJSON file and put its SHA-256 and Week 1 row count in the manifests."""
    sha = write_gz(repo / "data" / "landing" / "fhir" / rel, "".join(line + "\n" for line in lines))
    manifests = repo / "data" / "landing" / "_manifests"
    manifest = json.loads((manifests / "fhir.json").read_text())
    counts = json.loads((manifests / "fhir.rowcounts.json").read_text())
    manifest["files"] = [f for f in manifest["files"] if f["path"] != rel] + [{"path": rel, "sha256": sha}]
    counts["tables"] = [t for t in counts["tables"] if t["file"] != rel]
    counts["tables"].append({"container": "", "file": rel, "rows": rows})
    (manifests / "fhir.json").write_text(json.dumps(manifest))
    (manifests / "fhir.rowcounts.json").write_text(json.dumps(counts))


@pytest.fixture
def fhir_repo(tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    (tmp_path / "config" / "lakehouse").mkdir(parents=True)
    (tmp_path / "config" / "lakehouse" / "bronze.yaml").write_text(FHIR_CONFIG, encoding="utf-8")
    manifests = tmp_path / "data" / "landing" / "_manifests"
    manifests.mkdir(parents=True)
    (manifests / "fhir.json").write_text(json.dumps({"files": []}))
    (manifests / "fhir.rowcounts.json").write_text(json.dumps({"tables": []}))
    set_fhir_file(tmp_path, "fhir/MimicPatient.ndjson.gz", [PATIENT_1, "", PATIENT_2], 2)
    set_fhir_file(tmp_path, "fhir/MimicEncounterED.ndjson.gz", [ENCOUNTER], 1)
    return tmp_path


def run_fhir(spark, repo, **kwargs):
    ctx = RunContext("bronze_fhir", log_dir=repo / "data" / "_runs")
    results, ctx = bronze.run_bronze(spark, "fhir", run=ctx, **kwargs)
    ctx.finish()
    return {r["table"]: r for r in results}, ctx


def test_ndjson_keeps_the_raw_json_with_type_id_and_line(spark, fhir_repo):
    results, ctx = run_fhir(spark, fhir_repo)
    assert {t: (r["status"], r["rows"]) for t, r in results.items()} == {
        "mimic_encounter_ed": ("ingested", 1), "mimic_patient": ("ingested", 2)}
    assert "resourceType Patient" in results["mimic_patient"]["note"]
    assert "1 blank line(s) skipped" in results["mimic_patient"]["note"]
    df = spark.read.parquet(str(fhir_repo / "data" / "bronze" / "fhir" / "mimic_patient"))
    assert df.columns[:4] == ["resource_type", "resource_id", "resource_json", "_source_line"]
    rows = {r["resource_id"]: r for r in df.collect()}
    assert rows["p1"]["resource_json"] == PATIENT_1 and rows["p2"]["resource_json"] == PATIENT_2
    assert (rows["p1"]["_source_line"], rows["p2"]["_source_line"]) == (1, 3)     # line 2 was blank
    assert {r["resource_type"] for r in rows.values()} == {"Patient"}
    assert {r["_source_file"] for r in rows.values()} == {"fhir/MimicPatient.ndjson.gz"}
    assert {r["_run_id"] for r in rows.values()} == {ctx.run_id}
    entry = [e for e in bronze.read_ledger("fhir") if e["table"] == "mimic_patient"][0]
    assert (entry["resource_type"], entry["duplicate_ids"], entry["columns"]) == (
        "Patient", 0, ["resource_type", "resource_id", "resource_json"])


def test_ndjson_decimal_stays_as_written(spark, fhir_repo):
    run_fhir(spark, fhir_repo)
    df = spark.read.parquet(str(fhir_repo / "data" / "bronze" / "fhir" / "mimic_encounter_ed"))
    assert '"value": 1.10' in df.collect()[0]["resource_json"]     # not 1.1: the text is never re-serialised


def test_ndjson_rerun_is_a_no_op(spark, fhir_repo):
    run_fhir(spark, fhir_repo)
    again, _ = run_fhir(spark, fhir_repo)
    assert {r["status"] for r in again.values()} == {"skipped"}


@pytest.mark.parametrize(("lines", "message"), [
    ([PATIENT_1, '{"id": "x"}'], "1 line(s) are not JSON objects with resourceType and id (first at line 2)"),
    ([PATIENT_1, "not json", '{"resourceType": "Patient"}'], "2 line(s) are not JSON objects"),
    ([PATIENT_1, ENCOUNTER], "expected one resourceType per file"),
])
def test_ndjson_bad_file_fails_without_writing(spark, fhir_repo, lines, message):
    set_fhir_file(fhir_repo, "fhir/MimicPatient.ndjson.gz", lines, len(lines))
    results, ctx = run_fhir(spark, fhir_repo)
    assert results["mimic_patient"]["status"] == "FAIL" and message in results["mimic_patient"]["note"]
    assert not (fhir_repo / "data" / "bronze" / "fhir" / "mimic_patient" / f"_run_id={ctx.run_id}").exists()
    assert [e["table"] for e in bronze.read_ledger("fhir")] == ["mimic_encounter_ed"]
    assert "Toyname" not in results["mimic_patient"]["note"]       # errors name lines, never their content


def test_ndjson_duplicate_ids_are_kept_and_reported(spark, fhir_repo):
    set_fhir_file(fhir_repo, "fhir/MimicPatient.ndjson.gz", [PATIENT_1, PATIENT_1, PATIENT_2], 3)
    results, _ = run_fhir(spark, fhir_repo)
    assert results["mimic_patient"]["status"] == "ingested" and results["mimic_patient"]["rows"] == 3
    assert "1 duplicate id(s) kept" in results["mimic_patient"]["note"]


def test_ndjson_evidence_counts_only(spark, fhir_repo):
    results, ctx = run_fhir(spark, fhir_repo)
    path = bronze.write_evidence("fhir", bronze.load_config("fhir"), ctx, list(results.values()))
    text = path.read_text()
    assert "**PASS**" in text and "| Format | NDJSON" in text and "`resource_json`" in text
    assert "Toyname" not in text and '"p1"' not in text


@pytest.mark.parametrize(("stem", "table"), [
    ("MimicPatient", "mimic_patient"),
    ("MimicEncounterED", "mimic_encounter_ed"),
    ("MimicMedicationAdministrationICU", "mimic_medication_administration_icu"),
    ("MimicObservationVitalSignsED", "mimic_observation_vital_signs_ed"),
    ("MimicObservationMicroOrg", "mimic_observation_micro_org"),
])
def test_snake_case_table_names(stem, table):
    assert bronze.snake_case(stem) == table


def test_archive_entries_are_refused_for_ndjson(fhir_repo):
    config = fhir_repo / "config" / "lakehouse" / "bronze.yaml"
    config.write_text(FHIR_CONFIG + '      - {archive: x.zip, table: x}\n', encoding="utf-8")
    with pytest.raises(bronze.BronzeError, match="csv sources only"):
        bronze.plan(bronze.load_config("fhir"))


def test_line_numbers_without_a_sort_for_gzip(spark, tmp_path):
    path = tmp_path / "x.ndjson.gz"
    write_gz(path, "".join(f'{{"resourceType": "Patient", "id": "p{i}"}}\n' for i in range(1, 501)))
    lines = bronze.numbered_lines(spark, path)
    assert lines.rdd.getNumPartitions() == 1
    assert "Window" not in lines._jdf.queryExecution().executedPlan().toString()
    got = {r["_source_line"]: r["value"] for r in lines.collect()}
    assert got == {i: f'{{"resourceType": "Patient", "id": "p{i}"}}' for i in range(1, 501)}


def test_line_numbers_follow_file_order_when_a_plain_file_is_split(spark, tmp_path):
    path = tmp_path / "x.ndjson"
    path.write_text("".join(f'{{"resourceType": "Patient", "id": "p{i}"}}\n' for i in range(1, 2001)), encoding="utf-8")
    previous = spark.conf.get("spark.sql.files.maxPartitionBytes")
    spark.conf.set("spark.sql.files.maxPartitionBytes", "4096")          # force several partitions
    try:
        lines = bronze.numbered_lines(spark, path)
        assert spark.read.text(str(path)).rdd.getNumPartitions() > 1
        got = {r["_source_line"]: r["value"] for r in lines.collect()}
    finally:
        spark.conf.set("spark.sql.files.maxPartitionBytes", previous)
    assert got == {i: f'{{"resourceType": "Patient", "id": "p{i}"}}' for i in range(1, 2001)}


DELIVERY_CONFIG = """
sources:
  inc:
    landing: data/landing/inc
    deliveries: deliveries
    csv: {header: true, multiLine: true, quote: '"', escape: '"', encoding: UTF-8, mode: FAILFAST}
"""


def deliver(repo: Path, delivery_id: str, extracted_at: str, files: dict[str, str], **override) -> None:
    """A delivery folder: one plain CSV per table and a delivery.json with their SHA-256 and row counts."""
    folder = repo / "data" / "landing" / "inc" / "deliveries" / delivery_id
    folder.mkdir(parents=True)
    entries = []
    for table, text in files.items():
        (folder / f"{table}.csv").write_text(text, encoding="utf-8", newline="")
        entries.append({"path": f"{table}.csv", "table": table, "rows": text.count("\n") - 1,
                        "sha256": hashlib.sha256((folder / f"{table}.csv").read_bytes()).hexdigest()})
    doc = {"delivery_id": delivery_id, "extracted_at": extracted_at, "files": entries, **override}
    (folder / "delivery.json").write_text(json.dumps(doc), encoding="utf-8")


@pytest.fixture
def inc_repo(tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    (tmp_path / "config" / "lakehouse").mkdir(parents=True)
    (tmp_path / "config" / "lakehouse" / "bronze.yaml").write_text(DELIVERY_CONFIG, encoding="utf-8")
    deliver(tmp_path, "D001", "2010-01-15T05:30:00+05:30", {"claims": "clm_id,amount\nC1,10\nC2,20\n",
                                                             "members": "member_id\nM1\n"})
    deliver(tmp_path, "D002", "2010-02-15T00:00:00Z", {"claims": "clm_id,amount\nC2,25\n"})
    return tmp_path


def run_inc(spark, repo):
    ctx = RunContext("bronze_inc", log_dir=repo / "data" / "_runs")
    results, ctx = bronze.run_bronze(spark, "inc", run=ctx)
    ctx.finish()
    return [(r["table"], r.get("delivery_id"), r["status"]) for r in results], results, ctx


def test_deliveries_are_ingested_in_order_as_one_batch_each(spark, inc_repo):
    statuses, _, ctx = run_inc(spark, inc_repo)
    assert statuses == [("claims", "D001", "ingested"), ("members", "D001", "ingested"),
                        ("claims", "D002", "ingested")]
    ledger = bronze.read_ledger("inc")
    assert [(e["table"], e["run_id"], e["delivery_id"], e["extracted_at"]) for e in ledger] == [
        ("claims", f"{ctx.run_id}-D001", "D001", "2010-01-15T00:00:00Z"),
        ("members", f"{ctx.run_id}-D001", "D001", "2010-01-15T00:00:00Z"),
        ("claims", f"{ctx.run_id}-D002", "D002", "2010-02-15T00:00:00Z")]
    claims = spark.read.parquet(str(inc_repo / "data" / "bronze" / "inc" / "claims"))
    assert sorted((r["_run_id"], r["clm_id"], r["_source_file"]) for r in claims.collect()) == [
        (f"{ctx.run_id}-D001", "C1", "deliveries/D001/claims.csv"),
        (f"{ctx.run_id}-D001", "C2", "deliveries/D001/claims.csv"),
        (f"{ctx.run_id}-D002", "C2", "deliveries/D002/claims.csv")]
    again, _, _ = run_inc(spark, inc_repo)
    assert {s for _, _, s in again} == {"skipped"}
    deliver(inc_repo, "D003", "2010-03-15T00:00:00Z", {"claims": "clm_id,amount\nC3,30\n"})
    later, _, ctx3 = run_inc(spark, inc_repo)
    assert later[-1] == ("claims", "D003", "ingested") and [s for _, _, s in later[:-1]] == ["skipped"] * 3
    assert bronze.read_ledger("inc")[-1]["run_id"] == f"{ctx3.run_id}-D003"
    evidence = (inc_repo / "docs" / "evidence").glob("*.md")
    assert not list(evidence)                     # written by main() only


def test_a_failed_delivery_holds_the_later_deliveries_of_its_table(spark, inc_repo):
    doc_path = inc_repo / "data" / "landing" / "inc" / "deliveries" / "D001" / "delivery.json"
    doc = json.loads(doc_path.read_text())
    doc["files"][0]["rows"] = 5
    doc_path.write_text(json.dumps(doc))
    statuses, results, _ = run_inc(spark, inc_repo)
    assert statuses == [("claims", "D001", "FAIL"), ("members", "D001", "ingested"), ("claims", "D002", "FAIL")]
    assert "delivery D001 row count 5" in results[0]["note"]
    assert "delivery D001 of this table failed" in results[2]["note"]
    assert [e["table"] for e in bronze.read_ledger("inc")] == ["members"]
    assert not list((inc_repo / "data" / "bronze" / "inc" / "claims").glob("_run_id=*"))
    path = bronze.write_evidence("inc", bronze.load_config("inc"), RunContext("bronze_inc"), results)
    text = path.read_text()
    assert "Delivered rows" in text and "`data/landing/inc/deliveries/<delivery id>/`" in text


@pytest.mark.parametrize(("change", "message"), [
    ({"delivery_id": "D9"}, "must equal the folder name"),
    ({"extracted_at": "2010-01-15T00:00:00"}, "with a zone"),
    ({"extracted_at": "yesterday"}, "with a zone"),
    ({"files": [{"path": "../x.csv", "table": "claims", "rows": 1, "sha256": "x"}]}, "inside the delivery folder"),
    ({"files": [{"path": "claims.csv", "table": "Claims", "rows": 1, "sha256": "x"}]}, "needs a table name"),
    ({"files": [{"path": "claims.csv", "table": "claims", "rows": 1, "sha256": "x"}] * 2}, "at most one per table"),
    ({"files": []}, "needs files"),
    ({"files": [{"path": "claims.csv", "table": "claims", "rows": 0, "sha256": "x"}]}, "has no rows"),
])
def test_delivery_json_is_checked(inc_repo, change, message):
    doc_path = inc_repo / "data" / "landing" / "inc" / "deliveries" / "D002" / "delivery.json"
    doc_path.write_text(json.dumps({**json.loads(doc_path.read_text()), **change}))
    with pytest.raises(bronze.BronzeError, match=message):
        bronze.plan(bronze.load_config("inc"))


def test_deliveries_replace_files_and_manifests(inc_repo):
    config = inc_repo / "config" / "lakehouse" / "bronze.yaml"
    config.write_text(DELIVERY_CONFIG + "    manifest: x.json\n", encoding="utf-8")
    with pytest.raises(bronze.BronzeError, match="replace files, manifest and rowcounts"):
        bronze.load_config("inc")
