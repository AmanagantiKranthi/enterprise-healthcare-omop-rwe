"""Claims ETL (ADR-007) on a tiny synthetic DE-SynPUF: persons and their latest year, enrollment periods merged with
claim dates and drug dispensing dates, segment-2 dates, the inpatient visit roll-up, de-duplicated claim codes, the
ICD-9 procedure-field fallback, domain routing, Part D dates, death, and key maps that keep IDs stable across runs.
No real data."""

from __future__ import annotations

import json
import shutil
from datetime import date

import pytest
import yaml
from omop_fixture import write_snapshot

from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.omop import claims_build

SOURCE = "cms_test"
TYPES = {"string": "string", "smallint": "smallint", "int": "int", "bigint": "bigint", "double": "double",
         "date": "date", "timestamp": "timestamp"}
A, B, C = "AAAA000000000001", "BBBB000000000002", "CCCC000000000003"


def bene(pid, year, sex, race, cover, birth=date(1940, 1, 1), death=None):
    return {"desynpuf_id": pid, "bene_birth_dt": birth, "bene_death_dt": death, "bene_sex_ident_cd": sex,
            "bene_race_cd": race, "sp_state_code": 15, "bene_county_cd": 680, "bene_hi_cvrage_tot_mons": cover,
            "bene_smi_cvrage_tot_mons": cover, "bene_hmo_cvrage_tot_mons": 0, "plan_cvrg_mos_num": cover}


DATA = {
    "beneficiary_summary_2008": [bene(A, 2008, 1, 1, 12), bene(B, 2008, 2, 5, 12), bene(C, 2008, 1, 3, 0)],
    "beneficiary_summary_2009": [bene(A, 2009, 1, 1, 12), bene(B, 2009, 2, 5, 6, death=date(2009, 6, 1))],
    "beneficiary_summary_2010": [bene(A, 2010, 1, 2, 12)],                      # race changes in 2010 (CP-1)
    "inpatient_claims": [
        {"desynpuf_id": A, "clm_id": 100, "segment": 1, "clm_from_dt": date(2009, 3, 1),
         "clm_thru_dt": date(2009, 3, 5),
         "prvdr_num": "P1", "at_physn_npi": "N1", "admtng_icd9_dgns_cd": "25000", "icd9_dgns_cd_1": "4019",
         "icd9_dgns_cd_2": "25000", "icd9_prcdr_cd_1": "3893", "icd9_prcdr_cd_2": "4280"},
        {"desynpuf_id": A, "clm_id": 100, "segment": 2, "prvdr_num": "P9",              # dates from segment 1;
         "icd9_dgns_cd_1": "V5869"}],                                                 # P9: still one visit (CV-3)
    "outpatient_claims": [
        {"desynpuf_id": A, "clm_id": 200, "segment": 1, "clm_from_dt": date(2009, 3, 2),
         "clm_thru_dt": date(2009, 3, 2),
         "prvdr_num": "P2", "at_physn_npi": "N4", "icd9_dgns_cd_1": "4019"},            # inside the stay: rolled up
        {"desynpuf_id": A, "clm_id": 201, "segment": 1, "clm_from_dt": date(2010, 1, 10),
         "clm_thru_dt": date(2010, 1, 10), "prvdr_num": "P2", "hcpcs_cd_1": "99213", "hcpcs_cd_2": "J1100"},
        {"desynpuf_id": A, "clm_id": 202, "segment": 1, "icd9_dgns_cd_1": "4019"}],    # no from date: excluded
    "carrier_claims_a": [
        {"desynpuf_id": A, "clm_id": 300, "clm_from_dt": date(2009, 3, 3), "clm_thru_dt": date(2009, 3, 3),
         "tax_num_1": "T1", "prf_physn_npi_1": "N2", "icd9_dgns_cd_1": "4019", "line_icd9_dgns_cd_1": "4019"},
        {"desynpuf_id": C, "clm_id": 301, "clm_from_dt": date(2008, 5, 5), "clm_thru_dt": date(2008, 5, 5),
         "tax_num_1": "T2", "prf_physn_npi_1": "N3", "icd9_dgns_cd_1": "V700", "hcpcs_cd_1": "E0601"}],
    "carrier_claims_b": [
        {"desynpuf_id": B, "clm_id": 302, "clm_from_dt": date(2007, 12, 30), "clm_thru_dt": date(2008, 1, 2),
         "tax_num_1": "T3", "prf_physn_npi_1": "N2", "icd9_dgns_cd_1": "25000"}],
    "prescription_drug_events": [
        {"desynpuf_id": A, "pde_id": 400, "srvc_dt": date(2009, 4, 1), "prod_srvc_id": "00002010102",
         "qty_dspnsd_num": 60.0, "days_suply_num": 30},
        {"desynpuf_id": B, "pde_id": 401, "srvc_dt": date(2008, 2, 1), "prod_srvc_id": "99999999999",
         "qty_dspnsd_num": 0.0, "days_suply_num": 0},
        {"desynpuf_id": B, "pde_id": 402, "srvc_dt": date(2009, 5, 20), "prod_srvc_id": "12345678901",   # supply
         "qty_dspnsd_num": 90.0, "days_suply_num": 90}],                         # runs past death (CO-1 1.1.0)
}
CONCEPTS = [  # concept_id, domain, vocabulary, code
    (44821949, "Condition", "ICD9CM", "401.9"), (44836914, "Condition", "ICD9CM", "250.00"),
    (44824250, "Condition", "ICD9CM", "428.0"), (44835735, "Observation", "ICD9CM", "V58.69"),
    (44828387, "Observation", "ICD9CM", "V70.0"), (2002908, "Procedure", "ICD9Proc", "38.93"),
    (2718692, "Drug", "HCPCS", "J1100"), (2616690, "Device", "HCPCS", "E0601"),
    (45000001, "Drug", "NDC", "00002010102")]
MAPS = [(44821949, 320128, "Condition"), (44836914, 201826, "Condition"), (44824250, 316139, "Condition"),
        (44835735, 4214956, "Observation"), (44828387, 4012346, "Observation"), (2002908, 4148123, "Procedure"),
        (2718692, 1518254, "Drug"), (2616690, 2616690, "Device"), (45000001, 1503297, "Drug")]


def write_repo(spark, root, data):
    silver_cfg = yaml.safe_load((repo_root() / "config" / "lakehouse" / "silver.yaml").read_text())
    tables = silver_cfg["sources"]["cms_desynpuf_sample1"]["tables"]
    for table, rows in data.items():
        columns = tables[table]["columns"]
        schema = ", ".join(f"`{c}` {TYPES[t]}" for c, t in columns.items())
        df = spark.createDataFrame([tuple(r.get(c) for c in columns) for r in rows], schema)
        path = root / "data" / "silver" / SOURCE / table
        df.write.mode("overwrite").parquet(str(path))
        (path / "_lineage.json").write_text(json.dumps({"silver_run_id": "t", "silver_rows": len(rows),
                                                        "fingerprint": "f"}))
    write_snapshot(root, SOURCE)


@pytest.fixture
def repo(spark, tmp_path, monkeypatch):
    real = repo_root()
    for rel in ("config/mappings/cms_desynpuf_sample1", "sql/ddl/postgresql/rendered/cdm_synpuf"):
        shutil.copytree(real / rel, tmp_path / rel)
    (tmp_path / "config" / "lakehouse").mkdir(parents=True)
    shutil.copy(real / "config" / "lakehouse" / "silver.yaml", tmp_path / "config" / "lakehouse" / "silver.yaml")
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    write_repo(spark, tmp_path, DATA)
    vocab = tmp_path / "data" / "silver" / "vocab"
    spark.createDataFrame(
        [(c, f"name {c}", d, v, "x", None, code, date(1970, 1, 1), date(2099, 12, 31), None)
         for c, d, v, code in CONCEPTS],
        "concept_id int, concept_name string, domain_id string, vocabulary_id string, concept_class_id string, "
        "standard_concept string, concept_code string, valid_start_date date, valid_end_date date, "
        "invalid_reason string").write.parquet(str(vocab / "concept_source"))
    spark.createDataFrame(
        [(s, t, "Maps to", None, d, "SNOMED", "x", "S", None) for s, t, d in MAPS],
        "concept_id_1 int, concept_id_2 int, relationship_id string, invalid_reason string, target_domain_id string, "
        "target_vocabulary_id string, target_concept_class_id string, target_standard_concept string, "
        "target_invalid_reason string").write.parquet(str(vocab / "maps_to"))
    spark.createDataFrame([(1503297, 1503297), (1518254, 1518254)], "drug_concept_id int, ingredient_concept_id int"
                          ).write.parquet(str(vocab / "drug_ingredient"))
    (vocab / "_snapshot.json").write_text(json.dumps({"versions": {"None": "test 1"}, "run_id": "v"}))
    return tmp_path


def build(spark, repo):
    run = RunContext("claims_test", log_dir=repo / "data" / "_runs")
    run.git_commit = "test"
    schema, result, run = claims_build.run_build(spark, SOURCE, "cdm_synpuf_test", skip_database=True, run=run)
    run.finish()
    out = {t: spark.read.parquet(str(repo / "data" / "omop" / schema / t)) for t in result.get("written", {})}
    return result, out


def test_claims_build(spark, repo):
    result, out = build(spark, repo)
    failed = [g for g in result.get("gates", []) if not g["ok"]]
    assert result["status"] == "PASS", (result.get("note"), failed)
    m = result["metrics"]
    assert m["persons_changing_between_years"] == 1
    assert m["claims"]["inpatient"]["dates_inherited"] == 1 and m["claims"]["outpatient"]["included"] == 2
    assert m["claims"]["inpatient"]["segment_provider_conflicts"] == 1
    assert m["claims"]["inpatient"]["own_keys"] == 1                          # segment 2 (P9) has no visit of its own
    assert {r["care_site_source_value"] for r in out["care_site"].collect()} == {"P1", "P2"}

    persons = {r["person_source_value"]: r for r in out["person"].collect()}
    assert persons[A]["race_concept_id"] == 8516 and persons[A]["ethnicity_concept_id"] == 38003564   # latest year
    assert persons[B]["race_concept_id"] == 0 and persons[B]["ethnicity_concept_id"] == 38003563
    pid = {k: r["person_id"] for k, r in persons.items()}
    assert [(r["person_id"], r["death_date"]) for r in out["death"].collect()] == [(pid[B], date(2009, 6, 1))]

    visits = out["visit_occurrence"].collect()
    assert sorted((r["person_id"], r["visit_concept_id"], r["visit_start_date"]) for r in visits) == sorted([
        (pid[A], 9201, date(2009, 3, 1)), (pid[A], 9202, date(2010, 1, 10)), (pid[B], 9202, date(2007, 12, 30)),
        (pid[C], 9202, date(2008, 5, 5))])
    ip_visit = next(r["visit_occurrence_id"] for r in visits if r["visit_concept_id"] == 9201)

    cond = out["condition_occurrence"].collect()
    in_stay = sorted((r["condition_source_value"], r["condition_status_concept_id"]) for r in cond
                     if r["visit_occurrence_id"] == ip_visit)
    # IP: 4019 principal, 25000 admitting (once), 4280 from a procedure field; OP 200 and carrier 300 (header once)
    assert in_stay == sorted([("4019", 32902), ("25000", 32901), ("4280", None), ("4019", 32902), ("4019", 32902)])
    assert len(cond) == 6
    proc = {r["procedure_source_value"]: r["procedure_concept_id"] for r in out["procedure_occurrence"].collect()}
    assert proc == {"3893": 4148123, "99213": 0}
    obs = {r["observation_source_value"] for r in out["observation"].collect()}
    assert obs == {"V5869", "V700"}
    assert [r["device_concept_id"] for r in out["device_exposure"].collect()] == [2616690]

    drugs = {r["drug_source_value"]: r for r in out["drug_exposure"].collect()}
    assert drugs["00002010102"]["drug_exposure_end_date"] == date(2009, 4, 30)
    assert drugs["00002010102"]["drug_type_concept_id"] == 32869 and drugs["00002010102"]["days_supply"] == 30
    assert drugs["99999999999"]["drug_concept_id"] == 0 and drugs["99999999999"]["days_supply"] is None
    assert drugs["99999999999"]["drug_exposure_end_date"] == date(2008, 2, 1)
    assert drugs["J1100"]["visit_occurrence_id"] is not None
    assert drugs["12345678901"]["drug_exposure_end_date"] == date(2009, 8, 17)     # inferred end after death

    periods = sorted((r["person_id"], r["observation_period_start_date"], r["observation_period_end_date"])
                     for r in out["observation_period"].collect())
    assert periods == sorted([(pid[A], date(2008, 1, 1), date(2010, 12, 31)),
                              (pid[B], date(2007, 12, 30), date(2009, 6, 1)),
                              (pid[C], date(2008, 5, 5), date(2008, 5, 5))])
    # the period of B ends at death: the dispensing date counts, the inferred supply end does not (CO-1 1.1.0)
    assert m["periods"] == {"rows": 3, "persons": 3, "persons_without": 0, "drug_end_after_period": 1}


def test_key_maps_keep_ids_across_runs(spark, repo):
    _, first = build(spark, repo)
    before = {r["person_source_value"]: r["person_id"] for r in first["person"].collect()}
    visits_before = {r["visit_start_date"]: r["visit_occurrence_id"] for r in first["visit_occurrence"].collect()}
    data = dict(DATA, beneficiary_summary_2010=DATA["beneficiary_summary_2010"] + [bene("0000NEW000000004", 2010, 2, 1,
                                                                                           12)])
    write_repo(spark, repo, {"beneficiary_summary_2010": data["beneficiary_summary_2010"]})
    result, second = build(spark, repo)
    assert result["status"] == "PASS"
    after = {r["person_source_value"]: r["person_id"] for r in second["person"].collect()}
    assert {k: after[k] for k in before} == before                 # existing persons keep their IDs
    assert after["0000NEW000000004"] == max(before.values()) + 1   # a new key gets the next ID, though it sorts first
    assert {r["visit_start_date"]: r["visit_occurrence_id"] for r in second["visit_occurrence"].collect()
            } == visits_before


@pytest.fixture
def no_stop(spark, monkeypatch):
    """main() stops its Spark session; keep the shared test session alive. The temporary repository has no .git,
    so the commit comes from OMOP_GIT_COMMIT, as on AWS Glue (decision CS-2 needs one)."""
    monkeypatch.setattr(claims_build, "get_spark", lambda *args, **kwargs: spark)
    monkeypatch.setattr(type(spark), "stop", lambda self: None)
    monkeypatch.setenv("OMOP_GIT_COMMIT", "0123456789abcdef0123456789abcdef01234567")
    return spark


MAIN_ARGS = ["--source", SOURCE, "--schema", "cdm_synpuf_test", "--skip-database"]


def test_main_writes_evidence_and_a_run_manifest(no_stop, repo, capsys):
    assert claims_build.main(MAIN_ARGS) == 0
    evidence = (repo / "docs" / "evidence" / "omop_cdm_synpuf_test.md").read_text(encoding="utf-8")
    assert "| Status | **PASS**" in evidence
    assert "| person | 3 | - |" in evidence                     # Parquet rows; no PostgreSQL load (--skip-database)
    for section in ("## Gates", "## Claims and visits", "## Codes and domains", "## Concept coverage"):
        assert section in evidence
    assert "FAIL" not in evidence.split("## Gates")[1].split("##")[0]
    manifests = sorted((repo / "data" / "_runs").glob("*.manifest.json"))
    assert len(manifests) == 1 and json.loads(manifests[0].read_text())["status"] == "succeeded"
    assert "git HEAD at run time `0123456789ab`" in evidence
    assert capsys.readouterr().out.strip().splitlines()[-1].startswith("PASS. Evidence -> docs/evidence/")


def test_a_failed_gate_publishes_nothing_and_main_returns_1(no_stop, repo, monkeypatch, capsys):
    monkeypatch.setattr(claims_build, "gates", lambda *args, **kwargs: [
        {"check": "forced failure", "table": "person", "value": 1, "ok": False}])
    assert claims_build.main(MAIN_ARGS) == 1
    evidence = (repo / "docs" / "evidence" / "omop_cdm_synpuf_test.md").read_text(encoding="utf-8")
    assert "| Status | **FAIL** — 1 gate(s) failed; nothing published |" in evidence
    assert "| forced failure | person | 1 | FAIL |" in evidence
    assert not (repo / "data" / "omop" / "cdm_synpuf_test" / "person").exists()   # nothing published
    manifest = next((repo / "data" / "_runs").glob("*.manifest.json"))
    assert json.loads(manifest.read_text())["status"] == "failed"
    assert "FAIL  gate  person" in capsys.readouterr().out


def test_an_unexpected_error_is_reported_as_fail(no_stop, repo, monkeypatch):
    def broken(*args, **kwargs):
        raise RuntimeError("disk full\nsecond line not shown")

    monkeypatch.setattr(claims_build, "gates", broken)
    assert claims_build.main(MAIN_ARGS) == 1
    evidence = (repo / "docs" / "evidence" / "omop_cdm_synpuf_test.md").read_text(encoding="utf-8")
    assert "| Status | **FAIL** — RuntimeError: disk full |" in evidence
    manifest = next((repo / "data" / "_runs").glob("*.manifest.json"))
    assert json.loads(manifest.read_text())["status"] == "failed"
