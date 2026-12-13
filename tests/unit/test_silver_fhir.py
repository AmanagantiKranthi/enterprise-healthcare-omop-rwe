"""Silver for FHIR (adapter: fhir) on small made-up resources that follow the MIMIC-IV on FHIR structure (no real
patient data). Bronze is written by the real Bronze job and both use the repository's own bronze.yaml and silver.yaml:
offsets dropped to local time, references resolved, MedicationMix expanded and POE orders left out (with the
accounting), unresolved references and unknown code systems quarantined, evidence counts only."""

from __future__ import annotations

import gzip
import hashlib
import json
import shutil
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.ingestion import bronze
from omop_lakehouse.silver import build

NS = "http://mimic.mit.edu/fhir/mimic"
HL7 = "http://terminology.hl7.org/CodeSystem"
SOURCE = "mimic_iv_fhir_demo"


def patient(pid, subject, gender="female", dod=None):
    resource = {
        "resourceType": "Patient", "id": pid, "gender": gender, "birthDate": "2100-03-04",
        "identifier": [{"system": f"{NS}/identifier/patient", "value": str(subject)}],
        "name": [{"use": "official", "family": f"Toyname_{subject}"}],
        "maritalStatus": {"coding": [{"system": f"{HL7}/v3-MaritalStatus", "code": "M"}]},
        "extension": [
            {"url": "http://hl7.org/fhir/us/core/StructureDefinition/us-core-race", "extension": [
                {"url": "ombCategory", "valueCoding": {"system": "urn:oid:2.16.840.1.113883.6.238", "code": "2106-3"}},
                {"url": "text", "valueString": "White"}]},
            {"url": "http://hl7.org/fhir/us/core/StructureDefinition/us-core-ethnicity", "extension": [
                {"url": "ombCategory", "valueCoding": {"code": "2186-5"}}, {"url": "text", "valueString": "x"}]},
            {"url": "http://hl7.org/fhir/us/core/StructureDefinition/us-core-birthsex", "valueCode": "F"}]}
    if dod:
        resource["deceasedDateTime"] = dod
    return resource


def encounter(eid, hadm, pid, start, end):
    return {"resourceType": "Encounter", "id": eid, "status": "finished",
            "identifier": [{"system": f"{NS}/identifier/encounter-hosp", "value": str(hadm), "use": "usual"}],
            "subject": {"reference": f"Patient/{pid}"}, "period": {"start": start, "end": end},
            "class": {"system": f"{HL7}/v3-ActCode", "code": "EMER"},
            "priority": {"coding": [{"code": "EM"}]},
            "hospitalization": {"admitSource": {"coding": [{"code": "EMERGENCY ROOM"}]},
                                "dischargeDisposition": {"coding": [{"code": "HOME"}]}}}


def encounter_ed(eid, parent, start, end):
    return {"resourceType": "Encounter", "id": eid, "partOf": {"reference": f"Encounter/{parent}"},
            "identifier": [{"system": f"{NS}/identifier/encounter-ed", "value": eid}],
            "period": {"start": start, "end": end}}


def coded(kind, rid, pid, eid, icd, version, **extra):
    kinds = {"dx": ("Condition", "mimic-diagnosis-icd"), "px": ("Procedure", "mimic-procedure-icd")}
    resource_type, system = kinds[kind]
    return {"resourceType": resource_type, "id": rid, "subject": {"reference": f"Patient/{pid}"},
            "encounter": {"reference": f"Encounter/{eid}"},
            "code": {"coding": [{"system": f"{NS}/CodeSystem/{system}{version}", "code": icd}]}, **extra}


def lab(rid, labevent_id, pid, eid, time, **value):
    resource = {"resourceType": "Observation", "id": rid, "status": "final",
                "identifier": [{"system": f"{NS}/identifier/observation-labevents", "value": str(labevent_id)}],
                "subject": {"reference": f"Patient/{pid}"},
                "code": {"coding": [{"system": f"{NS}/CodeSystem/mimic-d-labitems", "code": "50912"}]},
                "effectiveDateTime": time, "issued": time,
                "extension": [{"url": f"{NS}/StructureDefinition/lab-priority", "valueString": "ROUTINE"}], **value}
    if eid:
        resource["encounter"] = {"reference": f"Encounter/{eid}"}
    return resource


def medication(mid, name, ndc):
    return {"resourceType": "Medication", "id": mid, "identifier": [
        {"system": f"{NS}/CodeSystem/mimic-medication-name", "value": name},
        {"system": f"{NS}/CodeSystem/mimic-medication-ndc", "value": ndc}]}


def request(rid, pid, eid, *, phid=None, poe=None, med=None):
    system, value = ("medication-request-phid", phid) if phid else ("medication-request-poe", poe)
    resource = {"resourceType": "MedicationRequest", "id": rid, "intent": "order", "status": "completed",
                "identifier": [{"system": f"{NS}/identifier/{system}", "value": str(value)}],
                "subject": {"reference": f"Patient/{pid}"}, "encounter": {"reference": f"Encounter/{eid}"},
                "authoredOn": "2180-05-06T20:00:00-04:00",
                "dosageInstruction": [{"route": {"coding": [{"code": "IV"}]}}]}
    if med:
        resource["medicationReference"] = {"reference": f"Medication/{med}"}
        resource["dispenseRequest"] = {"validityPeriod": {"start": "2180-05-06T22:00:00-04:00",
                                                          "end": "2180-05-08T10:00:00-04:00"}}
    else:
        resource["medicationCodeableConcept"] = {"coding": [{"system": f"{NS}/CodeSystem/mimic-medication-name",
                                                             "code": "Insulin"}]}
    return resource


def resources():
    return {
        "MimicPatient": [patient("pa", 10001, "female", "2181-01-02"), patient("pb", 10002, "male")],
        "MimicEncounter": [encounter("ea", 20001, "pa", "2180-05-06T22:23:00-04:00", "2180-05-09T13:00:00-04:00"),
                           encounter("eb", 20002, "pb", "2180-11-30T09:00:00-05:00", "2180-12-02T09:00:00-05:00")],
        "MimicEncounterED": [encounter_ed("xa", "ea", "2180-05-06T18:00:00-04:00", "2180-05-06T22:30:00-04:00"),
                             encounter_ed("xb", "ea", "2180-05-06T19:00:00-04:00", "2180-05-06T23:00:00-04:00")],
        "MimicCondition": [coded("dx", "c1", "pa", "ea", "4019", 9), coded("dx", "c2", "pa", "ea", "4019", 9),
                           coded("dx", "c3", "pb", "eb", "I10", 10)],
        "MimicProcedure": [coded("px", "p1", "pa", "ea", "0040", 10, performedDateTime="2180-05-07T00:00:00-04:00")],
        "MimicObservationLabevents": [
            lab("o1", 1, "pa", "ea", "2180-05-07T06:00:00-04:00",
                valueQuantity={"value": 1.10, "unit": "mg/dL", "system": f"{NS}/CodeSystem/mimic-units"},
                referenceRange=[{"low": {"value": 0.5}, "high": {"value": 1.2}}]),
            lab("o2", 2, "pa", None, "2180-05-07T06:00:00-04:00", valueString="NEG"),
            # no MIMIC value: the converter copies the lab comment into valueString and note
            lab("o5", 5, "pa", None, "2180-05-07T06:30:00-04:00", valueString="Specimen hemolyzed, test repeated",
                note=[{"text": "Specimen hemolyzed, test repeated"}]),
            lab("o3", 3, "pb", "eb", "2180-12-01T06:00:00-05:00", valueQuantity={"value": 100, "comparator": ">"})],
        "MimicMedication": [medication("m1", "Heparin", "63323026201"), medication("m2", "Sodium Chloride 0.9%",
                                                                                     "00338004904"),
                            medication("m3", "Potassium Chloride", "00338070548")],
        "MimicMedicationMix": [{"resourceType": "Medication", "id": "mix1", "ingredient": [
            {"itemReference": {"reference": "Medication/m2"}}, {"itemReference": {"reference": "Medication/m3"}}]}],
        "MimicMedicationRequest": [request("r1", "pa", "ea", phid=30001, med="m1"),
                                   request("r2", "pa", "ea", phid=30002, med="mix1"),
                                   request("r3", "pb", "eb", poe="10002-77")],
    }


REAL_ROOT = Path(__file__).resolve().parents[2]


def write_landing(repo: Path, data: dict[str, list[dict]]) -> None:
    landing = repo / "data" / "landing" / SOURCE / "fhir"
    shutil.rmtree(landing, ignore_errors=True)
    landing.mkdir(parents=True)
    files, counts = [], []
    for name, items in data.items():
        path = landing / f"{name}.ndjson.gz"
        with gzip.open(path, "wt", encoding="utf-8") as handle:
            handle.write("".join(json.dumps(item) + "\n" for item in items))
        rel = f"fhir/{name}.ndjson.gz"
        files.append({"path": rel, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
        counts.append({"container": "", "file": rel, "rows": len(items)})
    manifests = repo / "data" / "landing" / "_manifests"
    manifests.mkdir(parents=True, exist_ok=True)
    (manifests / f"{SOURCE}.json").write_text(json.dumps({"files": files}))
    (manifests / f"{SOURCE}.rowcounts.json").write_text(json.dumps({"tables": counts}))


def run_all(spark, repo: Path, data: dict[str, list[dict]] | None = None):
    write_landing(repo, data or resources())
    ctx = RunContext(f"bronze_{SOURCE}", log_dir=repo / "data" / "_runs")
    results, ctx = bronze.run_bronze(spark, SOURCE, run=ctx, force=True)
    ctx.finish()
    assert {r["status"] for r in results} == {"ingested"}, results
    run = RunContext(f"silver_{SOURCE}", log_dir=repo / "data" / "_runs")
    silver, run = build.run_silver(spark, SOURCE, run=run)
    run.finish()
    return {r["table"]: r for r in silver}, run


def table(spark, repo: Path, name: str, layer: str = "silver"):
    """Rows of a published table; timestamps formatted in Spark (UTC session), so the test machine's time zone,
    which collect() would apply, does not matter."""
    df = spark.read.parquet(str(repo / "data" / layer / SOURCE / name))
    for column, dtype in df.dtypes:
        if dtype == "timestamp":
            df = df.withColumn(column, F.date_format(column, "yyyy-MM-dd HH:mm:ss"))
    return df.collect()


@pytest.fixture
def repo(tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    (tmp_path / "config" / "lakehouse").mkdir(parents=True)
    for name in ("bronze.yaml", "silver.yaml"):
        shutil.copy(REAL_ROOT / "config" / "lakehouse" / name, tmp_path / "config" / "lakehouse" / name)
    return tmp_path


def test_all_tables_pass_with_local_times_and_resolved_references(spark, repo):
    results, _ = run_all(spark, repo)
    assert {t: (r["status"], r["silver_rows"], r["quarantine_rows"]) for t, r in results.items()} == {
        "patients": ("PASS", 2, 0), "admissions": ("PASS", 2, 0), "diagnoses_icd": ("PASS", 3, 0),
        "procedures_icd": ("PASS", 1, 0), "labevents": ("PASS", 4, 0), "prescriptions": ("PASS", 3, 0)}
    pats = {r["subject_id"]: r for r in table(spark, repo, "patients")}
    assert (pats[10001]["gender"], str(pats[10001]["birth_date"]), str(pats[10001]["dod"])) == (
        "F", "2100-03-04", "2181-01-02")
    assert (pats[10002]["gender"], pats[10002]["dod"], pats[10002]["race_code"]) == ("M", None, "2106-3")
    adm = {r["hadm_id"]: r for r in table(spark, repo, "admissions")}
    assert str(adm[20001]["admittime"]) == "2180-05-06 22:23:00"         # -04:00 dropped, not applied
    assert str(adm[20002]["admittime"]) == "2180-11-30 09:00:00"         # -05:00 dropped, not applied
    assert (str(adm[20001]["edregtime"]), str(adm[20001]["edouttime"])) == ("2180-05-06 18:00:00",
                                                                            "2180-05-06 23:00:00")
    assert adm[20002]["edregtime"] is None and adm[20001]["subject_id"] == 10001
    dx = sorted((r["hadm_id"], r["subject_id"], r["icd_code"], r["icd_version"]) for r in table(spark, repo,
                                                                                               "diagnoses_icd"))
    assert dx == [(20001, 10001, "4019", 9), (20001, 10001, "4019", 9), (20002, 10002, "I10", 10)]
    px = table(spark, repo, "procedures_icd")[0]
    assert (px["hadm_id"], str(px["chartdate"]), px["icd_version"]) == (20001, "2180-05-07", 10)


def test_lab_values_follow_mimic_semantics(spark, repo):
    results, _ = run_all(spark, repo)
    assert results["labevents"]["warnings"].get("LAB-W4") == 1
    labs = {r["labevent_id"]: r for r in table(spark, repo, "labevents")}
    assert (labs[1]["value"], labs[1]["valuenum"], labs[1]["valueuom"]) == ("1.1", 1.1, "mg/dL")
    assert (labs[1]["ref_range_lower"], labs[1]["ref_range_upper"], labs[1]["priority"]) == (0.5, 1.2, "ROUTINE")
    assert (labs[2]["value"], labs[2]["valuenum"], labs[2]["hadm_id"], labs[2]["value_from_note"]) == (
        "NEG", None, None, 0)
    assert (labs[5]["value"], labs[5]["value_from_note"]) == (None, 1)        # the comment is not a result
    assert (labs[3]["value"], labs[3]["valuenum"], labs[3]["comparator"]) == (">100", None, ">")
    assert str(labs[3]["charttime"]) == "2180-12-01 06:00:00"


def test_number_in_e_notation_is_counted_not_hidden(spark, repo):
    data = resources()
    data["MimicObservationLabevents"].append(lab("o4", 4, "pa", "ea", "2180-05-07T07:00:00-04:00",
                                                 valueQuantity={"value": 0.00012, "unit": "g"}))
    results, _ = run_all(spark, repo, data)
    labs = {r["labevent_id"]: r for r in table(spark, repo, "labevents")}
    assert (labs[4]["value"], labs[4]["valuenum"]) == ("1.2E-4", 0.00012)
    assert results["labevents"]["warnings"].get("LAB-W3") == 1


def test_prescriptions_expand_mixes_and_leave_out_poe_orders(spark, repo):
    results, _ = run_all(spark, repo)
    rows = sorted((r["pharmacy_id"], r["ingredient_seq"], r["drug"], r["ndc"]) for r in table(spark, repo,
                                                                                              "prescriptions"))
    assert rows == [(30001, 1, "Heparin", "63323026201"), (30002, 1, "Sodium Chloride 0.9%", "00338004904"),
                    (30002, 2, "Potassium Chloride", "00338070548")]
    assert results["prescriptions"]["adapter"] == {"resources": 3, "left_out:poe_order_without_pharmacy_id": 1,
                                                   "rows": 3, "added_by_expansion": 1}
    rx = table(spark, repo, "prescriptions")[0]
    assert (str(rx["starttime"]), str(rx["stoptime"]), rx["route"]) == ("2180-05-06 22:00:00", "2180-05-08 10:00:00",
                                                                        "IV")
    assert str(rx["authored_on"]) == "2180-05-06 20:00:00"


def test_unresolved_reference_and_unknown_code_system_are_quarantined(spark, repo):
    config = repo / "config" / "lakehouse" / "silver.yaml"     # let 2 of 5 rows through the gate to inspect them
    text = config.read_text()
    marker = 'adapter: fhir\n    timestamp_format: "yyyy-MM-dd HH:mm:ss"\n    date_format: "yyyy-MM-dd"\n'
    config.write_text(text.replace(marker + "    max_quarantine_rate: 0.01", marker + "    max_quarantine_rate: 1.0"))
    data = resources()
    data["MimicCondition"].append(coded("dx", "c4", "nobody", "ea", "4280", 9))
    data["MimicCondition"].append(coded("dx", "c5", "pa", "ea", "4280", 99))
    results, _ = run_all(spark, repo, data)
    assert (results["diagnoses_icd"]["silver_rows"], results["diagnoses_icd"]["quarantine_rows"]) == (3, 2)
    reasons = {r["resource_id"]: r["_reasons"] for r in table(spark, repo, "diagnoses_icd", "quarantine")}
    assert "unresolved_ref:subject_id" in reasons["c4"] and "missing:subject_id" in reasons["c4"]
    assert "invalid_smallint:icd_version" in reasons["c5"]


def test_a_datetime_without_time_is_not_silently_accepted(spark, repo):
    data = resources()
    data["MimicEncounter"][1]["period"]["start"] = "2180-11-30"
    results, _ = run_all(spark, repo, data)
    assert results["admissions"]["reasons"].get("invalid_timestamp:admittime") == 1


def test_config_from_must_match_the_adapter(repo):
    config = repo / "config" / "lakehouse" / "silver.yaml"
    config.write_text(config.read_text().replace("from: [mimic_patient]\n", "from: [mimic_patient, x]\n"))
    with pytest.raises(build.SilverError, match="`from` must list"):
        build.load_config(SOURCE)


def test_evidence_has_counts_and_accounting_not_values(spark, repo):
    results, run = run_all(spark, repo)
    path = build.write_evidence(SOURCE, build.load_config(SOURCE), run, list(results.values()))
    text = path.read_text()
    assert "## FHIR adapter: row accounting" in text and "1 (poe order without pharmacy id)" in text
    assert "Toyname" not in text and "Heparin" not in text and "63323026201" not in text
