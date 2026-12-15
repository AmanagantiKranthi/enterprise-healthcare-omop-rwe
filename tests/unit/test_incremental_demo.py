"""The incremental demo (TASK 04 checkpoint 3): deliveries made from Sample 1-shaped archives, and the check of a
pipeline run against the expected outcome. The archives here are tiny and synthetic, with the real column layout."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import shutil
import zipfile
from datetime import date, timedelta
from pathlib import Path

import pytest

from omop_lakehouse.common import snapshot
from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.ingestion import bronze
from omop_lakehouse.omop.claims_build import TABLES
from omop_lakehouse.quality import incremental_demo as demo
from omop_lakehouse.silver import build

CONFIG = Path(__file__).resolve().parents[2] / "config" / "lakehouse"
ARCHIVES = {"beneficiary_summary_2008": "DE1_0_2008_Beneficiary_Summary_File_Sample_1.zip",
            "beneficiary_summary_2009": "DE1_0_2009_Beneficiary_Summary_File_Sample_1.zip",
            "beneficiary_summary_2010": "DE1_0_2010_Beneficiary_Summary_File_Sample_1.zip",
            "inpatient_claims": "DE1_0_2008_to_2010_Inpatient_Claims_Sample_1.zip",
            "outpatient_claims": "DE1_0_2008_to_2010_Outpatient_Claims_Sample_1.zip",
            "carrier_claims_a": "DE1_0_2008_to_2010_Carrier_Claims_Sample_1A.zip",
            "carrier_claims_b": "DE1_0_2008_to_2010_Carrier_Claims_Sample_1B.zip",
            "prescription_drug_events": "DE1_0_2008_to_2010_Prescription_Drug_Events_Sample_1.zip"}
PERSONS = [f"P{i:03d}" for i in range(1, 9)]
CHOSEN = sorted(PERSONS, key=lambda p: hashlib.sha256(p.encode()).hexdigest())[:6]     # what make(persons=6) takes


def ymd(day: date) -> str:
    return day.strftime("%Y%m%d")


def sample_rows(table: str) -> list[dict[str, str]]:
    if table.startswith("beneficiary"):
        return [{"desynpuf_id": p, "bene_birth_dt": "19400101", "bene_sex_ident_cd": "1"} for p in PERSONS]
    if table in demo.INCREMENTAL:
        base = 1000 if table == "inpatient_claims" else 5000
        rows = []
        for i in range(36):                     # 12 claims a year, persons in turn, the last two not chosen
            start = date(2008 + i // 12, 1 + i % 12, 3)
            rows.append({"desynpuf_id": PERSONS[i % 8], "clm_id": str(base + i), "segment": "1",
                         "clm_from_dt": ymd(start), "clm_thru_dt": ymd(start + timedelta(days=2)),
                         "clm_pmt_amt": "100.0"})
        rows.append({"desynpuf_id": PERSONS[0], "clm_id": str(base + 99), "segment": "1"})   # no dates
        return rows
    key, day, base = (("pde_id", "srvc_dt", 7000) if table == "prescription_drug_events" else
                      ("clm_id", "clm_from_dt", 8000 if table.endswith("_a") else 9000))
    return [{"desynpuf_id": p, key: str(base + i), day: "20090105"} for i, p in enumerate(PERSONS)]


@pytest.fixture
def repo(tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    shutil.copytree(CONFIG, tmp_path / "config" / "lakehouse")
    columns = build.load_config("cms_desynpuf_sample1")["tables"]
    folder = tmp_path / "data" / "landing" / "cms_desynpuf_sample1"
    folder.mkdir(parents=True)
    for table, name in ARCHIVES.items():
        header = list(columns[table]["columns"])
        text = io.StringIO()
        writer = csv.writer(text, lineterminator="\r\n")
        writer.writerow([c.upper() for c in header])
        writer.writerows([[row.get(c, "") for c in header] for row in sample_rows(table)])
        with zipfile.ZipFile(folder / name, "w") as archive:
            archive.writestr(name.replace(".zip", ".csv"), text.getvalue())
    return tmp_path


def deliveries(repo: Path, source: str = demo.SOURCE) -> list[str]:
    return sorted(p.name for p in (repo / "data" / "landing" / source / "deliveries").iterdir())


def read(repo: Path, delivery: str, table: str) -> list[dict[str, str]]:
    path = repo / "data" / "landing" / demo.SOURCE / "deliveries" / delivery / f"{table}.csv"
    return list(csv.DictReader(path.open(encoding="utf-8", newline="")))


def test_make_writes_the_deliveries_and_the_expected_outcome(repo):
    assert demo.make(persons=6, every=3, upto="D003") == {"D001": "written", "D002": "written", "D003": "written",
                                                          "R001": "written"}
    assert deliveries(repo) == ["D001", "D002", "D003"] and deliveries(repo, demo.REFERENCE) == ["R001"]
    expected = json.loads((repo / "data" / "landing" / demo.SOURCE / "expected.json").read_text())
    assert demo.make(persons=6, every=3) == {"D001": "unchanged", "D002": "unchanged", "D003": "unchanged",
                                             "D004": "written", "D005": "written", "D006": "written",
                                             "R001": "unchanged"}
    assert deliveries(repo) == ["D001", "D002", "D003", "D004", "D005", "D006"]
    # 36 claims a table (and one without dates, of P001), those of the 6 chosen persons kept
    chosen_claims = sum(PERSONS[i % 8] in CHOSEN for i in range(36)) + (PERSONS[0] in CHOSEN)
    assert expected["final_rows"]["inpatient_claims"] == chosen_claims
    assert expected["final_rows"]["beneficiary_summary_2008"] == 6
    for table in demo.INCREMENTAL:
        held, corrected = expected["held_back"][table], expected["corrected"][table]
        assert held and corrected
        d = {k: v["tables"].get(table) for k, v in expected["deliveries"].items()}
        assert d["D001"]["rows"] + d["D002"]["rows"] + d["D003"]["rows"] + held == expected["final_rows"][table]
        assert d["D005"]["merge"] == {"inserted": held, "corrected": corrected, "unchanged": 0, "stale": 0,
                                      "late_arriving": held, "quarantined": 0}
        assert d["D006"]["merge"]["stale"] == corrected == d["D006"]["rows"]
        # the wrong first version, the correction and the older extract of the same claims
        first = {r["CLM_ID"]: r["CLM_THRU_DT"] for r in read(repo, "D002", table)}
        right = {r["CLM_ID"]: r["CLM_THRU_DT"] for r in read(repo, "D005", table) if r["CLM_ID"] in first}
        older = {r["CLM_ID"]: r["CLM_THRU_DT"] for r in read(repo, "D006", table)}
        assert set(right) == set(older) and len(right) == corrected
        for clm_id, thru in right.items():
            assert (demo.shifted(thru, 1), demo.shifted(thru, 2)) == (first[clm_id], older[clm_id])
        # nothing of the persons not chosen
        assert {r["DESYNPUF_ID"] for k in ("D001", "D002", "D003") for r in read(repo, k, table)} <= set(CHOSEN)
    d3, d4 = (expected["deliveries"][k]["tables"] for k in ("D003", "D004"))
    assert d4["outpatient_claims"] == {"rows": d3["outpatient_claims"]["rows"], "bronze": "skipped",
                                       "sha256": d3["outpatient_claims"]["sha256"], "same_as": "D003"}
    assert d4["inpatient_claims"]["merge"]["unchanged"] == expected["deliveries"]["D002"]["tables"][
        "inpatient_claims"]["rows"] == sum(PERSONS[i % 8] in CHOSEN for i in range(12, 24))
    assert read(repo, "D004", "inpatient_claims") == read(repo, "D002", "inpatient_claims")[::-1]
    root = repo / "data" / "landing" / demo.SOURCE / "deliveries"
    resent, sent = (root / d / "outpatient_claims.csv" for d in ("D004", "D003"))
    assert resent.read_bytes() == sent.read_bytes()
    assert json.loads((root / "D006" / "delivery.json").read_text())["extracted_at"] < json.loads(
        (root / "D005" / "delivery.json").read_text())["extracted_at"]
    # deliveries are only added: other options, or a changed delivery, are refused
    with pytest.raises(demo.DemoError, match="other options"):
        demo.make(persons=5, every=3)
    (root / "D002" / "delivery.json").write_text("{}")
    (repo / "data" / "landing" / demo.SOURCE / "expected.json").unlink()
    with pytest.raises(demo.DemoError, match="D002 already exists with other files"):
        demo.make(persons=6, every=3)


def test_make_needs_held_back_and_corrected_claims(repo):
    with pytest.raises(demo.DemoError, match="held-back and .* corrected claims"):
        demo.make(persons=1, every=50)
    with pytest.raises(demo.DemoError, match="--upto must be one of"):
        demo.make(persons=6, every=3, upto="D9")
    # Sample 1 splits the carrier claims over two files by beneficiary: a sample can miss one of them
    folder = repo / "data" / "landing" / "cms_desynpuf_sample1"
    header = list(build.load_config("cms_desynpuf_sample1")["tables"]["carrier_claims_b"]["columns"])
    text = io.StringIO()
    writer = csv.writer(text, lineterminator="\r\n")
    writer.writerow([c.upper() for c in header])
    writer.writerows([[p if c == "desynpuf_id" else "" for c in header] for p in PERSONS if p not in CHOSEN])
    with zipfile.ZipFile(folder / ARCHIVES["carrier_claims_b"], "w") as archive:
        archive.writestr("b.csv", text.getvalue())
    with pytest.raises(demo.DemoError, match=r"no rows of the chosen beneficiaries in \['carrier_claims_b'\]"):
        demo.make(persons=6, every=3)
    (folder / ARCHIVES["carrier_claims_a"]).unlink()
    with pytest.raises(demo.DemoError, match=r"archives not found for \['carrier_claims_a'\]"):
        demo.make()


def pipeline(spark, repo: Path, source: str, tables=None) -> None:
    results, run = bronze.run_bronze(spark, source, run=RunContext(f"bronze_{source}", log_dir=repo / "runs"))
    assert {r["status"] for r in results} <= {"ingested", "skipped"}, results
    results, _ = build.run_silver(spark, source, tables=tables,
                                  run=RunContext(f"silver_{source}", log_dir=repo / "runs"))
    assert {r["status"] for r in results} == {"PASS"}, [(r["table"], r.get("note")) for r in results]


def fake_cdm(repo: Path, schema: str, source: str, change: str | None = None) -> None:
    """The CDM tables' lineage files as claims_build writes them (the build itself is tested elsewhere)."""
    current = snapshot.current(source)
    for name in TABLES:
        folder = repo / "data" / "omop" / schema / name
        folder.mkdir(parents=True, exist_ok=True)
        fingerprint = f"{name}-{schema}" if name == "cdm_source" else ("changed" if name == change else name)
        info = {"rows": 3, "fingerprint": fingerprint,
                "inputs": {"silver_snapshot": {"snapshot_id": current["snapshot_id"], "consistent": True}}}
        (folder / "_lineage.json").write_text(json.dumps(info))


@pytest.mark.delta
def test_the_pipeline_meets_the_expected_outcome(spark, repo):
    demo.make(persons=6, every=3, upto="D003")
    pipeline(spark, repo, demo.SOURCE)
    first = snapshot.current(demo.SOURCE)
    demo.make(persons=6, every=3)
    pipeline(spark, repo, demo.SOURCE, list(demo.INCREMENTAL))
    pipeline(spark, repo, demo.SOURCE, list(demo.INCREMENTAL))      # nothing new: no batch, no commit
    pipeline(spark, repo, demo.REFERENCE)
    fake_cdm(repo, demo.SCHEMA, demo.SOURCE)
    fake_cdm(repo, demo.REFERENCE_SCHEMA, demo.REFERENCE)

    ok, report = demo.check(spark)
    areas = ("bronze", "merges", "snapshots", "silver", "cdm", "inputs")
    assert ok, [r for area in areas for r in report[area] if not (r["ok"] if isinstance(r, dict) else r[-1])]
    commits = demo.delta_commits(demo.SOURCE, "inpatient_claims")
    assert [(c["version"], c["operation"]) for c in commits] == [
        (0, "WRITE"), (1, "MERGE"), (2, "MERGE"), (3, "SET TBLPROPERTIES"), (4, "MERGE"), (5, "SET TBLPROPERTIES")]
    assert [c["version"] for c in demo.delta_commits(demo.SOURCE, "outpatient_claims")] == [0, 1, 2, 3, 4]
    snapshots = {s["snapshot_id"]: s for s in report["snapshots"]}
    assert len(snapshots) == 3 and {s["read_back"] for s in snapshots.values()} == {"readable"}
    stage_1 = json.loads((repo / "data" / "landing" / demo.SOURCE / "expected.json").read_text())["stage_1_rows"]
    assert snapshots[first["snapshot_id"]]["tables"] == {t: (2, stage_1[t]) for t in demo.INCREMENTAL}
    text = demo.write_evidence(ok, report).read_text()
    assert "| Result | PASS: 0 difference(s) from the expected outcome |" in text
    assert ("| D004 | outpatient_claims | skipped (same file as D003) | not in the ledger; D003 has the same "
            "SHA-256 | ok |") in text
    assert "| cdm_source (build time; rows only) |" in text

    # a full Silver run republishes the Parquet tables: the earlier snapshots can no longer be read as committed
    pipeline(spark, repo, demo.SOURCE)
    fake_cdm(repo, demo.SCHEMA, demo.SOURCE, change="person")
    ok, report = demo.check(spark)
    assert [s["read_back"][:53] for s in report["snapshots"]] == [
        "not readable: beneficiary_summary_2008: the published"] * 3 + ["readable"]
    assert not ok and report["differences"] == 4
    assert "| Result | FAIL: 4 difference(s)" in demo.write_evidence(ok, report).read_text()
    assert demo.main(["check"]) == 1


def test_check_needs_the_expected_outcome(repo, capsys):
    assert demo.main(["check"]) == 1
    assert "expected.json not found (run make first)" in capsys.readouterr().err
