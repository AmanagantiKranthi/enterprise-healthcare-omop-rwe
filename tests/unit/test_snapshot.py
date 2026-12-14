"""common/snapshot.py: committing, checking and reading Silver snapshots (audit M2). Synthetic tables only."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from omop_lakehouse.common import snapshot


def publish(spark, repo: Path, table: str, run_id: str, rows: int = 2) -> dict:
    """A published Silver table the way silver.build leaves it: Parquet + _lineage.json."""
    path = repo / "data" / "silver" / "demo" / table
    spark.range(rows).write.mode("overwrite").parquet(str(path))
    (path / "_lineage.json").write_text(json.dumps({"silver_run_id": run_id, "silver_rows": rows,
                                                    "fingerprint": f"fp-{table}-{run_id}"}))
    return snapshot.table_entry(version=run_id, fingerprint=f"fp-{table}-{run_id}", rows=rows, quarantine_rows=0,
                                bronze=["B1"], validated_against={}, built_by=run_id)


def manifest(snapshot_id: str, tables: dict) -> dict:
    return {"snapshot_id": snapshot_id, "source": "demo", "created_at": "2026-12-14T00:00:00+00:00",
            "tables": tables}


@pytest.fixture
def repo(tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    (tmp_path / "data" / "silver" / "demo").mkdir(parents=True)
    return tmp_path


def test_commit_writes_the_manifest_then_the_pointer(spark, repo):
    assert snapshot.current("demo") is None
    m = manifest("R1", {"patients": publish(spark, repo, "patients", "R1")})
    snapshot.commit("demo", m)
    folder = repo / "data" / "silver" / "demo" / "_snapshots"
    assert sorted(p.name for p in folder.iterdir()) == ["R1.json", "_current.json"]
    assert snapshot.current("demo") == m and snapshot.load("demo", "R1") == m
    snapshot.commit("demo", manifest("R2", m["tables"]))
    assert snapshot.current("demo")["snapshot_id"] == "R2" and snapshot.load("demo", "R1") == m


def test_problems_name_missing_tables_and_stale_parent_versions():
    child = snapshot.table_entry(version="R2", fingerprint="f", rows=1, quarantine_rows=0, bronze=[],
                                 validated_against={"patients": "R1"}, built_by="R2")
    parent = snapshot.table_entry(version="R3", fingerprint="f", rows=1, quarantine_rows=0, bronze=[],
                                  validated_against={}, built_by="R3")
    found = snapshot.problems(manifest("R3", {"admissions": child, "patients": parent}),
                              ["patients", "admissions", "labevents"])
    assert found == ["tables missing from the snapshot: ['labevents']",
                     "admissions was checked against patients R1, the snapshot has patients R3 (rebuild admissions)"]
    assert snapshot.problems(manifest("R3", {"patients": parent}), ["patients"]) == []


def test_read_returns_every_table_of_a_consistent_snapshot(spark, repo):
    tables = {t: publish(spark, repo, t, "R1") for t in ("patients", "admissions")}
    snapshot.commit("demo", manifest("R1", tables))
    frames, lineage, info = snapshot.read(spark, "demo", ("patients", "admissions"))
    assert sorted(frames) == ["admissions", "patients"] and frames["patients"].count() == 2
    assert lineage["admissions"] == {"silver_run_id": "R1", "silver_rows": 2, "fingerprint": "fp-admissions-R1"}
    assert info == {"snapshot_id": "R1", "created_at": "2026-12-14T00:00:00+00:00", "consistent": True,
                    "problems": []}


def test_snapshot_mismatch_is_rejected_and_can_be_overridden(spark, repo):
    """Acceptance test 'snapshot mismatch rejection': a table published after the snapshot (for example a run that
    stopped between publishing and committing) is not read silently."""
    tables = {t: publish(spark, repo, t, "R1") for t in ("patients", "admissions")}
    snapshot.commit("demo", manifest("R1", tables))
    publish(spark, repo, "admissions", "R2", rows=3)
    with pytest.raises(snapshot.SnapshotError, match="admissions: the published table is run R2") as error:
        snapshot.read(spark, "demo", ("patients", "admissions"))
    assert "--allow-snapshot-mismatch" in str(error.value)
    frames, lineage, info = snapshot.read(spark, "demo", ("patients", "admissions"), allow_mismatch=True)
    assert frames["admissions"].count() == 3 and lineage["admissions"]["silver_run_id"] == "R2"
    assert info["consistent"] is False and info["problems"][0].startswith("admissions: the published table is run R2")


def test_read_without_a_snapshot_or_table_fails_even_with_the_override(spark, repo):
    with pytest.raises(snapshot.SnapshotError, match="no Silver snapshot for demo"):
        snapshot.read(spark, "demo", ("patients",))
    snapshot.commit("demo", manifest("R1", {"patients": publish(spark, repo, "patients", "R1")}))
    with pytest.raises(snapshot.SnapshotError, match="labevents: no published Silver table"):
        snapshot.read(spark, "demo", ("patients", "labevents"), allow_mismatch=True)
    with pytest.raises(snapshot.SnapshotError, match="snapshot 'R9' of demo not found"):
        snapshot.read(spark, "demo", ("patients",), snapshot_id="R9")


def test_unknown_format_is_refused():
    with pytest.raises(snapshot.SnapshotError, match="unknown table format"):
        snapshot.table_entry(version="R1", fingerprint="f", rows=1, quarantine_rows=0, bronze=[],
                             validated_against={}, built_by="R1", fmt="csv")
