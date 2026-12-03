"""Run context: run id, git commit from .git files, JSON log lines, manifest."""

from __future__ import annotations

import json
import re

import pytest

from omop_lakehouse.common.runlog import RunContext, git_commit, new_run_id

SHA = "9806b87480bd000a6399fdf6457201e81cff2fc0"


def test_run_id_format():
    assert re.fullmatch(r"\d{8}T\d{6}Z-[0-9a-f]{8}", new_run_id())


@pytest.mark.parametrize("layout", ["loose", "packed", "detached"])
def test_git_commit(tmp_path, layout):
    git = tmp_path / ".git"
    (git / "refs" / "heads").mkdir(parents=True)
    if layout == "detached":
        (git / "HEAD").write_text(SHA + "\n")
    else:
        (git / "HEAD").write_text("ref: refs/heads/main\n")
        if layout == "loose":
            (git / "refs" / "heads" / "main").write_text(SHA + "\n")
        else:
            (git / "packed-refs").write_text(f"# pack-refs\n{SHA} refs/heads/main\n")
    assert git_commit(tmp_path) == SHA


def test_git_commit_missing(tmp_path):
    assert git_commit(tmp_path) is None


def test_manifest_and_log(tmp_path):
    run = RunContext("unit", log_dir=tmp_path)
    with run.step("count", source="x") as rec:
        rec["outputs"]["rows"] = 3
    with pytest.raises(ZeroDivisionError), run.step("broken"):
        _ = 1 / 0
    path = run.finish("failed")
    manifest = json.loads(path.read_text())
    assert manifest["run_id"] == run.run_id and manifest["status"] == "failed"
    assert [s["status"] for s in manifest["steps"]] == ["succeeded", "failed"]
    assert manifest["steps"][0]["outputs"] == {"rows": 3} and manifest["steps"][0]["inputs"] == {"source": "x"}
    assert "ZeroDivisionError" in manifest["steps"][1]["error"]
    lines = [json.loads(line) for line in (tmp_path / f"{run.run_id}.log").read_text().splitlines()]
    assert all(line["run_id"] == run.run_id for line in lines)
    assert {"step started", "step failed", "run finished"} <= {line["msg"] for line in lines}
