"""scripts/aws_glue.py: bundle contents, upload plans and the fingerprint comparison (no AWS calls)."""

from __future__ import annotations

import importlib.util
import json
import sys
import zipfile
from io import BytesIO

import pytest

from omop_lakehouse.common.paths import repo_root


@pytest.fixture(scope="module")
def glue():
    spec = importlib.util.spec_from_file_location("aws_glue", repo_root() / "scripts" / "aws_glue.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["aws_glue"] = module
    spec.loader.exec_module(module)
    return module


def touch(path, text="x"):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def test_bundle_has_package_config_ddl_and_no_caches(glue):
    names = {p.relative_to(repo_root()).as_posix() for p in glue.bundle_files(repo_root())}
    assert "src/omop_lakehouse/common/lake.py" in names
    assert "config/lakehouse/silver.yaml" in names
    assert "sql/ddl/postgresql/rendered/cdm_mimic/01_tables.sql" in names
    assert "pyproject.toml" in names
    assert not [n for n in names if "__pycache__" in n or n.endswith(".pyc") or n.startswith("data/")]


def test_zip_is_reproducible(glue, tmp_path):
    files = [tmp_path / "b.txt", tmp_path / "a" / "c.txt"]
    for f in files:
        touch(f)
    first, second = glue.zip_bytes(tmp_path, files), glue.zip_bytes(tmp_path, list(reversed(files)))
    assert first == second
    assert zipfile.ZipFile(BytesIO(first)).namelist() == ["a/c.txt", "b.txt"]


def test_upload_plan_skips_unzipped_crc_and_extract(glue, tmp_path):
    touch(tmp_path / "data/landing/src/hosp/a.csv.gz")
    touch(tmp_path / "data/landing/src/_unzipped/big/a.csv")
    touch(tmp_path / "data/landing/_manifests/src.json")
    touch(tmp_path / "data/bronze/src/_ledger.jsonl")
    touch(tmp_path / "data/bronze/src/t/_run_id=r1/part-0.parquet")
    touch(tmp_path / "data/bronze/src/t/._SUCCESS.crc")
    touch(tmp_path / "data/bronze/src/_extract/r1_t/x.csv")
    plan = [(part, key) for _, part, key in glue.upload_plan(tmp_path, "src")]
    assert plan == [("bronze", "landing/src/hosp/a.csv.gz"), ("bronze", "landing/_manifests/src.json"),
                    ("bronze", "src/_ledger.jsonl"), ("bronze", "src/t/_run_id=r1/part-0.parquet")]


def test_vocab_plan_publishes_each_table_under_the_snapshot_run(glue, tmp_path):
    touch(tmp_path / "data/silver/vocab/_snapshot.json", json.dumps({"run_id": "s1"}))
    touch(tmp_path / "data/silver/vocab/maps_to/part-0.parquet")
    touch(tmp_path / "data/silver/vocab/maps_to/.part-0.parquet.crc")
    touch(tmp_path / "data/silver/vocab/stcm/part-0.parquet")
    run_id, plan, tables = glue.vocab_plan(tmp_path)
    assert (run_id, tables) == ("s1", ["maps_to", "stcm"])
    assert [key for _, _, key in plan] == ["vocab/maps_to/run=s1/part-0.parquet", "vocab/stcm/run=s1/part-0.parquet",
                                          "vocab/_snapshot.json"]


def test_fingerprints_and_compare(glue):
    local = glue.fingerprints("| Code | package SHA-256 `5a76a82c74293cd8` |\n"
                              "| person | 100 | 100 | `0504fc282d834351` |\n"
                              "| cdm_source | 1 | 1 | `9ed517d0f47a3bfe` |\n"
                              "| Run id | `20261204T134648Z-f69fbc61` |")
    assert local == {"person": "0504fc282d834351", "cdm_source": "9ed517d0f47a3bfe"}
    aws = {"person": "0504fc282d834351", "cdm_source": "0000000000000000"}
    assert glue.compare(local, aws) == (1, 2, ["cdm_source"])


def test_keymap_plan_labels_by_content(glue, tmp_path):
    touch(tmp_path / "data/omop/cdm_x/_keymaps/visit/part-0.parquet", "v1")
    touch(tmp_path / "data/omop/cdm_x/_keymaps/visit/.part-0.parquet.crc")
    touch(tmp_path / "data/omop/cdm_x/_keymaps/person/part-0.parquet", "p1")
    label, plan, names = glue.keymap_plan(tmp_path, "cdm_x")
    assert names == ["person", "visit"] and label.startswith("local-")
    assert [key for _, _, key in plan] == [f"cdm_x/_keymaps/person/run={label}/part-0.parquet",
                                          f"cdm_x/_keymaps/visit/run={label}/part-0.parquet"]
    assert glue.keymap_plan(tmp_path, "cdm_x")[0] == label
    touch(tmp_path / "data/omop/cdm_x/_keymaps/visit/part-0.parquet", "v2")
    assert glue.keymap_plan(tmp_path, "cdm_x")[0] != label
