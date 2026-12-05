"""common/lake.py: local paths stay as before; on S3 a run writes run=<id>/ and publishes with a pointer."""

from __future__ import annotations

import json
import os

import pytest

from omop_lakehouse.common import lake
from omop_lakehouse.common.paths import layer_path
from omop_lakehouse.common.publish import staging_dir


class FakeS3:
    """The few S3 calls lake.py makes, on a dict of key -> bytes per bucket."""

    def __init__(self):
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(self, Bucket, Key, Body):  # noqa: N803 - boto3 argument names
        self.objects[(Bucket, Key)] = Body

    def get_object(self, Bucket, Key):  # noqa: N803
        data = self.objects[(Bucket, Key)]
        return {"Body": type("B", (), {"read": lambda self: data})()}

    def list_objects_v2(self, Bucket, Prefix, MaxKeys=1000, Delimiter=None):  # noqa: N803
        keys = sorted(k for b, k in self.objects if b == Bucket and k.startswith(Prefix))
        if Delimiter:
            folders = sorted({Prefix + k[len(Prefix):].split(Delimiter)[0] + Delimiter
                              for k in keys if Delimiter in k[len(Prefix):]})
            return {"CommonPrefixes": [{"Prefix": f} for f in folders]}
        keys = keys[:MaxKeys]
        return {"KeyCount": len(keys), "Contents": [{"Key": k} for k in keys]}

    def get_paginator(self, name):
        fake = self
        return type("P", (), {"paginate": lambda self, Bucket, Prefix: [fake.list_objects_v2(Bucket, Prefix)]})()

    def delete_objects(self, Bucket, Delete):  # noqa: N803
        for o in Delete["Objects"]:
            self.objects.pop((Bucket, o["Key"]), None)

    def keys(self, bucket):
        return sorted(k for b, k in self.objects if b == bucket)


@pytest.fixture
def local_repo(tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    monkeypatch.delenv("OMOP_LAKE", raising=False)
    return tmp_path


@pytest.fixture
def s3(monkeypatch):
    monkeypatch.setenv("OMOP_LAKE", "s3")
    monkeypatch.setenv("OMOP_S3_PREFIX", "omop-lakehouse-dev")
    monkeypatch.setenv("OMOP_S3_SUFFIX", "111122223333")
    fake = FakeS3()
    lake.set_s3_client(fake)
    yield fake
    lake.set_s3_client(None)


def test_local_locations_are_the_existing_paths(local_repo):
    assert lake.root("silver", "src") == str(layer_path("silver", "src"))
    assert lake.staged("omop", "cdm_x", "person", "r1") == str(staging_dir("omop", "cdm_x", "r1") / "person")
    assert lake.staged("omop", "cdm_x", "_keymaps/person", "r1") == str(
        staging_dir("omop", "cdm_x", "r1") / "_keymaps" / "person")
    assert lake.work("omop", "cdm_x", "r1") == str(staging_dir("omop", "cdm_x", "r1") / "_work")
    assert lake.data_location("data/bronze/src/t/batch=1") == str(local_repo / "data/bronze/src/t/batch=1")


def test_local_publish_swaps_folders_and_cleanup_removes_staging(local_repo):
    for run in ("r1", "r2"):
        staged = lake.staged("silver", "src", "t", run)
        os.makedirs(staged)
        lake.write_text(lake.join(staged, "part.txt"), run)
        lake.publish("silver", "src", "t", run)
        lake.cleanup("silver", "src", run, ["t"])
    assert lake.read_text(lake.join(lake.published("silver", "src", "t"), "part.txt")) == "r2"
    assert not staging_dir("silver", "src", "r2").exists()
    assert lake.published("silver", "src", "missing") is None


def test_s3_locations(s3):
    assert lake.root("quarantine", "src") == "s3://omop-lakehouse-dev-silver-111122223333/quarantine/src"
    assert lake.staged("omop", "cdm_x", "person", "r1") == "s3://omop-lakehouse-dev-cdm-111122223333/cdm_x/person/run=r1"
    assert lake.data_location("data/bronze/src/t/batch=1") == "s3://omop-lakehouse-dev-bronze-111122223333/src/t/batch=1"
    assert lake.work("omop", "cdm_x", "r1") == "s3://omop-lakehouse-dev-artifacts-111122223333/scratch/omop/cdm_x/r1"
    with pytest.raises(ValueError):
        lake.data_location("docs/evidence/x.md")


def test_s3_publish_keeps_current_and_previous_run(s3):
    bucket = "omop-lakehouse-dev-silver-111122223333"
    for run in ("r1", "r2", "r3"):
        lake.write_text(lake.join(lake.staged("silver", "src", "t", run), "part-0.parquet"), run)
        lake.publish("silver", "src", "t", run)
    assert lake.published("silver", "src", "t") == f"s3://{bucket}/src/t/run=r3"
    assert json.loads(lake.read_text(f"s3://{bucket}/src/t/_current.json"))["previous_run_id"] == "r2"
    assert s3.keys(bucket) == ["src/t/_current.json", "src/t/run=r2/part-0.parquet", "src/t/run=r3/part-0.parquet"]


def test_s3_cleanup_removes_unpublished_runs_and_scratch_only(s3):
    silver = "omop-lakehouse-dev-silver-111122223333"
    lake.write_text(lake.join(lake.staged("silver", "src", "t", "r1"), "p"), "x")
    lake.publish("silver", "src", "t", "r1")
    lake.write_text(lake.join(lake.staged("silver", "src", "u", "r1"), "p"), "x")   # staged, gate failed
    lake.write_text(lake.join(lake.work("silver", "src", "r1"), "w"), "x")
    lake.cleanup("silver", "src", "r1", ["t", "u"])
    assert s3.keys(silver) == ["src/t/_current.json", "src/t/run=r1/p"]
    assert s3.keys("omop-lakehouse-dev-artifacts-111122223333") == []
    assert lake.published("silver", "src", "u") is None
