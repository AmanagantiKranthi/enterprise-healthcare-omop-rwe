"""Shared fixtures for the OMOP tests: a tiny typed Silver + vocabulary snapshot (no real patient data)."""

from __future__ import annotations

import pytest
from omop_fixture import prepare_repo, silver_frames, write_silver

from omop_lakehouse.omop import cdm_ddl


@pytest.fixture(scope="session")
def silver(spark):
    return silver_frames(spark)


@pytest.fixture
def omop_repo(spark, tmp_path, monkeypatch, silver):
    yield prepare_repo(spark, tmp_path, silver, monkeypatch)
    cdm_ddl.tables.cache_clear()


@pytest.fixture(name="write_silver")
def write_silver_fixture():
    """Writes Silver tables (with _lineage.json) and a vocabulary snapshot into a temporary repository."""
    return write_silver
