"""Shared pytest fixtures. Spark runs locally (local[1]) with the pipeline's own session settings."""

from __future__ import annotations

import os

import pytest

from omop_lakehouse.common.spark import get_spark


@pytest.fixture(scope="session")
def spark():
    # OMOP_TEST_PG=1: the database integration tests also run, so the session needs the JDBC jar
    session = get_spark("omop-lakehouse-tests", master="local[1]", jdbc=os.environ.get("OMOP_TEST_PG") == "1")
    yield session
    session.stop()
