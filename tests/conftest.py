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


def pytest_runtest_setup(item: pytest.Item) -> None:
    """Tests marked `postgres` need a throwaway PostgreSQL (OMOP_TEST_PG=1 and the POSTGRES_* variables). Without it
    they are skipped locally; in CI (GitHub Actions sets CI=true) they are an error, so the integration tests cannot
    silently stop running."""
    if item.get_closest_marker("postgres") is None or os.environ.get("OMOP_TEST_PG") == "1":
        return
    if os.environ.get("CI") == "true":
        pytest.fail("PostgreSQL integration test without OMOP_TEST_PG=1 in CI", pytrace=False)
    pytest.skip("needs a throwaway PostgreSQL (OMOP_TEST_PG=1)")
