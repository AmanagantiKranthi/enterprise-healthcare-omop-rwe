"""Shared pytest fixtures. Spark runs locally (local[1]) with the pipeline's own session settings."""

from __future__ import annotations

import os

import pytest

from omop_lakehouse.common.spark import delta_jars, get_spark


@pytest.fixture(scope="session")
def spark():
    # OMOP_TEST_PG=1: the database integration tests also run, so the session needs the JDBC jar
    session = get_spark("omop-lakehouse-tests", master="local[1]", jdbc=os.environ.get("OMOP_TEST_PG") == "1")
    yield session
    session.stop()


def pytest_runtest_setup(item: pytest.Item) -> None:
    """Tests marked `postgres` need a throwaway PostgreSQL (OMOP_TEST_PG=1 and the POSTGRES_* variables); tests
    marked `delta` need the Delta Lake jars (OMOP_DELTA_JARS, set in the omop-spark image). Without them they are
    skipped locally; in CI (GitHub Actions sets CI=true) they are an error, so they cannot silently stop running."""
    if item.get_closest_marker("postgres") is not None and os.environ.get("OMOP_TEST_PG") != "1":
        if os.environ.get("CI") == "true":
            pytest.fail("PostgreSQL integration test without OMOP_TEST_PG=1 in CI", pytrace=False)
        pytest.skip("needs a throwaway PostgreSQL (OMOP_TEST_PG=1)")
    if item.get_closest_marker("delta") is not None and not delta_jars():
        if os.environ.get("CI") == "true":
            pytest.fail("Delta Lake test without OMOP_DELTA_JARS in CI", pytrace=False)
        pytest.skip("needs the Delta Lake jars (OMOP_DELTA_JARS)")
