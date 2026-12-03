"""Shared pytest fixtures. Spark runs locally (local[1]) with the pipeline's own session settings."""

from __future__ import annotations

import pytest

from omop_lakehouse.common.spark import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark("omop-lakehouse-tests", master="local[1]")
    yield session
    session.stop()
