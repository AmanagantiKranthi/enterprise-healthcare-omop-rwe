"""JDBC connection settings come only from the environment."""

from __future__ import annotations

import pytest

from omop_lakehouse.common.jdbc import check_identifier, connection


def test_identifier_check():
    assert check_identifier("cdm_mimic") == "cdm_mimic"
    for bad in ["cdm_mimic; drop table x", "CDM", "1abc", "a-b"]:
        with pytest.raises(ValueError):
            check_identifier(bad)


def test_connection_from_env(monkeypatch):
    for key, value in {"POSTGRES_USER": "u", "POSTGRES_PASSWORD": "not-a-real-secret", "POSTGRES_DB": "omop",
                       "POSTGRES_HOST": "omop-postgres", "POSTGRES_PORT": "5432"}.items():
        monkeypatch.setenv(key, value)
    url, props = connection()
    assert url == "jdbc:postgresql://omop-postgres:5432/omop?reWriteBatchedInserts=true"
    assert props["user"] == "u" and props["driver"] == "org.postgresql.Driver"
    assert "not-a-real-secret" not in url


def test_connection_requires_env(monkeypatch):
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    with pytest.raises(RuntimeError, match="POSTGRES_PASSWORD"):
        connection()
