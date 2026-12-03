"""The pipeline's Spark settings are in force (UTC, ANSI) and JDBC needs the pinned jar."""

from __future__ import annotations

import pytest

from omop_lakehouse.common.spark import get_spark


def test_session_settings(spark):
    conf = spark.conf
    assert conf.get("spark.sql.session.timeZone") == "UTC"
    assert conf.get("spark.sql.ansi.enabled") == "true"
    assert conf.get("spark.sql.parquet.outputTimestampType") == "TIMESTAMP_MICROS"


def test_ansi_cast_fails_loudly(spark):
    with pytest.raises(Exception, match="CAST_INVALID_INPUT|cannot be cast"):
        spark.sql("SELECT CAST('not a number' AS INT)").collect()


def test_bad_datetime_text_gives_null_not_an_error(spark):
    row = spark.sql("SELECT try_to_timestamp('2150-1-1 10:00:00', 'yyyy-MM-dd HH:mm:ss') AS t").collect()[0]
    assert row["t"] is None


def test_timestamps_stay_utc(spark):
    row = spark.sql("SELECT CAST(TIMESTAMP '2150-01-01 23:30:00' AS DATE) AS d").collect()[0]
    assert str(row["d"]) == "2150-01-01"


def test_jdbc_requires_jar(monkeypatch):
    monkeypatch.delenv("OMOP_JDBC_JAR", raising=False)
    with pytest.raises(RuntimeError, match="JDBC jar not found"):
        get_spark("x", master="local[1]", jdbc=True)
