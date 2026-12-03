"""Spark session for the pipeline, with the same settings in the container, in tests and (later) on AWS Glue."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

# Settings every job relies on:
# - UTC everywhere: session time zone and JVM default, so DATE/TIMESTAMP values never shift with the host.
# - ANSI mode: an invalid cast fails the job instead of silently becoming NULL.
# - Parquet timestamps as INT64 microseconds (readable by Redshift and Athena); INT96 is legacy.
# - Dynamic partition overwrite: rewriting one partition never deletes the others (idempotent reruns).
# - Datetime parsing with the Spark 3 parser only (CORRECTED): with the default (EXCEPTION) even try_to_timestamp
#   raises on text such as '2150-1-1' instead of returning NULL, so Silver could not quarantine the row.
BASE_CONF = {
    "spark.sql.session.timeZone": "UTC",
    "spark.driver.extraJavaOptions": "-Duser.timezone=UTC",
    "spark.executor.extraJavaOptions": "-Duser.timezone=UTC",
    "spark.sql.ansi.enabled": "true",
    "spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS",
    "spark.sql.sources.partitionOverwriteMode": "dynamic",
    "spark.sql.legacy.timeParserPolicy": "CORRECTED",
    "spark.sql.shuffle.partitions": "8",
    "spark.ui.enabled": "false",
}


def get_spark(app_name: str, *, master: str | None = None, jdbc: bool = False,
              extra_conf: dict[str, str] | None = None) -> SparkSession:
    """Create or reuse the session. `jdbc=True` adds the pgJDBC jar the image pins (env OMOP_JDBC_JAR)."""
    builder = SparkSession.builder.appName(app_name).master(master or os.environ.get("SPARK_MASTER", "local[*]"))
    conf = dict(BASE_CONF)
    if jdbc:
        jar = os.environ.get("OMOP_JDBC_JAR")
        if not jar or not os.path.isfile(jar):
            raise RuntimeError(f"JDBC jar not found (OMOP_JDBC_JAR={jar!r}); run inside the omop-spark container")
        conf["spark.jars"] = jar
    conf.update(extra_conf or {})
    for key, value in conf.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
