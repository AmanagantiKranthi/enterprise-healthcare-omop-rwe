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
# - Memory (Week 4): in local mode the driver also runs every task, and Spark's default driver heap (1g) ran out in
#   long sessions with the Week 4 event queries (two builds and a reconciliation in one test session spent their time
#   in garbage collection). 3g by default (the container allows 6g; SPARK_DRIVER_MEMORY overrides it), and the
#   in-memory status store keeps fewer finished queries (each keeps its plan). Ignored where the cluster sets them
#   (AWS Glue).
# - Phase C (CMS DE-SynPUF, 11.5 million rows, carrier files with 142 columns): SPARK_SHUFFLE_PARTITIONS raises the
#   shuffle partitions (default 8) so each task holds less; with SPARK_MASTER=local[4] fewer tasks run at once. The
#   heap must stay well below the container's 6g limit (heap + off-heap + Python workers): 4g, not 5g.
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
    "spark.sql.ui.retainedExecutions": "50",
    "spark.ui.retainedJobs": "200",
    "spark.ui.retainedStages": "200",
}


def get_spark(app_name: str, *, master: str | None = None, jdbc: bool = False,
              extra_conf: dict[str, str] | None = None) -> SparkSession:
    """Create or reuse the session. `jdbc=True` adds the pgJDBC jar the image pins (env OMOP_JDBC_JAR)."""
    builder = SparkSession.builder.appName(app_name).master(master or os.environ.get("SPARK_MASTER", "local[*]"))
    conf = {**BASE_CONF, "spark.driver.memory": os.environ.get("SPARK_DRIVER_MEMORY", "3g")}
    if os.environ.get("SPARK_SHUFFLE_PARTITIONS"):      # large sources (Phase C claims): smaller shuffle blocks
        conf["spark.sql.shuffle.partitions"] = os.environ["SPARK_SHUFFLE_PARTITIONS"]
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
