"""Persistent surrogate keys (ADR-007 decision CK-1): source key text -> OMOP integer ID, stable across rebuilds.

A key map is a Parquet table (`key` string, `id` int) under data/omop/<schema>/_keymaps/<name>/. Keys already in
the map keep their ID; new keys get the next IDs in sorted key order, so the same input always gives the same IDs
and a new delivery never renumbers earlier rows. The build reads the maps, extends them in memory, and writes them
only together with the CDM tables (after the gates pass), so a failed run leaves the maps unchanged.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from omop_lakehouse.common import lake
from omop_lakehouse.common.paths import layer_path

SCHEMA = "key string, id int"


def map_path(schema: str, name: str) -> Path:
    return layer_path("omop", schema) / "_keymaps" / name


def table(name: str) -> str:
    """The key map's table name under its CDM schema (lake locations)."""
    return f"_keymaps/{name}"


def read(spark: SparkSession, schema: str, name: str) -> DataFrame:
    path = lake.published("omop", schema, table(name))
    if path is not None:
        return spark.read.parquet(path).select("key", "id")
    return spark.createDataFrame([], SCHEMA)


def ordered_ids(df: DataFrame, order: list[str], name: str, offset: int = 0) -> DataFrame:
    """offset + 1..n over a total sort order (the order columns must be unique together and not NULL).

    The numbering runs in the JVM on the sort keys alone (one sorted partition that spills to disk when it is
    large), then the IDs are joined back on the keys: no Python round trip, and the result does not depend on
    partitioning, so the same input gives the same IDs."""
    keys = df.select(*order).distinct()
    numbered = keys.withColumn(name, (F.row_number().over(Window.orderBy(*order)) + F.lit(offset)).cast("int"))
    return df.join(numbered, order, "inner")


def extend(spark: SparkSession, schema: str, name: str, keys: DataFrame) -> DataFrame:
    """The key map with every key of `keys` (column `key`): existing IDs kept, new keys numbered after the
    largest existing ID in key order."""
    existing = read(spark, schema, name)
    new = keys.select(F.col("key").cast("string")).where(F.col("key").isNotNull()).distinct().join(
        existing.select("key"), "key", "left_anti")
    top = existing.agg(F.max("id").alias("m")).first()["m"] or 0
    return existing.unionByName(ordered_ids(new, ["key"], "id", offset=int(top)).select("key", "id"))


def lookup(df: DataFrame, keymap: DataFrame, key: F.Column | str, name: str) -> DataFrame:
    """Adds column `name` = the ID of `key` (NULL when the key is NULL)."""
    column = F.col(key) if isinstance(key, str) else key
    ids = keymap.select(F.col("key").alias(f"_{name}_key"), F.col("id").alias(name))
    return df.withColumn(f"_{name}_key", column.cast("string")).join(ids, f"_{name}_key", "left").drop(
        f"_{name}_key")
