"""The official OMOP CDM DDL (rendered per schema, sql/ddl/postgresql/rendered/<schema>/01_tables.sql) as the output
contract of the transforms: column order, types, NOT NULL and varchar lengths."""

from __future__ import annotations

import re
from dataclasses import dataclass
from functools import cache

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from omop_lakehouse.common.paths import repo_root

TABLE_BLOCK = re.compile(r"CREATE TABLE \w+\.(\w+) \((.*?)\);", re.S)
COLUMN_DEF = re.compile(r'^\s*"?(\w+)"?\s+([A-Za-z]+(?:\(\d+\))?)\s+(NOT NULL|NULL)\s*,?\s*$', re.M)
SPARK_TYPES = {"integer": "int", "bigint": "bigint", "date": "date", "timestamp": "timestamp", "text": "string",
               "varchar": "string", "numeric": "decimal(38,10)", "float": "double"}


@dataclass(frozen=True)
class CdmColumn:
    name: str
    sql_type: str
    spark_type: str
    not_null: bool
    max_length: int | None


@cache
def tables(schema: str) -> dict[str, tuple[CdmColumn, ...]]:
    path = repo_root() / "sql" / "ddl" / "postgresql" / "rendered" / schema / "01_tables.sql"
    result: dict[str, tuple[CdmColumn, ...]] = {}
    for table, body in TABLE_BLOCK.findall(path.read_text(encoding="utf-8")):
        columns = []
        for name, sql_type, null in COLUMN_DEF.findall(body):
            base = sql_type.split("(")[0].lower()
            if base not in SPARK_TYPES:
                raise ValueError(f"{schema}.{table}.{name}: unsupported DDL type {sql_type}")
            length = int(sql_type.split("(")[1].rstrip(")")) if base == "varchar" else None
            columns.append(CdmColumn(name.lower(), sql_type, SPARK_TYPES[base], null == "NOT NULL", length))
        result[table.lower()] = tuple(columns)
    return result


def columns(schema: str, table: str) -> tuple[CdmColumn, ...]:
    found = tables(schema).get(table)
    if not found:
        raise ValueError(f"table {schema}.{table} is not in the rendered DDL")
    return found


def conform(df: DataFrame, schema: str, table: str) -> DataFrame:
    """Exactly the DDL columns, in DDL order, with the DDL types; a missing or extra column is an error."""
    cols = columns(schema, table)
    names = [c.name for c in cols]
    missing = [n for n in names if n not in df.columns]
    extra = [n for n in df.columns if n not in names]
    if missing or extra:
        raise ValueError(f"{table}: missing columns {missing}, unexpected columns {extra}")
    return df.select(*[F.col(c.name).cast(c.spark_type).alias(c.name) for c in cols])


def violations(df: DataFrame, schema: str, table: str) -> dict[str, int]:
    """Rows that PostgreSQL would reject: NULL in a NOT NULL column, text longer than its varchar length."""
    checks = []
    for c in columns(schema, table):
        if c.not_null:
            checks.append(F.sum(F.col(c.name).isNull().cast("int")).alias(f"not_null:{c.name}"))
        if c.max_length:
            checks.append(F.sum((F.length(c.name) > c.max_length).cast("int")).alias(f"too_long:{c.name}"))
    row = df.agg(*checks).first()
    return {key: int(row[key] or 0) for key in row.asDict() if row[key]}
