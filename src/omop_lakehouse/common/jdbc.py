"""PostgreSQL access from Spark (pgJDBC 42.7.10, pinned in the image). Credentials come from the environment only
(the compose service reads the git-ignored .env); they are never logged."""

from __future__ import annotations

import os
import re

from pyspark.sql import DataFrame, SparkSession

IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")


def check_identifier(name: str) -> str:
    if not IDENTIFIER.match(name):
        raise ValueError(f"unsafe SQL identifier: {name!r}")
    return name


def connection() -> tuple[str, dict[str, str]]:
    missing = [k for k in ("POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB") if not os.environ.get(k)]
    if missing:
        raise RuntimeError(f"missing environment variables: {', '.join(missing)} (see .env)")
    host = os.environ.get("POSTGRES_HOST", "omop-postgres")
    port = os.environ.get("POSTGRES_PORT", "5432")
    url = f"jdbc:postgresql://{host}:{port}/{os.environ['POSTGRES_DB']}?reWriteBatchedInserts=true"
    props = {"user": os.environ["POSTGRES_USER"], "password": os.environ["POSTGRES_PASSWORD"],
             "driver": "org.postgresql.Driver"}
    return url, props


def read_table(spark: SparkSession, schema: str, table: str) -> DataFrame:
    url, props = connection()
    return spark.read.jdbc(url, f"{check_identifier(schema)}.{check_identifier(table)}", properties=props)


def read_query(spark: SparkSession, sql: str, *, fetchsize: int = 10000) -> DataFrame:
    """Rows of one SELECT run by PostgreSQL (the filter is pushed to the database, not applied in Spark)."""
    url, props = connection()
    return (spark.read.format("jdbc").option("url", url).option("query", sql)
            .option("fetchsize", str(fetchsize)).options(**props).load())


def execute(spark: SparkSession, statements: list[str]) -> None:
    """Run SQL statements (DDL/DML without result sets) in ONE transaction on the driver's JDBC connection: all of
    them are committed, or none. Spark has no API for this; the pgJDBC driver is registered the way Spark's own
    JDBC source does it, so the jar given by OMOP_JDBC_JAR is used."""
    url, props = connection()
    jvm = spark.sparkContext._jvm
    jvm.org.apache.spark.sql.execution.datasources.jdbc.DriverRegistry.register(props["driver"])
    jprops = jvm.java.util.Properties()
    for key, value in props.items():
        jprops.setProperty(key, value)
    conn = jvm.java.sql.DriverManager.getConnection(url, jprops)
    try:
        conn.setAutoCommit(False)
        statement = conn.createStatement()
        for sql in statements:
            statement.execute(sql)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def write_table(df: DataFrame, schema: str, table: str, *, truncate_first: bool, batchsize: int = 10000) -> None:
    """Append into an existing table (the official DDL defines it). `truncate_first` empties it in the same call:
    Spark issues TRUNCATE, then inserts; the table definition is never dropped or re-created by Spark."""
    url, props = connection()
    mode = "overwrite" if truncate_first else "append"
    (df.write.mode(mode).option("truncate", "true").option("batchsize", str(batchsize))
       .jdbc(url, f"{check_identifier(schema)}.{check_identifier(table)}", properties=props))
