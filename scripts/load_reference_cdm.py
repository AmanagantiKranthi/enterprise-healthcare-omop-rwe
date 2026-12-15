"""Load a pre-converted OMOP CDM reference dataset (Parquet) into its PostgreSQL schema with PySpark JDBC.

Runs inside the omop-spark container (Python 3.11, Spark 3.5.8, Java 17 - the AWS Glue 5.1 line; Glue runs 3.5.6):

    docker compose -f docker/compose.yaml --profile spark run --rm spark \
        python3.11 scripts/load_reference_cdm.py --schema ref_synthea27nj

Where it sits in the approved bulk-load order (docs/runbooks/cdm_ddl_execution_order.md):
    tables (DDL) -> THIS LOAD -> PK uniqueness check -> primary keys -> indices -> foreign keys -> RI report
so the loader refuses to run when the schema already has foreign keys.

Behaviour
  - Source folder and format come from config/cdm/schemas.yaml (`load_from`). Parquet only for now.
  - Target tables must already exist (official OHDSI DDL). The loader never creates, drops or alters tables.
  - Pre-flight, for every table, before anything is written:
      * Parquet tables and target tables must be the same set,
      * Parquet columns and target columns must be the same set (matched by name),
      * no NULL in a NOT NULL target column,
      * no string longer than its varchar(n) target.
  - Columns are cast to the target types with ANSI mode on, so an overflow or a bad cast fails the load
    instead of silently becoming NULL. Decimals keep their source scale (PostgreSQL NUMERIC has no fixed scale).
  - Idempotent: all target tables are truncated in ONE statement, then appended. Re-running gives the same result.
  - JVM and Spark session time zone are UTC, so TIMESTAMP wall-clock values are stored unchanged.
  - Evidence: docs/evidence/<schema>_load.md (overwritten on every run).
  - Credentials come from the environment (compose env_file ../.env). The password is never printed or written.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG = REPO_ROOT / "config" / "cdm" / "schemas.yaml"
EVIDENCE = REPO_ROOT / "docs" / "evidence"
DEFAULT_JAR = "/opt/spark-jars/postgresql-42.7.10.jar"
IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")


class LoadError(RuntimeError):
    pass


def ident(name: str) -> str:
    if not IDENTIFIER.match(name):
        raise LoadError(f"Unsafe SQL identifier: {name!r}")
    return name


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def jdbc_settings() -> tuple[str, dict[str, str]]:
    env = os.environ
    missing = [k for k in ("POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB") if not env.get(k)]
    if missing:
        raise LoadError(f"Missing environment variables: {', '.join(missing)} (compose reads them from ../.env)")
    host = env.get("POSTGRES_HOST", "omop-postgres")
    port = env.get("POSTGRES_PORT", "5432")
    url = (f"jdbc:postgresql://{host}:{port}/{env['POSTGRES_DB']}"
           "?reWriteBatchedInserts=true&ApplicationName=load_reference_cdm")
    props = {"user": env["POSTGRES_USER"], "password": env["POSTGRES_PASSWORD"], "driver": "org.postgresql.Driver"}
    return url, props


def build_spark(jar: str):
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName("load_reference_cdm")
        .master("local[2]")
        .config("spark.jars", jar)
        .config("spark.driver.extraClassPath", jar)
        .config("spark.driver.memory", "2g")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


class Db:
    """Plain JDBC connection (through py4j) for catalogue queries, TRUNCATE and counts."""

    def __init__(self, spark, url: str, props: dict[str, str]):
        jvm = spark.sparkContext._jvm
        jprops = jvm.java.util.Properties()
        for key in ("user", "password"):
            jprops.setProperty(key, props[key])
        jvm.java.lang.Class.forName("org.postgresql.Driver")
        self.conn = jvm.java.sql.DriverManager.getConnection(url, jprops)
        meta = self.conn.getMetaData()
        self.server = f"{meta.getDatabaseProductName()} {meta.getDatabaseProductVersion()}"
        self.driver = f"{meta.getDriverName()} {meta.getDriverVersion()}"

    def rows(self, sql: str) -> list[list[str | None]]:
        statement = self.conn.createStatement()
        try:
            result = statement.executeQuery(sql)
            width = result.getMetaData().getColumnCount()
            out = []
            while result.next():
                out.append([result.getString(i) for i in range(1, width + 1)])
            return out
        finally:
            statement.close()

    def execute(self, sql: str) -> None:
        statement = self.conn.createStatement()
        try:
            statement.execute(sql)
        finally:
            statement.close()

    def close(self) -> None:
        self.conn.close()


def target_catalogue(db: Db, schema: str) -> dict[str, dict[str, dict]]:
    rows = db.rows(
        "SELECT table_name, column_name, data_type, character_maximum_length, is_nullable, ordinal_position "
        f"FROM information_schema.columns WHERE table_schema = '{schema}' ORDER BY table_name, ordinal_position"
    )
    tables: dict[str, dict[str, dict]] = {}
    for table, column, data_type, max_len, nullable, _ in rows:
        tables.setdefault(table, {})[column] = {
            "data_type": data_type,
            "max_len": int(max_len) if max_len else None,
            "nullable": nullable == "YES",
        }
    return tables


def plan_table(spark, url, props, schema, table, parquet: Path, target_cols: dict[str, dict]):
    """Read one Parquet table, check it against the target, return (dataframe, source_rows, casts)."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DecimalType

    source = spark.read.parquet(str(parquet))
    target_schema = spark.read.jdbc(url, f"{schema}.{table}", properties=props).schema
    target_types = {f.name: f.dataType for f in target_schema.fields}
    source_types = {f.name: f.dataType for f in source.schema.fields}

    missing = sorted(set(target_types) - set(source_types))
    extra = sorted(set(source_types) - set(target_types))
    if missing or extra:
        raise LoadError(f"{table}: column mismatch, missing in Parquet={missing}, not in target={extra}")

    columns, casts = [], []
    for field in target_schema.fields:  # target column order
        name, src, tgt = field.name, source_types[field.name], field.dataType
        if isinstance(src, DecimalType) and isinstance(tgt, DecimalType):
            columns.append(F.col(name))  # keep source scale; NUMERIC stores what it receives
        elif src == tgt:
            columns.append(F.col(name))
        else:
            columns.append(F.col(name).cast(tgt).alias(name))
            casts.append(f"{name}: {src.simpleString()} -> {tgt.simpleString()}")
    frame = source.select(*columns)

    # Pre-flight: NOT NULL and varchar(n) limits, one aggregation pass per table.
    checks = []
    for name, meta in target_cols.items():
        if not meta["nullable"]:
            checks.append(F.sum(F.col(name).isNull().cast("int")).alias(f"nulls__{name}"))
        if meta["max_len"]:
            checks.append(F.max(F.length(F.col(name))).alias(f"len__{name}"))
    source_rows = frame.count()
    if checks and source_rows:
        result = frame.agg(*checks).first().asDict()
        problems = []
        for key, value in result.items():
            kind, name = key.split("__", 1)
            if kind == "nulls" and value:
                problems.append(f"{name}: {value} NULL(s) in NOT NULL column")
            if kind == "len" and value and value > target_cols[name]["max_len"]:
                problems.append(f"{name}: max length {value} > varchar({target_cols[name]['max_len']})")
        if problems:
            raise LoadError(f"{table}: " + "; ".join(problems))
    return frame, source_rows, casts


def write_evidence(schema, spec, source_dir, jar, versions, results, started, seconds, status) -> Path:
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    path = EVIDENCE / f"{schema}_load.md"
    total_src = sum(r["source_rows"] for r in results)
    total_db = sum(r["db_rows"] for r in results)
    lines = [
        f"# Load evidence: `{schema}`",
        "",
        "Generated by `scripts/load_reference_cdm.py` (overwritten on every run). Times are UTC.",
        "",
        "| Item | Value |",
        "| --- | --- |",
        f"| Status | **{status}** |",
        f"| Started | {started} |",
        f"| Duration | {seconds:.1f} s |",
        f"| Source | `{spec['load_from']['source_id']}` ({spec['load_from']['format']}) |",
        f"| Source folder | `{source_dir.relative_to(REPO_ROOT).as_posix()}` |",
        f"| Target | PostgreSQL schema `{schema}` (OMOP CDM {spec.get('cdm_version', '-')}) |",
        f"| Runtime | Python {versions['python']}, Spark {versions['spark']}, Java {versions['java']} |",
        f"| JDBC driver | {versions['driver']} |",
        f"| JDBC jar | `{Path(jar).name}` sha256 `{versions['jar_sha256']}` |",
        f"| Database | {versions['server']} |",
        "| Method | TRUNCATE all target tables in one statement, then Spark JDBC append (batchsize 10000, "
        "reWriteBatchedInserts) |",
        "| Settings | ANSI casts on; JVM and session time zone UTC; decimals keep source scale |",
        f"| Tables | {len(results)} |",
        f"| Rows | source {total_src:,} / database {total_db:,} |",
        "",
        "| Table | Source rows | Database rows | Match | Casts applied | Seconds |",
        "| --- | ---: | ---: | --- | --- | ---: |",
    ]
    for r in results:
        cast_text = "<br>".join(r["casts"]) if r["casts"] else "-"
        lines.append(f"| {r['table']} | {r['source_rows']:,} | {r['db_rows']:,} | "
                     f"{'PASS' if r['source_rows'] == r['db_rows'] else 'FAIL'} | {cast_text} | {r['seconds']:.2f} |")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load a reference OMOP CDM Parquet dataset with Spark JDBC.")
    parser.add_argument("--schema", required=True)
    parser.add_argument("--jar", default=os.environ.get("OMOP_JDBC_JAR", DEFAULT_JAR))
    args = parser.parse_args(argv)

    schema = ident(args.schema)
    spec = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))["schemas"].get(schema)
    if not spec or "load_from" not in spec:
        raise LoadError(f"No `load_from` entry for schema {schema!r} in {CONFIG.relative_to(REPO_ROOT)}")
    load_from = spec["load_from"]
    if load_from["format"] != "parquet":
        raise LoadError(f"Format {load_from['format']!r} is not supported by this loader yet")
    source_dir = REPO_ROOT / load_from["path"]
    parquet_files = {p.stem.lower(): p for p in sorted(source_dir.glob("*.parquet"))}
    if not parquet_files:
        raise LoadError(f"No Parquet files in {source_dir} (run scripts/validate_sources.py to unzip)")
    jar = args.jar
    try:
        readable = Path(jar).is_file() and os.access(jar, os.R_OK)
    except OSError:  # e.g. a parent folder the current user cannot enter
        readable = False
    if not readable:
        raise LoadError(f"JDBC jar not found or not readable by this user: {jar} (rebuild the omop-spark image)")

    started = datetime.now(UTC).isoformat(timespec="seconds")
    t0 = time.perf_counter()
    url, props = jdbc_settings()
    spark = build_spark(jar)
    spark.sparkContext.setLogLevel("WARN")
    db = Db(spark, url, props)
    versions = {
        "python": sys.version.split()[0],
        "spark": spark.version,
        "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
        "driver": db.driver,
        "server": db.server,
        "jar_sha256": sha256_of(Path(jar)),
    }
    print(f"Spark {versions['spark']} | Java {versions['java']} | {versions['driver']} | {versions['server']}")

    try:
        fk_count = int(db.rows(
            "SELECT count(*) FROM pg_constraint k JOIN pg_namespace n ON n.oid = k.connamespace "
            f"WHERE n.nspname = '{schema}' AND k.contype = 'f'")[0][0])
        if fk_count:
            raise LoadError(f"{schema} already has {fk_count} foreign keys; loading is a pre-constraint step "
                            "(see docs/runbooks/cdm_ddl_execution_order.md)")

        catalogue = target_catalogue(db, schema)
        if not catalogue:
            raise LoadError(f"No tables in schema {schema}; run apply_cdm_ddl.py --step tables first")
        missing = sorted(set(catalogue) - set(parquet_files))
        extra = sorted(set(parquet_files) - set(catalogue))
        if missing or extra:
            raise LoadError(f"Table mismatch: no Parquet for {missing}; no target table for {extra}")

        print(f"Pre-flight: {len(catalogue)} tables")
        plans = {}
        for table in sorted(catalogue):
            plans[table] = plan_table(spark, url, props, schema, ident(table), parquet_files[table], catalogue[table])
        print("Pre-flight: PASS (tables, columns, NOT NULL, varchar lengths)")

        db.execute("TRUNCATE TABLE " + ", ".join(f"{schema}.{t}" for t in sorted(catalogue)))
        print(f"Truncated {len(catalogue)} tables in one statement")

        results = []
        write_props = {**props, "batchsize": "10000"}
        for table in sorted(catalogue):
            frame, source_rows, casts = plans[table]
            t_table = time.perf_counter()
            if source_rows:
                frame.write.jdbc(url, f"{schema}.{table}", mode="append", properties=write_props)
            db_rows = int(db.rows(f"SELECT count(*) FROM {schema}.{table}")[0][0])
            seconds = time.perf_counter() - t_table
            status = "PASS" if db_rows == source_rows else "FAIL"
            print(f"{status}  {table:<24} source {source_rows:>8,}  database {db_rows:>8,}  {seconds:6.2f}s")
            results.append({"table": table, "source_rows": source_rows, "db_rows": db_rows,
                            "casts": casts, "seconds": seconds})
    finally:
        db.close()

    seconds = time.perf_counter() - t0
    ok = all(r["source_rows"] == r["db_rows"] for r in results)
    status = "PASS" if ok else "FAIL"
    evidence = write_evidence(schema, spec, source_dir, jar, versions, results, started, seconds, status)
    total = sum(r["db_rows"] for r in results)
    print(f"\n{status}: {len(results)} tables, {total:,} rows in {seconds:.1f}s. Evidence -> "
          f"{evidence.relative_to(REPO_ROOT).as_posix()}")
    spark.stop()
    return 0 if ok else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except LoadError as error:
        print(f"LOAD FAILED: {error}", file=sys.stderr)
        sys.exit(2)
