"""Spark runtime smoke test (runs inside the omop-spark container).

Checks, in order:
  1. Runtime versions match the Glue 5.1 pins: Python 3.11, Spark 3.5.6, Java 17.
  2. A DataFrame round-trip: write Parquet to data/silver/_smoke_test, read it back, compare.
  3. Spark can read real landing data: hosp/patients.csv.gz from the MIMIC-IV demo has 100 rows.

Usage (repository root):
    docker compose -f docker/compose.yaml --profile spark run --rm spark python3.11 scripts/spark_smoke_test.py
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

REPO_ROOT = Path(__file__).resolve().parents[1]
SMOKE_DIR = REPO_ROOT / "data" / "silver" / "_smoke_test"
PATIENTS = REPO_ROOT / "data" / "landing" / "mimic_iv_demo" / "hosp" / "patients.csv.gz"

EXPECTED = {"python": "3.11", "spark": "3.5.6", "java_major": "17"}


def check(label: str, ok: bool, detail: str) -> bool:
    print(f"{'PASS' if ok else 'FAIL'}  {label:<34} {detail}")
    return ok


def main() -> int:
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("omop-spark-smoke-test")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    results = []

    python_version = f"{sys.version_info.major}.{sys.version_info.minor}"
    java_version = spark.sparkContext._jvm.java.lang.System.getProperty("java.version")
    results.append(check("Python version", python_version == EXPECTED["python"], python_version))
    results.append(check("Spark version", spark.version == EXPECTED["spark"], spark.version))
    results.append(
        check("Java version", java_version.split(".")[0] == EXPECTED["java_major"], java_version)
    )

    rows = [(1, "condition", 3), (2, "drug", 5), (3, "condition", 7), (4, "measurement", 11)]
    df = spark.createDataFrame(rows, "id INT, domain STRING, value INT")
    shutil.rmtree(SMOKE_DIR, ignore_errors=True)
    df.write.mode("overwrite").partitionBy("domain").parquet(str(SMOKE_DIR))
    back = spark.read.parquet(str(SMOKE_DIR))
    totals = {r["domain"]: r["total"] for r in back.groupBy("domain").agg(F.sum("value").alias("total")).collect()}
    results.append(
        check(
            "Parquet write/read round-trip",
            back.count() == 4 and totals == {"condition": 10, "drug": 5, "measurement": 11},
            f"rows={back.count()} totals={dict(sorted(totals.items()))}",
        )
    )
    shutil.rmtree(SMOKE_DIR, ignore_errors=True)

    if PATIENTS.exists():
        patients = spark.read.option("header", True).csv(str(PATIENTS))
        count = patients.count()
        distinct = patients.select("subject_id").distinct().count()
        results.append(
            check("Read MIMIC demo patients.csv.gz", count == 100 and distinct == 100,
                  f"rows={count} distinct subject_id={distinct}")
        )
    else:
        results.append(check("Read MIMIC demo patients.csv.gz", False, f"missing: {PATIENTS}"))

    spark.stop()
    passed = all(results)
    print(f"\nResult: {'PASS' if passed else 'FAIL'} ({sum(results)}/{len(results)} checks)")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
