# ADR-003: Local runtime pinned for AWS Glue parity

- Status: Accepted (2026-12-02); AWS target to be confirmed by the Glue 5.1 vs 6.0 ADR
- Deciders: project owner

## Context

- The machine's default `python` is 3.15.0; Python 3.12.10 is also installed.
- Only JDK 21 is installed; Spark 3.5 supports Java 8, 11 and 17.
- AWS Glue 5.1 documentation lists Python 3.11, Spark 3.5.6 and Java 17.
- PySpark 3.5.6 package classifiers list Python up to 3.11.
- Native Spark on Windows needs extra Hadoop binaries (winutils.exe, hadoop.dll).

Options considered: (1) slim project Docker image, (2) official AWS Glue 5.0 image
`public.ecr.aws/glue/aws-glue-libs:5`, (3) native PySpark on Windows.

## Decision

- **Spark runs in a slim project image** `omop-spark:3.5.6-py3.11` (`docker/spark/Dockerfile`):
  Python 3.11 + Eclipse Temurin 17 JRE + PySpark 3.5.6, matching Glue 5.1. Nothing Spark-related is
  installed on Windows; the machine's JDK 21 and `JAVA_HOME` stay unchanged.
- **Host tooling** (downloads, validation, small utilities) runs in `.venv` on Python 3.12.10,
  created with `py -3.12 -m venv .venv`. All code stays 3.11-compatible
  (`requires-python >=3.11,<3.13`, ruff `target-version = py311`).
- The official Glue 5.0 image may be used later as a cross-check; it is not the default.
- No runtime upgrade without a recorded test.

## Evidence

- Smoke test `scripts/spark_smoke_test.py` passed 5/5 checks on Python 3.11 + Spark 3.5.6 +
  Java 17.0.13 in the Claude cloud workspace (2026-12-02), before the image was built locally.
- Local container `omop-spark:3.5.6-py3.11` on the project machine (2026-12-02): smoke test
  PASS 5/5 — Python 3.11, Spark 3.5.6, Java 17.0.21.1, Parquet round-trip on the Windows bind mount,
  and `patients.csv.gz` read with 100 rows / 100 distinct `subject_id`.

## Follow-up

- Base images use floating tags (`eclipse-temurin:17-jre`, `python:3.11-slim-bookworm`); the Java
  patch level already differs between the cloud test (17.0.13) and the local build (17.0.21.1).
  Pin both by digest before Week 3 ETL work so every build is reproducible.

## Open item

Before AWS deployment, an ADR compares Glue 5.1 and Glue 6.0 (Python, Spark, PySpark, Java).
