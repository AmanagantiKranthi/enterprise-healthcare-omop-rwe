# ADR-003: Local runtime pinned for AWS Glue parity

- Status: Accepted (2026-12-02); AWS target to be confirmed by the Glue 5.1 vs 6.0 ADR
- Deciders: project owner

## Context

- The machine's default `python` is 3.15.0; Python 3.12.10 is also installed.
- Only JDK 21 is installed; Spark 3.5 supports Java 8, 11 and 17.
- AWS Glue 5.0 / 5.1 documentation lists Python 3.11, Spark 3.5.x and Java 17.

## Decision

- Project interpreter: Python 3.12.10 in `.venv` (`py -3.12 -m venv .venv`). Code stays
  3.11-compatible (`requires-python >=3.11,<3.13`, ruff `target-version = py311`).
- Spark: PySpark 3.5.x pinned in `.venv` (not yet installed).
- Java: a project-scoped JDK 17 for Spark; machine-wide JDK 21 and `JAVA_HOME` stay unchanged.
- `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` point at `.venv` so Spark workers cannot pick up
  Python 3.15 from PATH.
- No runtime upgrade without a recorded test.

## Open item

Before AWS deployment, an ADR compares Glue 5.1 and Glue 6.0 (Python, Spark, PySpark, Java).
