"""Reconciliation of an OMOP CDM built by this project against its source (config/quality/reconciliation.yaml).

Usage (Spark container):
    python3.11 -m omop_lakehouse.quality.reconcile --source mimic_iv_demo

Checks, each a number compared with its expected value:
  1. Expected values from earlier, independent evidence (Week 1 row counts, Week 2 mapping-rate projection).
  2. A second implementation in SQL, run inside PostgreSQL on the staging schema (landing files loaded with COPY,
     all TEXT) and the vocabulary tables, compared with the CDM row by row (EXCEPT ALL both ways): IDs, values,
     dates, concept mapping and the C-1 ID order. The SQL is portable (CAST, NULLIF, LEAST, EXCEPT ALL), so the unit
     tests run it in Spark SQL.
  3. Copies and reruns: PostgreSQL content = Parquet content = the fingerprint recorded at build time, and every
     rebuild from the same inputs with the same code gave the same tables (data/_runs/ manifests).
Evidence (counts only): docs/evidence/reconciliation_<source>.md.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import DataFrame, SparkSession

from omop_lakehouse.common import jdbc
from omop_lakehouse.common.paths import layer_path, repo_root, runs_dir
from omop_lakehouse.common.runlog import RunContext, utc_now
from omop_lakehouse.common.spark import get_spark
from omop_lakehouse.omop import build, cdm_ddl

SqlReader = Callable[[str], DataFrame]
TableReader = Callable[[str, str], DataFrame]

DESCRIPTIONS = {
    "person_ids_differ": "person_id set vs staging patients.subject_id (both directions)",
    "person_values_differ": "year of birth, gender, source values, first-admission race vs staging",
    "visit_ids_differ": "visit_occurrence_id set vs staging admissions.hadm_id (both directions)",
    "visit_values_differ": "person, start/end date and time, visit class, source value, preceding visit vs staging",
    "condition_rows_differ": "every condition row recomputed in SQL (mapping, dates, status, type, C-1 ID order)",
    "observation_periods_differ": "first/last visit date per person, id = person_id, type 32828 vs staging",
    "cdm_source_vocabulary_differs": "cdm_source.vocabulary_version vs vocabulary 'None' row",
}


def load_config(source: str) -> dict[str, Any]:
    config = yaml.safe_load((repo_root() / "config" / "quality" / "reconciliation.yaml").read_text(encoding="utf-8"))
    cfg = config["sources"][source]
    for key in ("cdm_schema", "staging_schema", "vocab_schema"):
        jdbc.check_identifier(cfg[key])
    return cfg


def queries(cdm: str, stg: str, voc: str) -> dict[str, str]:
    """One SQL statement per check, each returning one row with column n."""
    cdm, stg, voc = (jdbc.check_identifier(name) for name in (cdm, stg, voc))
    start = "LEAST(CAST(NULLIF(a.edregtime, '') AS timestamp), CAST(a.admittime AS timestamp))"
    end = "CAST(NULLIF(a.dischtime, '') AS timestamp)"
    mapping = f"""
WITH src AS (
  SELECT d.hadm_id, CAST(d.subject_id AS int) AS person_id, d.seq_num, d.icd_code, d.icd_version,
         c.concept_id AS source_concept_id
  FROM {stg}.diagnoses_icd d
  LEFT JOIN {voc}.concept c
    ON c.vocabulary_id = CASE d.icd_version WHEN '9' THEN 'ICD9CM' WHEN '10' THEN 'ICD10CM' END
   AND REPLACE(c.concept_code, '.', '') = TRIM(d.icd_code)),
maps AS (
  SELECT r.concept_id_1, t.concept_id AS target_id, t.domain_id
  FROM {voc}.concept_relationship r JOIN {voc}.concept t ON t.concept_id = r.concept_id_2
  WHERE r.relationship_id = 'Maps to' AND r.invalid_reason IS NULL AND t.standard_concept = 'S'
    AND t.invalid_reason IS NULL)"""
    count = {t: f"SELECT count(*) AS n FROM {cdm}.{t}" for t in build.TABLES}
    return {
        **{f"rows_{t}": sql for t, sql in count.items()},
        "condition_concept_0": f"SELECT count(*) AS n FROM {cdm}.condition_occurrence WHERE condition_concept_id = 0",
        "source_diagnoses": f"SELECT count(*) AS n FROM {stg}.diagnoses_icd",
        "visits_er_and_inpatient": f"SELECT count(*) AS n FROM {cdm}.visit_occurrence WHERE visit_concept_id = 262",
        "routed_other_domains": f"""{mapping}
SELECT count(*) AS n FROM src s JOIN maps m ON m.concept_id_1 = s.source_concept_id WHERE m.domain_id <> 'Condition'""",
        "extra_one_to_many": f"""{mapping}
SELECT (SELECT count(*) FROM src s LEFT JOIN maps m ON m.concept_id_1 = s.source_concept_id)
     - (SELECT count(*) FROM src) AS n""",
        "person_ids_differ": f"""
SELECT (SELECT count(*) FROM (SELECT person_id FROM {cdm}.person
                              EXCEPT SELECT CAST(subject_id AS int) FROM {stg}.patients) x)
     + (SELECT count(*) FROM (SELECT CAST(subject_id AS int) FROM {stg}.patients
                              EXCEPT SELECT person_id FROM {cdm}.person) y) AS n""",
        "person_values_differ": f"""
WITH f AS (
  SELECT a.subject_id, a.race,
         ROW_NUMBER() OVER (PARTITION BY a.subject_id ORDER BY CAST(a.admittime AS timestamp),
                            CAST(a.hadm_id AS int)) AS k
  FROM {stg}.admissions a)
SELECT count(*) AS n
FROM {stg}.patients s
JOIN {cdm}.person p ON p.person_id = CAST(s.subject_id AS int)
LEFT JOIN f ON f.subject_id = s.subject_id AND f.k = 1
WHERE p.year_of_birth <> CAST(s.anchor_year AS int) - CAST(s.anchor_age AS int)
   OR p.gender_concept_id <> CASE s.gender WHEN 'F' THEN 8532 WHEN 'M' THEN 8507 ELSE 0 END
   OR p.gender_source_value IS DISTINCT FROM s.gender
   OR p.person_source_value <> s.subject_id
   OR p.race_source_value IS DISTINCT FROM f.race""",
        "visit_ids_differ": f"""
SELECT (SELECT count(*) FROM (SELECT visit_occurrence_id FROM {cdm}.visit_occurrence
                              EXCEPT SELECT CAST(hadm_id AS int) FROM {stg}.admissions) x)
     + (SELECT count(*) FROM (SELECT CAST(hadm_id AS int) FROM {stg}.admissions
                              EXCEPT SELECT visit_occurrence_id FROM {cdm}.visit_occurrence) y) AS n""",
        "visit_values_differ": f"""
WITH p AS (
  SELECT CAST(a.hadm_id AS int) AS id,
         LAG(CAST(a.hadm_id AS int)) OVER (PARTITION BY a.subject_id ORDER BY {start}, CAST(a.hadm_id AS int)) AS prev
  FROM {stg}.admissions a)
SELECT count(*) AS n
FROM {stg}.admissions a
JOIN {cdm}.visit_occurrence v ON v.visit_occurrence_id = CAST(a.hadm_id AS int)
JOIN p ON p.id = v.visit_occurrence_id
WHERE v.person_id <> CAST(a.subject_id AS int)
   OR v.visit_start_datetime IS DISTINCT FROM {start}
   OR v.visit_start_date IS DISTINCT FROM CAST({start} AS date)
   OR v.visit_end_datetime IS DISTINCT FROM {end}
   OR v.visit_end_date IS DISTINCT FROM CAST({end} AS date)
   OR v.visit_concept_id <> CASE WHEN NULLIF(a.edregtime, '') IS NULL THEN 9201 ELSE 262 END
   OR v.visit_source_value IS DISTINCT FROM a.admission_type
   OR v.preceding_visit_occurrence_id IS DISTINCT FROM p.prev""",
        "condition_rows_differ": f"""{mapping},
expected AS (
  SELECT ROW_NUMBER() OVER (ORDER BY CAST(s.hadm_id AS int), CAST(s.seq_num AS int), CAST(s.icd_version AS int),
                            s.icd_code, COALESCE(m.target_id, 0)) AS id,
         s.person_id, CAST(s.hadm_id AS int) AS visit_id, s.seq_num, s.icd_code,
         COALESCE(s.source_concept_id, 0) AS source_concept_id, COALESCE(m.target_id, 0) AS concept_id,
         CASE WHEN s.seq_num = '1' THEN 32902 ELSE 32908 END AS status_id, 32821 AS type_id,
         CAST({start} AS date) AS start_date, CAST({end} AS date) AS end_date
  FROM src s
  JOIN {stg}.admissions a ON a.hadm_id = s.hadm_id
  LEFT JOIN maps m ON m.concept_id_1 = s.source_concept_id
  WHERE m.target_id IS NULL OR m.domain_id = 'Condition'),
actual AS (
  SELECT condition_occurrence_id AS id, person_id, visit_occurrence_id AS visit_id,
         condition_status_source_value AS seq_num, condition_source_value AS icd_code,
         condition_source_concept_id AS source_concept_id, condition_concept_id AS concept_id,
         condition_status_concept_id AS status_id, condition_type_concept_id AS type_id,
         condition_start_date AS start_date, condition_end_date AS end_date
  FROM {cdm}.condition_occurrence)
SELECT (SELECT count(*) FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) x)
     + (SELECT count(*) FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) y) AS n""",
        "observation_periods_differ": f"""
WITH ev AS (
  SELECT CAST(a.subject_id AS int) AS person_id, MIN(CAST({start} AS date)) AS start_date,
         MAX(CAST(COALESCE({end}, {start}) AS date)) AS end_date
  FROM {stg}.admissions a GROUP BY CAST(a.subject_id AS int)),
op AS (
  SELECT person_id, observation_period_start_date AS start_date, observation_period_end_date AS end_date
  FROM {cdm}.observation_period)
SELECT (SELECT count(*) FROM (SELECT * FROM ev EXCEPT ALL SELECT * FROM op) x)
     + (SELECT count(*) FROM (SELECT * FROM op EXCEPT ALL SELECT * FROM ev) y)
     + (SELECT count(*) FROM {cdm}.observation_period
        WHERE observation_period_id <> person_id OR period_type_concept_id <> 32828) AS n""",
        "cdm_source_vocabulary_differs": f"""
SELECT count(*) AS n FROM {cdm}.cdm_source
WHERE vocabulary_version IS DISTINCT FROM (SELECT vocabulary_version FROM {voc}.vocabulary
                                           WHERE vocabulary_id = 'None')""",
    }


def copies(spark: SparkSession, schema: str, read_table: TableReader) -> list[dict[str, Any]]:
    """Fingerprint recorded at build time = fingerprint of the Parquet files = fingerprint of the PostgreSQL table."""
    rows = []
    for table in build.TABLES:
        path = layer_path("omop", schema, table)
        recorded = json.loads((path / "_lineage.json").read_text(encoding="utf-8"))["fingerprint"]
        parquet = build.fingerprint(spark.read.parquet(str(path)))
        database = build.fingerprint(cdm_ddl.conform(read_table(schema, table), schema, table))
        rows.append({"table": table, "recorded": recorded, "parquet": parquet, "database": database,
                     "ok": recorded == parquet == database})
    return rows


def reruns(source: str) -> dict[str, Any]:
    """Successful builds grouped by (code, inputs): within a group every table except cdm_source (it carries the run
    date and commit) must have the same fingerprint."""
    groups: dict[str, list[dict[str, str]]] = {}
    for path in sorted(runs_dir().glob("*.manifest.json")):
        manifest = json.loads(path.read_text(encoding="utf-8"))
        if manifest.get("pipeline") != f"omop_{source}" or manifest.get("status") != "succeeded":
            continue
        steps = {s["step"]: s for s in manifest["steps"]}
        if "parquet" not in steps or "inputs" not in steps:
            continue
        key = json.dumps({"code": manifest["code_sha256"], "inputs": steps["inputs"]["outputs"]}, sort_keys=True)
        tables = {t: v["fingerprint"] for t, v in steps["parquet"]["outputs"].items() if t != "cdm_source"}
        groups.setdefault(key, []).append(tables)
    repeated = [g for g in groups.values() if len(g) > 1]
    return {"builds": sum(len(g) for g in groups.values()), "groups_with_reruns": len(repeated),
            "reruns_compared": sum(len(g) - 1 for g in repeated),
            "reruns_differ": sum(1 for g in repeated for tables in g[1:] if tables != g[0])}


def run_reconcile(spark: SparkSession, source: str, *, read_sql: SqlReader, read_table: TableReader,
                  run: RunContext | None = None) -> tuple[dict[str, Any], RunContext]:
    run = run or RunContext(f"reconcile_{source}")
    cfg = load_config(source)
    checks: list[dict[str, Any]] = []
    with run.step("sql_checks", cdm=cfg["cdm_schema"], staging=cfg["staging_schema"]) as record:
        for name, sql in queries(cfg["cdm_schema"], cfg["staging_schema"], cfg["vocab_schema"]).items():
            actual = int(read_sql(sql).first()["n"])
            expected = cfg["expected"].get(name, {"value": 0, "basis": DESCRIPTIONS.get(name, "")})
            checks.append({"check": name, "expected": int(expected["value"]), "actual": actual,
                           "basis": expected["basis"], "ok": actual == int(expected["value"])})
        record["metrics"] = {c["check"]: c["actual"] for c in checks}
    with run.step("copies_and_reruns") as record:
        copy_rows = copies(spark, cfg["cdm_schema"], read_table)
        rerun = reruns(source)
        record["metrics"] = {"copies": copy_rows, "reruns": rerun}
    checks.append({"check": "tables_whose_copies_differ", "expected": 0,
                   "actual": sum(not r["ok"] for r in copy_rows), "ok": all(r["ok"] for r in copy_rows),
                   "basis": "fingerprint at build time = Parquet files = PostgreSQL table"})
    checks.append({"check": "reruns_with_different_tables", "expected": 0, "actual": rerun["reruns_differ"],
                   "ok": rerun["reruns_differ"] == 0,
                   "basis": f"{rerun['reruns_compared']} rebuild(s) compared with an earlier build from the same "
                            "code and inputs"})
    unknown = sorted(set(cfg["expected"]) - {c["check"] for c in checks})
    if unknown:
        raise ValueError(f"expected values without a check: {unknown}")
    status = "PASS" if all(c["ok"] for c in checks) else "FAIL"
    return {"status": status, "schema": cfg["cdm_schema"], "checks": checks, "copies": copy_rows,
            "reruns": rerun}, run


def write_evidence(source: str, run: RunContext, result: dict[str, Any]) -> Path:
    passed = sum(c["ok"] for c in result["checks"])
    lines = [
        f"# Reconciliation: `{result['schema']}` from `{source}`", "",
        f"Generated by `omop_lakehouse.quality.reconcile` at {utc_now()} (UTC), overwritten on every run. Counts and "
        "fingerprints only.", "",
        "| Item | Value |", "| --- | --- |",
        f"| Status | **{result['status']}** ({passed}/{len(result['checks'])} checks) |",
        f"| Run id | `{run.run_id}` (manifest `data/_runs/{run.run_id}.manifest.json`) |",
        f"| Code | package SHA-256 `{run.code_sha256[:16]}`; git HEAD at run time "
        f"`{(run.git_commit or 'unknown')[:12]}` |",
        "| Method | expected values from earlier evidence; a second implementation in SQL on the staging schema "
        "(COPY-loaded landing files) compared row by row; copies and reruns by fingerprint |", "",
        "| Check | Expected | Actual | Basis | Result |", "| --- | ---: | ---: | --- | --- |"]
    lines += [f"| `{c['check']}` | {c['expected']:,} | {c['actual']:,} | {c['basis']} | "
              f"{'PASS' if c['ok'] else 'FAIL'} |" for c in result["checks"]]
    lines += ["", "| CDM table | Fingerprint at build | Parquet | PostgreSQL |", "| --- | --- | --- | --- |"]
    lines += [f"| {r['table']} | `{r['recorded']}` | `{r['parquet']}` | `{r['database']}` |" for r in result["copies"]]
    rr = result["reruns"]
    lines += ["", f"Reruns: {rr['builds']} successful builds in `data/_runs/`, {rr['groups_with_reruns']} group(s) "
              f"with the same code and inputs, {rr['reruns_compared']} rebuild(s) compared, "
              f"{rr['reruns_differ']} with different tables."]
    path = repo_root() / "docs" / "evidence" / f"reconciliation_{source}.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(lines) + "\n")
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Reconcile the OMOP CDM with its source.")
    parser.add_argument("--source", required=True)
    args = parser.parse_args(argv)
    spark = get_spark(f"reconcile_{args.source}", jdbc=True)
    result, run = run_reconcile(spark, args.source, read_sql=lambda sql: jdbc.read_query(spark, sql),
                                read_table=lambda schema, table: jdbc.read_table(spark, schema, table))
    for c in result["checks"]:
        verdict = "PASS" if c["ok"] else "FAIL"
        print(f"{verdict}  {c['check']:<30} expected {c['expected']:>6,}  actual {c['actual']:>6,}")
    evidence = write_evidence(args.source, run, result)
    manifest = run.finish("succeeded" if result["status"] == "PASS" else "failed")
    passed = sum(c["ok"] for c in result["checks"])
    print(f"\n{result['status']}: {passed}/{len(result['checks'])} checks. Evidence -> "
          f"{evidence.relative_to(repo_root()).as_posix()}; run manifest -> "
          f"{manifest.relative_to(repo_root()).as_posix()}")
    spark.stop()
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
