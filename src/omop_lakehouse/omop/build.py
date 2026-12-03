"""OMOP CDM build: Silver + vocabulary snapshot → OMOP CDM 5.4 tables (Parquet and PostgreSQL).

Usage (Spark container):
    python3.11 -m omop_lakehouse.omop.build --source mimic_iv_demo
    python3.11 -m omop_lakehouse.omop.build --source mimic_iv_demo --skip-database

Steps: inputs (Silver tables with their lineage, the vocabulary snapshot) → transforms from the reviewed specs →
gates on the new tables (DDL columns and types, NOT NULL, varchar lengths, primary keys, foreign keys inside the CDM,
observation-period coverage, condition routing) → Parquet written under _staging, read back, swapped in →
PostgreSQL, atomic: Spark writes shadow tables in <schema>_load, then one transaction empties the CDM schema (this
ETL owns it) and copies them in, parents before children; row counts compared with the Parquet files.
Evidence (counts only): docs/evidence/omop_<schema>.md.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from omop_lakehouse.common import jdbc
from omop_lakehouse.common.paths import layer_path, repo_root
from omop_lakehouse.common.publish import drop_staging, publish, staging_dir
from omop_lakehouse.common.runlog import RunContext, utc_now
from omop_lakehouse.common.spark import get_spark
from omop_lakehouse.common.specs import load_spec
from omop_lakehouse.omop import cdm_ddl, transforms

TABLES = ("cdm_source", "person", "observation_period", "visit_occurrence", "condition_occurrence")  # FK order
SILVER_TABLES = ("patients", "admissions", "diagnoses_icd")
PRIMARY_KEYS = {"person": "person_id", "observation_period": "observation_period_id",
                "visit_occurrence": "visit_occurrence_id", "condition_occurrence": "condition_occurrence_id"}
FOREIGN_KEYS = [  # inside the CDM; foreign keys to vocab.concept are enforced by PostgreSQL (strict FK step)
    ("observation_period", "person_id", "person", "person_id"),
    ("visit_occurrence", "person_id", "person", "person_id"),
    ("visit_occurrence", "preceding_visit_occurrence_id", "visit_occurrence", "visit_occurrence_id"),
    ("condition_occurrence", "person_id", "person", "person_id"),
    ("condition_occurrence", "visit_occurrence_id", "visit_occurrence", "visit_occurrence_id"),
]


class BuildError(RuntimeError):
    """A gate failed; nothing is published."""


def read_inputs(spark: SparkSession, source: str) -> tuple[dict[str, DataFrame], dict[str, Any]]:
    frames: dict[str, DataFrame] = {}
    lineage: dict[str, Any] = {"silver": {}}
    for table in SILVER_TABLES:
        path = layer_path("silver", source, table)
        if not (path / "_lineage.json").exists():
            raise BuildError(f"Silver table {table!r} not found (run omop_lakehouse.silver.build first)")
        info = json.loads((path / "_lineage.json").read_text(encoding="utf-8"))
        lineage["silver"][table] = {k: info[k] for k in ("silver_run_id", "silver_rows", "fingerprint")}
        frames[table] = spark.read.parquet(str(path))
    vocab = layer_path("silver", "vocab")
    if not (vocab / "_snapshot.json").exists():
        raise BuildError("vocabulary snapshot not found (run omop_lakehouse.silver.vocab_snapshot first)")
    snapshot = json.loads((vocab / "_snapshot.json").read_text(encoding="utf-8"))
    lineage["vocabulary"] = {"release": snapshot["versions"]["None"], "snapshot_run_id": snapshot["run_id"]}
    frames["concept_source"] = spark.read.parquet(str(vocab / "concept_source"))
    frames["maps_to"] = spark.read.parquet(str(vocab / "maps_to"))
    return frames, lineage


def matching_rule(source: str, spec_name: str) -> dict[str, Any]:
    """The spec's concept-matching rule in machine-readable form (config/mappings/coverage.yaml)."""
    config = yaml.safe_load((repo_root() / "config" / "mappings" / "coverage.yaml").read_text(encoding="utf-8"))
    # entries without a spec (measured before their spec exists) are not matching rules of any table yet
    entries = [e for e in config["sources"][source]["entries"] if e.get("spec") == spec_name]
    if len(entries) != 1:
        raise BuildError(f"config/mappings/coverage.yaml needs exactly one entry for spec {spec_name!r}")
    return entries[0]


def build_tables(spark: SparkSession, source: str, inputs: dict[str, DataFrame], lineage: dict[str, Any],
                 run: RunContext) -> tuple[str, dict[str, DataFrame], dict[str, Any]]:
    specs = {t: load_spec(source, t) for t in TABLES}
    schemas = {s["target"]["schema"] for s in specs.values()}
    if len(schemas) != 1:
        raise BuildError(f"specs target more than one schema: {sorted(schemas)}")
    schema = schemas.pop()
    patients, admissions, diagnoses = (inputs[t] for t in SILVER_TABLES)
    person = transforms.person(patients, admissions, specs["person"])
    visits = transforms.visit_occurrence(admissions, specs["visit_occurrence"])
    conditions, routing = transforms.condition_occurrence(
        diagnoses, admissions, inputs["concept_source"], inputs["maps_to"], specs["condition_occurrence"],
        matching_rule(source, "condition_occurrence"))
    periods = transforms.observation_period(visits, conditions, specs["observation_period"])
    source_row = transforms.cdm_source(spark, specs["cdm_source"], vocabulary_version=lineage["vocabulary"]["release"],
                                       run_date=date.fromisoformat(run.started_at[:10]), git_commit=run.git_commit)
    built = {"cdm_source": source_row, "person": person, "observation_period": periods,
             "visit_occurrence": visits, "condition_occurrence": conditions}
    tables = {name: cdm_ddl.conform(df, schema, name).persist() for name, df in built.items()}
    lk_p, lk_v = specs["person"]["lookups"], specs["visit_occurrence"]["lookups"]
    first_race = transforms.person(patients, admissions, specs["person"]).select(
        F.col("race_source_value").alias("race"))
    checks = [("person", patients, {"gender": (lk_p["gender"], "gender")}),
              ("person", first_race, {"race": (lk_p["race"], "race"), "ethnicity": (lk_p["ethnicity"], "race")}),
              ("visit_occurrence", admissions, {"admitted_from": (lk_v["admitted_from"], "admission_location"),
                                                "discharged_to": (lk_v["discharged_to"], "discharge_location")})]
    uncovered = {f"{table}.{name}": values for table, df, lookups in checks
                 for name, values in transforms.lookup_metrics(df, lookups).items()}
    metrics = {"routing": routing, "uncovered": uncovered,
               "specs": {t: f"{s['version']} ({s['status']})" for t, s in specs.items()}}
    return schema, tables, metrics


def gates(schema: str, tables: dict[str, DataFrame], metrics: dict[str, Any]) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []

    def add(check: str, table: str, value: int, ok: bool | None = None) -> None:
        results.append({"check": check, "table": table, "value": value, "ok": value == 0 if ok is None else ok})

    for name, df in tables.items():
        problems = cdm_ddl.violations(df, schema, name)
        add("NOT NULL and varchar length (rows rejected by PostgreSQL)", name, sum(problems.values()))
        if name in PRIMARY_KEYS:
            add("primary key duplicates", name, df.groupBy(PRIMARY_KEYS[name]).count().where("count > 1").count())
    add("exactly one row", "cdm_source", tables["cdm_source"].count(), tables["cdm_source"].count() == 1)
    for child, column, parent, parent_column in FOREIGN_KEYS:
        orphans = (tables[child].where(F.col(column).isNotNull())
                   .join(tables[parent].select(F.col(parent_column).alias("_parent")),
                         F.col(column) == F.col("_parent"), "left_anti").count())
        add(f"foreign key {column} -> {parent}.{parent_column} (orphans)", child, orphans)
    periods = tables["observation_period"].select("person_id", F.col("observation_period_start_date").alias("_s"),
                                                  F.col("observation_period_end_date").alias("_e"))
    for name, start, end in (("visit_occurrence", "visit_start_date", "visit_end_date"),
                             ("condition_occurrence", "condition_start_date", "condition_end_date")):
        outside = (tables[name].join(periods, "person_id", "left")
                   .where(F.col("_s").isNull() | (F.col(start) < F.col("_s"))
                          | (F.coalesce(F.col(end), F.col(start)) > F.col("_e"))).count())
        add("events outside the person's observation period", name, outside)
    add("start date after end date", "observation_period",
        periods.where(F.col("_s") > F.col("_e")).count())
    r = metrics["routing"]
    add("source codes matching more than one source concept", "condition_occurrence", r["ambiguous_source_codes"])
    add("rows lost when IDs were joined back", "condition_occurrence", r["rows_before_ids"] - r["written"])
    identity = r["written"] + r["routed"] - r["extra_one_to_many"] - r["source_rows"]
    add("source rows = written + routed - extra (difference)", "condition_occurrence", identity)
    return results


def fingerprint(df: DataFrame) -> str:
    """Order-independent content fingerprint (row count + sum of 60-bit prefixes of each row's SHA-256)."""
    row_hash = F.sha2(F.to_json(F.struct(*df.columns)), 256)
    row = df.agg(F.count(F.lit(1)).alias("n"),
                 F.sum(F.conv(F.substring(row_hash, 1, 15), 16, 10).cast("decimal(38,0)")).alias("s")).first()
    return hashlib.sha256(f"{row['n']}:{row['s'] or 0}".encode()).hexdigest()[:16]


def write_parquet(spark: SparkSession, schema: str, tables: dict[str, DataFrame], lineage: dict[str, Any],
                  metrics: dict[str, Any], run: RunContext) -> dict[str, dict[str, Any]]:
    """All tables to _staging, read back and fingerprinted, then swapped in together."""
    staged = staging_dir("omop", schema, run.run_id)
    written: dict[str, dict[str, Any]] = {}
    try:
        for name, df in tables.items():
            df.coalesce(1).write.mode("errorifexists").parquet(str(staged / name))
            back = spark.read.parquet(str(staged / name))
            written[name] = {"rows": back.count(), "fingerprint": fingerprint(back)}
            info = {"schema": schema, "table": name, "run_id": run.run_id, **written[name], "inputs": lineage,
                    "spec": metrics["specs"][name], "code_sha256": run.code_sha256, "git_commit": run.git_commit,
                    "built_at": utc_now()}
            (staged / name / "_lineage.json").write_text(json.dumps(info, indent=2) + "\n", encoding="utf-8")
        for name in tables:
            publish(staged / name, layer_path("omop", schema, name))
    finally:
        drop_staging("omop", schema, run.run_id)
    return written


def load_schema(schema: str) -> str:
    """The load area of a CDM schema: shadow tables that Spark writes before they are swapped in."""
    return jdbc.check_identifier(f"{schema}_load")


def count_rows(spark: SparkSession, schema: str) -> dict[str, int]:
    return {name: int(jdbc.read_query(spark, f"SELECT count(*) AS n FROM {schema}.{name}").first()["n"])
            for name in TABLES}


def load_database(spark: SparkSession, schema: str, frames: dict[str, DataFrame]) -> dict[str, int]:
    """Replace the CDM schema's content atomically.

    1. Spark writes every table into shadow tables in `<schema>_load` (created LIKE the CDM tables: same columns,
       order, types and NOT NULL; no keys, no indexes). A failure here leaves the CDM schema untouched.
    2. The shadow row counts must equal the Parquet row counts.
    3. ONE PostgreSQL transaction empties every table of the CDM schema (one TRUNCATE, so no table is left
       referencing a truncated one) and copies the shadow tables in, parents before children. The foreign keys
       are checked on the way in; any error rolls the whole transaction back, so readers see the old content or
       the new content, never a mix.
    4. The shadow tables are dropped; the row counts of the CDM schema are returned."""
    jdbc.check_identifier(schema)
    load = load_schema(schema)
    existing = sorted(r["table_name"] for r in jdbc.read_query(
        spark, "SELECT table_name FROM information_schema.tables "
               f"WHERE table_schema = '{schema}' AND table_type = 'BASE TABLE'").collect())
    missing = [t for t in TABLES if t not in existing]
    if missing:
        raise BuildError(f"tables missing in PostgreSQL {schema}: {missing} (apply_cdm_ddl.py --step tables)")
    jdbc.execute(spark, [f"CREATE SCHEMA IF NOT EXISTS {load}"]
                 + [f"DROP TABLE IF EXISTS {load}.{t}" for t in TABLES]
                 + [f"CREATE UNLOGGED TABLE {load}.{t} (LIKE {schema}.{t} INCLUDING DEFAULTS)" for t in TABLES])
    for name in TABLES:
        jdbc.write_table(frames[name], load, name, truncate_first=False)
    shadow = count_rows(spark, load)
    expected = {name: frames[name].count() for name in TABLES}
    if shadow != expected:
        differ = {t: (shadow[t], expected[t]) for t in TABLES if shadow[t] != expected[t]}
        raise BuildError(f"load schema {load} rows differ from Parquet {differ}; {schema} unchanged")
    # SELECT * is safe: each shadow table was created LIKE its CDM table, so the column order is the same.
    jdbc.execute(spark, ["TRUNCATE TABLE " + ", ".join(f"{schema}.{jdbc.check_identifier(t)}" for t in existing)]
                 + [f"INSERT INTO {schema}.{t} SELECT * FROM {load}.{t}" for t in TABLES])
    jdbc.execute(spark, [f"DROP TABLE IF EXISTS {load}.{t}" for t in TABLES])
    return count_rows(spark, schema)


def pct(part: int, whole: int) -> str:
    return f"{part / whole:.2%}" if whole else "-"


def write_evidence(schema: str, run: RunContext, result: dict[str, Any]) -> Path:
    lines = [
        f"# OMOP CDM build: `{schema}`", "",
        f"Generated by `omop_lakehouse.omop.build` at {utc_now()} (UTC), overwritten on every run. Counts only; "
        "the CDM data stay local (Parquet git-ignored, PostgreSQL in the local container).", "",
        "| Item | Value |", "| --- | --- |",
        f"| Status | **{result['status']}** {result.get('note', '')} |",
        f"| Run id | `{run.run_id}` (manifest `data/_runs/{run.run_id}.manifest.json`) |",
        f"| Code | package SHA-256 `{run.code_sha256[:16]}`; git HEAD at run time "
        f"`{(run.git_commit or 'unknown')[:12]}` |"]
    metrics, lineage = result.get("metrics", {}), result.get("lineage", {})
    if metrics:
        lines.append(f"| Specs | {', '.join(f'{t} {v}' for t, v in metrics['specs'].items())} |")
    if lineage:
        silver = ", ".join(f"{t} `{v['fingerprint']}` ({v['silver_rows']:,} rows)"
                           for t, v in lineage["silver"].items())
        lines += [f"| Input Silver | {silver} |",
                  f"| Input vocabulary | {lineage['vocabulary']['release']} (snapshot run "
                  f"`{lineage['vocabulary']['snapshot_run_id']}`) |"]
    lines += [f"| Output | `data/omop/{schema}/<table>/` (Parquet + `_lineage.json`)"
              f"{'' if result.get('skip_database') else f'; PostgreSQL `{schema}`'} |", ""]
    written, db = result.get("written", {}), result.get("database", {})
    if written:
        lines += ["| CDM table | Rows (Parquet) | Rows (PostgreSQL) | Fingerprint |", "| --- | ---: | ---: | --- |"]
        for name, w in written.items():
            in_db = f"{db[name]:,}" if name in db else "-"
            lines.append(f"| {name} | {w['rows']:,} | {in_db} | `{w['fingerprint']}` |")
        lines.append("")
    if result.get("gates"):
        lines += ["## Gates", "", "| Check | Table | Value | Result |", "| --- | --- | ---: | --- |"]
        lines += [f"| {g['check']} | {g['table']} | {g['value']:,} | {'PASS' if g['ok'] else 'FAIL'} |"
                  for g in result["gates"]]
        lines.append("")
    if metrics:
        r = metrics["routing"]
        lines += ["## Condition routing (diagnoses_icd → CONDITION_OCCURRENCE)", "",
                  "| Measure | Rows |", "| --- | ---: |",
                  f"| Source rows (Silver diagnoses_icd) | {r['source_rows']:,} |",
                  f"| Written to CONDITION_OCCURRENCE | {r['written']:,} |",
                  f"| of which condition_concept_id = 0 | {r['written_concept_0']:,} "
                  f"({pct(r['written_concept_0'], r['written'])}) |",
                  f"| Routed to other domains (pending their specs) | {r['routed']:,} |"]
        lines += [f"| routed to {domain} | {n:,} |" for domain, n in r["routed_by_domain"].items()]
        total = r["written"] + r["routed"] - r["extra_one_to_many"]
        lines += [f"| Extra rows from one-to-many 'Maps to' | {r['extra_one_to_many']:,} |",
                  f"| Identity: {r['written']:,} + {r['routed']:,} − {r['extra_one_to_many']:,} = {total:,} | "
                  f"{'= source' if total == r['source_rows'] else 'MISMATCH'} |",
                  f"| Source rows without a source concept | {r['no_source_concept']:,} |", ""]
        lines += ["| Source vocabulary | Rows | With a source concept |", "| --- | ---: | ---: |"]
        lines += [f"| {v} | {x['rows']:,} | {x['source_concept']:,} ({pct(x['source_concept'], x['rows'])}) |"
                  for v, x in sorted(r["by_vocabulary"].items(), key=lambda kv: str(kv[0]))]
        lines += ["", "## Lookup coverage", "", "| Lookup | Source values not covered by the spec |",
                  "| --- | ---: |"]
        lines += [f"| {name} | {len(values)} |" for name, values in metrics["uncovered"].items()]
    path = repo_root() / "docs" / "evidence" / f"omop_{schema}.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(lines) + "\n")
    return path


def run_build(spark: SparkSession, source: str, *, skip_database: bool = False,
              run: RunContext | None = None) -> tuple[str, dict[str, Any], RunContext]:
    run = run or RunContext(f"omop_{source}")
    result: dict[str, Any] = {"status": "FAIL", "skip_database": skip_database}
    schema = "-"
    try:
        with run.step("inputs") as record:
            inputs, lineage = read_inputs(spark, source)
            result["lineage"] = lineage
            record["outputs"] = lineage
        with run.step("transforms") as record:
            schema, tables, metrics = build_tables(spark, source, inputs, lineage, run)
            result["metrics"] = metrics
            record["metrics"] = {"routing": metrics["routing"]}
        with run.step("gates") as record:
            result["gates"] = gates(schema, tables, metrics)
            failed = [g for g in result["gates"] if not g["ok"]]
            record["metrics"] = {"failed": len(failed)}
            if failed:
                raise BuildError(f"{len(failed)} gate(s) failed; nothing published")
        with run.step("parquet") as record:
            result["written"] = write_parquet(spark, schema, tables, lineage, metrics, run)
            record["outputs"] = result["written"]
        if not skip_database:
            with run.step("postgresql") as record:
                frames = {name: spark.read.parquet(str(layer_path("omop", schema, name))) for name in TABLES}
                result["database"] = load_database(spark, schema, frames)
                record["outputs"] = result["database"]
                differ = [t for t in TABLES if result["database"][t] != result["written"][t]["rows"]]
                if differ:
                    raise BuildError(f"PostgreSQL row counts differ from Parquet: {differ}")
        result["status"] = "PASS"
    except BuildError as exc:
        result["note"] = f"— {exc}"
    except Exception as exc:  # noqa: BLE001 - reported as FAIL with the evidence and run manifest
        first_line = str(exc).strip().splitlines()[0][:200] if str(exc).strip() else ""
        result["note"] = f"— {type(exc).__name__}: {first_line}"
    return schema, result, run


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build the OMOP CDM tables from Silver and the vocabulary snapshot.")
    parser.add_argument("--source", required=True)
    parser.add_argument("--skip-database", action="store_true", help="write Parquet only, do not load PostgreSQL")
    args = parser.parse_args(argv)
    spark = get_spark(f"omop_{args.source}", jdbc=not args.skip_database)
    schema, result, run = run_build(spark, args.source, skip_database=args.skip_database)
    for g in result.get("gates", []):
        if not g["ok"]:
            print(f"FAIL  gate  {g['table']:<21} {g['check']}: {g['value']:,}")
    for name, values in result.get("metrics", {}).get("uncovered", {}).items():
        if values:
            print(f"WARN  lookup {name}: source values not covered by the spec: {values}")
    for name, w in result.get("written", {}).items():
        in_db = result.get("database", {}).get(name)
        print(f"{name:<21} parquet {w['rows']:>7,}  postgresql {('-' if in_db is None else f'{in_db:,}'):>7}  "
              f"fingerprint {w['fingerprint']}")
    evidence = write_evidence(schema, run, result) if schema != "-" else None
    manifest = run.finish("succeeded" if result["status"] == "PASS" else "failed")
    where = f"Evidence -> {evidence.relative_to(repo_root()).as_posix()}; " if evidence else ""
    print(f"\n{result['status']}{(' ' + result['note']) if result.get('note') else ''}. {where}run manifest -> "
          f"{manifest.relative_to(repo_root()).as_posix()}")
    spark.stop()
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
