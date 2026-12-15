"""OMOP CDM build: Silver + vocabulary snapshot → OMOP CDM 5.4 tables (Parquet and PostgreSQL).

Usage (Spark container):
    python3.11 -m omop_lakehouse.omop.build --source mimic_iv_demo
    python3.11 -m omop_lakehouse.omop.build --source mimic_iv_demo --skip-database

Steps: inputs (Silver tables with their lineage, the vocabulary snapshot) → transforms from the reviewed specs →
gates on the new tables (DDL columns and types, NOT NULL, varchar lengths, primary keys, foreign keys inside the CDM,
observation-period coverage, condition routing, Week 4 event routing by domain, dates, eras) → Parquet written under
_staging, read back, swapped in →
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

from omop_lakehouse.common import jdbc, lake, snapshot
from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.runlog import RunContext, utc_now
from omop_lakehouse.common.spark import get_spark
from omop_lakehouse.common.specs import load_spec
from omop_lakehouse.omop import cdm_ddl, events, transforms

TABLES = ("cdm_source", "person", "observation_period", "visit_occurrence", "condition_occurrence",  # FK order
          "procedure_occurrence", "drug_exposure", "measurement", "observation", "death", "condition_era", "drug_era")
SILVER_TABLES = ("patients", "admissions", "diagnoses_icd", "labevents", "prescriptions", "pharmacy",
                 "procedures_icd", "hcpcsevents", "drgcodes")
VOCAB_TABLES = ("concept_source", "maps_to", "concept_unit", "stcm", "stcm_target", "drug_ingredient")
EVENT_TABLES = ("procedure_occurrence", "measurement", "observation", "drug_exposure")    # cut from omop.events
PERIOD_TABLES = ("visit_occurrence", "condition_occurrence", *EVENT_TABLES)              # observation_period O-4
PERSISTENCE_DAYS = 30                                                                     # decisions CE-1, DE-1
PRIMARY_KEYS = {"person": "person_id", "observation_period": "observation_period_id",
                "visit_occurrence": "visit_occurrence_id", "condition_occurrence": "condition_occurrence_id",
                "procedure_occurrence": "procedure_occurrence_id", "drug_exposure": "drug_exposure_id",
                "measurement": "measurement_id", "observation": "observation_id", "death": "person_id",
                "condition_era": "condition_era_id", "drug_era": "drug_era_id"}
FOREIGN_KEYS = [  # inside the CDM; foreign keys to vocab.concept are enforced by PostgreSQL (strict FK step)
    ("observation_period", "person_id", "person", "person_id"),
    ("visit_occurrence", "person_id", "person", "person_id"),
    ("visit_occurrence", "preceding_visit_occurrence_id", "visit_occurrence", "visit_occurrence_id"),
    ("condition_occurrence", "person_id", "person", "person_id"),
    ("condition_occurrence", "visit_occurrence_id", "visit_occurrence", "visit_occurrence_id"),
    *[(t, c, parent, pc) for t in EVENT_TABLES for c, parent, pc in (
        ("person_id", "person", "person_id"), ("visit_occurrence_id", "visit_occurrence", "visit_occurrence_id"))],
    ("death", "person_id", "person", "person_id"),
    ("condition_era", "person_id", "person", "person_id"),
    ("drug_era", "person_id", "person", "person_id"),
]
# DataQualityDashboard v2.9.1 field-level thresholds (percent of rows with concept_id 0), reported per table
DQD_ZERO = {"condition_occurrence": ("condition_concept_id", 5, "condition_source_concept_id", 10),
            "procedure_occurrence": ("procedure_concept_id", 5, "procedure_source_concept_id", 10),
            "measurement": ("measurement_concept_id", 5, "measurement_source_concept_id", 10),
            "observation": ("observation_concept_id", 5, "observation_source_concept_id", 10),
            "drug_exposure": ("drug_concept_id", 5, "drug_source_concept_id", 10)}


class BuildError(RuntimeError):
    """A gate failed; nothing is published."""


def silver_tables(source: str) -> tuple[str, ...]:
    """The Silver tables the build of a source reads (FHIR has fewer, omop/fhir_cdm.py)."""
    from omop_lakehouse.omop import fhir_cdm  # imported here: fhir_cdm builds on this module
    return fhir_cdm.SILVER_TABLES if source in fhir_cdm.SOURCES else SILVER_TABLES


def read_silver(spark: SparkSession, source: str, tables: tuple[str, ...], *, silver_snapshot: str | None = None,
                allow_snapshot_mismatch: bool = False) -> tuple[dict[str, DataFrame], dict[str, Any]]:
    """The Silver tables of one consistent Silver snapshot (audit M2): the current one, or `silver_snapshot`."""
    try:
        frames, tables_lineage, info = snapshot.read(spark, source, tables, snapshot_id=silver_snapshot,
                                                     allow_mismatch=allow_snapshot_mismatch)
    except snapshot.SnapshotError as exc:
        raise BuildError(str(exc)) from exc
    return frames, {"silver": tables_lineage, "silver_snapshot": info}


def read_inputs(spark: SparkSession, source: str, *, silver_snapshot: str | None = None,
                allow_snapshot_mismatch: bool = False) -> tuple[dict[str, DataFrame], dict[str, Any]]:
    frames, lineage = read_silver(spark, source, silver_tables(source), silver_snapshot=silver_snapshot,
                                  allow_snapshot_mismatch=allow_snapshot_mismatch)
    snapshot_file = lake.join(lake.root("silver", "vocab"), "_snapshot.json")
    if not lake.exists(snapshot_file):
        raise BuildError("vocabulary snapshot not found (run omop_lakehouse.silver.vocab_snapshot first)")
    snapshot = json.loads(lake.read_text(snapshot_file))
    lineage["vocabulary"] = {"release": snapshot["versions"]["None"], "snapshot_run_id": snapshot["run_id"],
                             "stcm_sha256": snapshot.get("stcm_sha256")}
    for table in VOCAB_TABLES:
        path = lake.published("silver", "vocab", table)
        if path is None:
            raise BuildError(f"vocabulary snapshot has no {table!r} (rerun omop_lakehouse.silver.vocab_snapshot)")
        frames[table] = spark.read.parquet(path)
    return frames, lineage


def coverage(source: str) -> dict[str, Any]:
    """Concept-matching rules and domain routing of a source (config/mappings/coverage.yaml)."""
    config = yaml.safe_load((repo_root() / "config" / "mappings" / "coverage.yaml").read_text(encoding="utf-8"))
    return config["sources"][source]


def matching_rule(source: str, spec_name: str) -> dict[str, Any]:
    """The spec's concept-matching rule in machine-readable form (config/mappings/coverage.yaml)."""
    # entries without a spec (measured before their spec exists) are not matching rules of any table yet
    entries = [e for e in coverage(source)["entries"] if e.get("spec") == spec_name]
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
    patients, admissions, diagnoses = (inputs[t] for t in ("patients", "admissions", "diagnoses_icd"))
    person = transforms.person(patients, admissions, specs["person"])
    visits = transforms.visit_occurrence(admissions, specs["visit_occurrence"])
    conditions, routing = transforms.condition_occurrence(
        diagnoses, admissions, inputs["concept_source"], inputs["maps_to"], specs["condition_occurrence"],
        matching_rule(source, "condition_occurrence"))
    cov = coverage(source)
    rules = {e["name"]: e for e in cov["entries"]}
    silver = {t: inputs[t] for t in SILVER_TABLES}
    vocab = {t: inputs[t] for t in VOCAB_TABLES}
    mapped = events.all_events(silver, vocab, specs, rules).persist()
    event_tables = {"procedure_occurrence": transforms.procedure_occurrence(mapped, specs["procedure_occurrence"]),
                    "measurement": transforms.measurement(mapped, specs["measurement"]),
                    "observation": transforms.observation(mapped, specs["observation"]),
                    "drug_exposure": transforms.drug_exposure(mapped, specs["drug_exposure"])}
    event_tables = {name: cdm_ddl.conform(df, schema, name).persist() for name, df in event_tables.items()}
    periods = transforms.observation_period({"visit_occurrence": visits, "condition_occurrence": conditions,
                                             **event_tables}, specs["observation_period"])
    source_row = transforms.cdm_source(spark, specs["cdm_source"], vocabulary_version=lineage["vocabulary"]["release"],
                                       run_date=date.fromisoformat(run.started_at[:10]), git_commit=run.git_commit)
    built = {"cdm_source": source_row, "person": person, "observation_period": periods,
             "visit_occurrence": visits, "condition_occurrence": conditions, **event_tables,
             "death": transforms.death(patients, admissions, specs["death"]),
             "condition_era": transforms.condition_era(conditions, PERSISTENCE_DAYS),
             "drug_era": transforms.drug_era(event_tables["drug_exposure"], vocab["drug_ingredient"],
                                             PERSISTENCE_DAYS)}
    tables = {name: df if name in event_tables else cdm_ddl.conform(df, schema, name).persist()
              for name, df in built.items()}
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
               "specs": {t: f"{s['version']} ({s['status']})" for t, s in specs.items()},
               "events": event_metrics(mapped, silver, vocab, rules, cov["routing"], tables)}
    mapped.unpersist()
    return schema, tables, metrics


def event_metrics(mapped: DataFrame, silver: dict[str, DataFrame], vocab: dict[str, DataFrame],
                  rules: dict[str, dict[str, Any]], routing: dict[str, Any], tables: dict[str, DataFrame]
                  ) -> dict[str, Any]:
    """Counts for the Week 4 gates and evidence: the routing matrix, identities, map usage and concept-0 shares."""
    matrix: dict[str, dict[str, int]] = {}
    for r in mapped.groupBy("source", "domain").count().collect():
        matrix.setdefault(r["source"], {})[r["domain"]] = r["count"]
    known = set(routing["tables"]) | set(routing["not_written"])
    stcm = vocab["stcm"].where(F.col("invalid_reason").isNull())
    zero = {}
    for table, (std, std_max, src, src_max) in DQD_ZERO.items():
        df, n = tables[table], tables[table].count()
        z = df.agg(F.sum((F.col(std) == 0).cast("int")).alias("s"), F.sum((F.col(src) == 0).cast("int")).alias("r")
                   ).first()
        zero[table] = {"rows": n, "concept_0": int(z["s"] or 0), "source_concept_0": int(z["r"] or 0),
                       "fields": [std, std_max, src, src_max]}
    m, d = tables["measurement"], tables["drug_exposure"]
    return {
        "matrix": matrix,
        "source_rows": {t: silver[t].count() for t in ("diagnoses_icd", "procedures_icd", "hcpcsevents", "labevents",
                                                       "prescriptions", "drgcodes") if t in silver},
        "not_written_reasons": dict(routing["not_written"]),
        "unexpected_domain_rows": sum(n for doms in matrix.values() for dom, n in doms.items() if dom not in known),
        "condition_rows_outside_diagnoses": sum(doms.get("Condition", 0) for src, doms in matrix.items()
                                                if src != "diagnoses_icd"),
        "not_written": {dom: sum(doms.get(dom, 0) for doms in matrix.values()) for dom in routing["not_written"]},
        "ambiguous": events.ambiguous_codes(silver, vocab, rules),
        "custom_map_codes_with_several_targets": stcm.groupBy("source_vocabulary_id", "source_code").count()
                                                    .where(F.col("count") > 1).count(),
        "concept_zero": zero,
        "unit_0": m.where(F.col("unit_concept_id") == 0).count(),
        "unit_rows": m.where(F.col("unit_source_value").isNotNull()).count(),
        "route_0": d.where(F.col("route_concept_id") == 0).count(),
        "route_rows": d.where(F.col("route_source_value").isNotNull()).count(),
        "drug_rows_without_ingredient": d.where(F.col("drug_concept_id") != 0).join(
            vocab["drug_ingredient"].select("drug_concept_id").distinct(), "drug_concept_id", "left_anti").count(),
    }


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
    periods = tables["observation_period"].select("person_id", F.col("observation_period_start_date").alias("_ps"),
                                                  F.col("observation_period_end_date").alias("_pe"))
    for name in PERIOD_TABLES:
        outside = (transforms.event_dates(name, tables[name]).join(periods, "person_id", "left")
                   .where(F.col("_ps").isNull() | (F.col("_s") < F.col("_ps")) | (F.col("_e") > F.col("_pe"))).count())
        add("events outside the person's observation period", name, outside)
    for name, start, end in (("observation_period", "observation_period_start_date", "observation_period_end_date"),
                             ("procedure_occurrence", "procedure_date", "procedure_end_date"),
                             ("drug_exposure", "drug_exposure_start_date", "drug_exposure_end_date"),
                             ("condition_era", "condition_era_start_date", "condition_era_end_date"),
                             ("drug_era", "drug_era_start_date", "drug_era_end_date")):
        add("start date after end date", name, tables[name].where(F.col(start) > F.col(end)).count())
    add("negative gap_days", "drug_era", tables["drug_era"].where(F.col("gap_days") < 0).count())
    r = metrics["routing"]
    add("source codes matching more than one source concept", "condition_occurrence", r["ambiguous_source_codes"])
    add("rows lost when IDs were joined back", "condition_occurrence", r["rows_before_ids"] - r["written"])
    identity = r["written"] + r["routed"] - r["extra_one_to_many"] - r["source_rows"]
    add("source rows = written + routed - extra (difference)", "condition_occurrence", identity)
    e = metrics["events"]
    add("events in a domain without a table and not in routing.not_written", "events", e["unexpected_domain_rows"])
    add("Condition-domain events from sources other than diagnoses_icd (no rule writes them)", "events",
        e["condition_rows_outside_diagnoses"])
    add("diagnoses_icd events in Condition - condition_occurrence rows", "condition_occurrence",
        e["matrix"].get("diagnoses_icd", {}).get("Condition", 0) - r["written"])
    for name, table in (("Procedure", "procedure_occurrence"), ("Measurement", "measurement"),
                        ("Observation", "observation"), ("Drug", "drug_exposure")):
        routed_in = sum(doms.get(name, 0) for doms in e["matrix"].values())
        add(f"events in {name} - rows written (rows lost when IDs were joined back)", table,
            routed_in - tables[table].count())
    add("labevents events - labevents rows (one target per lab item)", "measurement",
        sum(e["matrix"].get("labevents", {}).values()) - e["source_rows"]["labevents"])
    for name, n in e["ambiguous"].items():
        add(f"source codes matching more than one source concept ({name})", "events", n)
    add("custom map codes with more than one target", "events", e["custom_map_codes_with_several_targets"])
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
    written: dict[str, dict[str, Any]] = {}
    try:
        for name, df in tables.items():
            target = lake.staged("omop", schema, name, run.run_id)
            df.coalesce(1).write.mode("errorifexists").parquet(target)
            back = spark.read.parquet(target)
            written[name] = {"rows": back.count(), "fingerprint": fingerprint(back)}
            info = {"schema": schema, "table": name, "run_id": run.run_id, **written[name], "inputs": lineage,
                    "spec": metrics["specs"][name], "code_sha256": run.code_sha256, "git_commit": run.git_commit,
                    "built_at": utc_now()}
            lake.write_text(lake.join(target, "_lineage.json"), json.dumps(info, indent=2) + "\n")
        for name in tables:
            lake.publish("omop", schema, name, run.run_id)
    finally:
        lake.cleanup("omop", schema, run.run_id, list(tables))
    return written


def load_schema(schema: str) -> str:
    """The load area of a CDM schema: shadow tables that Spark writes before they are swapped in."""
    return jdbc.check_identifier(f"{schema}_load")


def count_rows(spark: SparkSession, schema: str, tables: tuple[str, ...] = TABLES) -> dict[str, int]:
    return {name: int(jdbc.read_query(spark, f"SELECT count(*) AS n FROM {schema}.{name}").first()["n"])
            for name in tables}


def load_database(spark: SparkSession, schema: str, frames: dict[str, DataFrame],
                  tables: tuple[str, ...] = TABLES) -> dict[str, int]:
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
    missing = [t for t in tables if t not in existing]
    if missing:
        raise BuildError(f"tables missing in PostgreSQL {schema}: {missing} (apply_cdm_ddl.py --step tables)")
    jdbc.execute(spark, [f"CREATE SCHEMA IF NOT EXISTS {load}"]
                 + [f"DROP TABLE IF EXISTS {load}.{t}" for t in tables]
                 + [f"CREATE UNLOGGED TABLE {load}.{t} (LIKE {schema}.{t} INCLUDING DEFAULTS)" for t in tables])
    for name in tables:
        jdbc.write_table(frames[name], load, name, truncate_first=False)
    shadow = count_rows(spark, load, tables)
    expected = {name: frames[name].count() for name in tables}
    if shadow != expected:
        differ = {t: (shadow[t], expected[t]) for t in tables if shadow[t] != expected[t]}
        raise BuildError(f"load schema {load} rows differ from Parquet {differ}; {schema} unchanged")
    # SELECT * is safe: each shadow table was created LIKE its CDM table, so the column order is the same.
    jdbc.execute(spark, ["TRUNCATE TABLE " + ", ".join(f"{schema}.{jdbc.check_identifier(t)}" for t in existing)]
                 + [f"INSERT INTO {schema}.{t} SELECT * FROM {load}.{t}" for t in tables])
    jdbc.execute(spark, [f"DROP TABLE IF EXISTS {load}.{t}" for t in tables])
    return count_rows(spark, schema, tables)


def pct(part: int, whole: int) -> str:
    return f"{part / whole:.2%}" if whole else "-"


def snapshot_evidence(lineage: dict[str, Any]) -> str:
    info = lineage.get("silver_snapshot")
    if not info:
        return "| Input Silver snapshot | - |"
    if info["consistent"]:
        return f"| Input Silver snapshot | `{info['snapshot_id']}` (consistent: every table at the version it names) |"
    return (f"| Input Silver snapshot | `{info['snapshot_id']}` **NOT consistent, read with "
            "--allow-snapshot-mismatch**: " + "; ".join(info["problems"]) + " |")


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
        lines += [f"| Input Silver | {silver} |", snapshot_evidence(lineage),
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
                  f"| Routed to other domains (written by the table of the domain, see below) | {r['routed']:,} |"]
        lines += [f"| routed to {domain} | {n:,} |" for domain, n in r["routed_by_domain"].items()]
        total = r["written"] + r["routed"] - r["extra_one_to_many"]
        lines += [f"| Extra rows from one-to-many 'Maps to' | {r['extra_one_to_many']:,} |",
                  f"| Identity: {r['written']:,} + {r['routed']:,} − {r['extra_one_to_many']:,} = {total:,} | "
                  f"{'= source' if total == r['source_rows'] else 'MISMATCH'} |",
                  f"| Source rows without a source concept | {r['no_source_concept']:,} |", ""]
        lines += ["| Source vocabulary | Rows | With a source concept |", "| --- | ---: | ---: |"]
        lines += [f"| {v} | {x['rows']:,} | {x['source_concept']:,} ({pct(x['source_concept'], x['rows'])}) |"
                  for v, x in sorted(r["by_vocabulary"].items(), key=lambda kv: str(kv[0]))]
        lines += event_evidence(metrics["events"])
        if metrics.get("fhir"):
            from omop_lakehouse.omop import fhir_cdm
            lines += fhir_cdm.evidence_lines(metrics["fhir"])
        lines += ["", "## Lookup coverage", "", "| Lookup | Source values not covered by the spec |",
                  "| --- | ---: |"]
        lines += [f"| {name} | {len(values)} |" for name, values in metrics["uncovered"].items()]
    path = repo_root() / "docs" / "evidence" / f"omop_{schema}.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(lines) + "\n")
    return path


def event_evidence(e: dict[str, Any]) -> list[str]:
    """Week 4 sections: where every mapped source row went, and the concept-0 shares against the DQD thresholds."""
    domains = sorted({d for doms in e["matrix"].values() for d in doms})
    lines = ["", "## Event routing (Week 4 decisions D6, D7)", "",
             "Rows after concept mapping (one per source row and target), by the target's domain. CONDITION rows of "
             "diagnoses_icd are written by condition_occurrence; " + ", ".join(
                 f"{d} is not written ({why})" for d, why in e.get("not_written_reasons", {}).items()) + ".", "",
             "| Source | Source rows | " + " | ".join(domains) + " |",
             "| --- | ---: | " + " | ".join("---:" for _ in domains) + " |"]
    for source, doms in sorted(e["matrix"].items(), key=lambda kv: events.RANK[kv[0]]):
        rows = e["source_rows"].get(source)
        lines.append(f"| {source} | {'-' if rows is None else f'{rows:,}'} | "
                     + " | ".join(f"{doms.get(d, 0):,}" for d in domains) + " |")
    lines += ["", "Not written: " + ", ".join(f"{d} {n:,}" for d, n in e["not_written"].items()) + ".", "",
              "## Concept coverage of the event tables", "",
              "DataQualityDashboard v2.9.1 thresholds, for information here; the DQD run is the formal check.", "",
              "| Table | Rows | concept_id = 0 | Threshold | source_concept_id = 0 | Threshold |",
              "| --- | ---: | ---: | ---: | ---: | ---: |"]
    for table, z in e["concept_zero"].items():
        std, std_max, src, src_max = z["fields"]
        lines.append(f"| {table} | {z['rows']:,} | {z['concept_0']:,} ({pct(z['concept_0'], z['rows'])}) | "
                     f"{std_max}% | {z['source_concept_0']:,} ({pct(z['source_concept_0'], z['rows'])}) | "
                     f"{src_max}% |")
    lines += ["", f"- measurement unit_concept_id = 0: {e['unit_0']:,} of {e['unit_rows']:,} rows with a unit "
              f"({pct(e['unit_0'], e['unit_rows'])})",
              f"- drug_exposure route_concept_id = 0: {e['route_0']:,} of {e['route_rows']:,} rows with a route "
              f"({pct(e['route_0'], e['route_rows'])})",
              f"- drug exposures with a concept but no RxNorm ingredient (left out of DRUG_ERA): "
              f"{e['drug_rows_without_ingredient']:,}"]
    return lines


def run_build(spark: SparkSession, source: str, *, skip_database: bool = False, run: RunContext | None = None,
              silver_snapshot: str | None = None,
              allow_snapshot_mismatch: bool = False) -> tuple[str, dict[str, Any], RunContext]:
    run = run or RunContext(f"omop_{source}")
    result: dict[str, Any] = {"status": "FAIL", "skip_database": skip_database}
    schema = "-"
    tables: dict[str, DataFrame] = {}
    try:
        with run.step("inputs") as record:
            inputs, lineage = read_inputs(spark, source, silver_snapshot=silver_snapshot,
                                          allow_snapshot_mismatch=allow_snapshot_mismatch)
            result["lineage"] = lineage
            record["outputs"] = lineage
        with run.step("transforms") as record:
            from omop_lakehouse.omop import fhir_cdm
            builder = fhir_cdm.build_tables if source in fhir_cdm.SOURCES else build_tables
            schema, tables, metrics = builder(spark, source, inputs, lineage, run)
            result["metrics"] = metrics
            record["metrics"] = {"routing": metrics["routing"], "events": metrics["events"]}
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
                frames = {name: spark.read.parquet(lake.published("omop", schema, name)) for name in TABLES}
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
    finally:
        # Release the cached tables: a long-lived session (tests, notebooks) would otherwise keep every build's
        # tables, and Spark compares each new query plan with every cached plan.
        for df in tables.values():
            df.unpersist()
    return schema, result, run


def add_snapshot_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--silver-snapshot", help="Silver snapshot id to build from (default: the current one)")
    parser.add_argument("--allow-snapshot-mismatch", action="store_true",
                        help="build even if the Silver tables do not match the snapshot (reported in the evidence)")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build the OMOP CDM tables from Silver and the vocabulary snapshot.")
    parser.add_argument("--source", required=True)
    parser.add_argument("--skip-database", action="store_true", help="write Parquet only, do not load PostgreSQL")
    add_snapshot_options(parser)
    args = parser.parse_args(argv)
    spark = get_spark(f"omop_{args.source}", jdbc=not args.skip_database)
    schema, result, run = run_build(spark, args.source, skip_database=args.skip_database,
                                    silver_snapshot=args.silver_snapshot,
                                    allow_snapshot_mismatch=args.allow_snapshot_mismatch)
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
