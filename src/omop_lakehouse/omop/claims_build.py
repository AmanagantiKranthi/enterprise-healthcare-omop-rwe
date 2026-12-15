"""OMOP CDM build for CMS DE-SynPUF claims (ADR-007): Silver + vocabulary snapshot + key maps -> CDM 5.4 tables.

Usage (Spark container):
    python3.11 -m omop_lakehouse.omop.claims_build --source cms_desynpuf_sample1
    python3.11 -m omop_lakehouse.omop.claims_build --source etl_cms_de0 --schema cdm_synpuf_de0 --skip-database

The specs are always those of cms_desynpuf_sample1 (config/mappings/cms_desynpuf_sample1/); --source picks the
Silver data (the DE_0 fixture has the same layout) and --schema the output (Parquet under data/omop/<schema>/, and
PostgreSQL unless --skip-database; the DDL is always that of the specs' target schema).

Steps: inputs -> key maps extended in memory -> transforms -> gates -> Parquet (tables and key maps staged, read
back, swapped in together) -> PostgreSQL (atomic load of omop.build). Evidence (counts only):
docs/evidence/omop_<schema>.md.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from omop_lakehouse.common import keymap, lake
from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.runlog import RunContext, utc_now
from omop_lakehouse.common.spark import get_spark
from omop_lakehouse.common.specs import load_spec
from omop_lakehouse.omop import cdm_ddl, claims, transforms
from omop_lakehouse.omop.build import (
    BuildError,
    add_snapshot_options,
    fingerprint,
    load_database,
    pct,
    read_silver,
    snapshot_evidence,
)

SPEC_SOURCE = "cms_desynpuf_sample1"
TABLES = ("cdm_source", "location", "care_site", "provider", "person", "observation_period", "visit_occurrence",
          "condition_occurrence", "procedure_occurrence", "drug_exposure", "device_exposure", "measurement",
          "observation", "death", "condition_era", "drug_era")                                     # FK order
SILVER_TABLES = ("beneficiary_summary_2008", "beneficiary_summary_2009", "beneficiary_summary_2010",
                 "inpatient_claims", "outpatient_claims", "carrier_claims_a", "carrier_claims_b",
                 "prescription_drug_events")
VOCAB_TABLES = ("concept_source", "maps_to", "drug_ingredient")
KEYMAPS = ("person", "location", "visit", "care_site", "provider")
EVENT_TABLES = tuple(claims.EVENT_BUILDERS)
PERIOD_TABLES = ("visit_occurrence", *EVENT_TABLES)
# Tables whose rows must START inside an observation period; the other tables must lie inside one. A drug exposure
# is observed on its dispensing date; its end date is inferred from the days supply and may run past the period end
# (death, end of enrollment, 2010-12-31), decision CO-1 1.1.0.
PERIOD_BY_START = ("drug_exposure",)
PRIMARY_KEYS = {"location": "location_id", "care_site": "care_site_id", "provider": "provider_id",
                "person": "person_id", "observation_period": "observation_period_id",
                "visit_occurrence": "visit_occurrence_id", "condition_occurrence": "condition_occurrence_id",
                "procedure_occurrence": "procedure_occurrence_id", "drug_exposure": "drug_exposure_id",
                "device_exposure": "device_exposure_id", "measurement": "measurement_id",
                "observation": "observation_id", "death": "person_id", "condition_era": "condition_era_id",
                "drug_era": "drug_era_id"}
FOREIGN_KEYS = [
    ("person", "location_id", "location", "location_id"),
    ("observation_period", "person_id", "person", "person_id"),
    ("visit_occurrence", "person_id", "person", "person_id"),
    ("visit_occurrence", "provider_id", "provider", "provider_id"),
    ("visit_occurrence", "care_site_id", "care_site", "care_site_id"),
    ("visit_occurrence", "preceding_visit_occurrence_id", "visit_occurrence", "visit_occurrence_id"),
    *[(t, c, parent, pc) for t in EVENT_TABLES for c, parent, pc in (
        ("person_id", "person", "person_id"), ("visit_occurrence_id", "visit_occurrence", "visit_occurrence_id"),
        ("provider_id", "provider", "provider_id"))],
    ("death", "person_id", "person", "person_id"),
    ("condition_era", "person_id", "person", "person_id"),
    ("drug_era", "person_id", "person", "person_id"),
]
DATES = {"observation_period": ("observation_period_start_date", "observation_period_end_date"),
         "visit_occurrence": ("visit_start_date", "visit_end_date"),
         "condition_occurrence": ("condition_start_date", "condition_end_date"),
         "procedure_occurrence": ("procedure_date", "procedure_end_date"),
         "drug_exposure": ("drug_exposure_start_date", "drug_exposure_end_date"),
         "device_exposure": ("device_exposure_start_date", "device_exposure_end_date"),
         "measurement": ("measurement_date", None), "observation": ("observation_date", None),
         "condition_era": ("condition_era_start_date", "condition_era_end_date"),
         "drug_era": ("drug_era_start_date", "drug_era_end_date")}
# DataQualityDashboard v2.9.1 field-level thresholds (% concept_id 0), reported (not gated: CPT-4 is not loaded)
DQD_ZERO = {"condition_occurrence": ("condition_concept_id", 5, "condition_source_concept_id", 10),
            "procedure_occurrence": ("procedure_concept_id", 5, "procedure_source_concept_id", 10),
            "drug_exposure": ("drug_concept_id", 5, "drug_source_concept_id", 10),
            "device_exposure": ("device_concept_id", 5, "device_source_concept_id", 10),
            "measurement": ("measurement_concept_id", 5, "measurement_source_concept_id", 10),
            "observation": ("observation_concept_id", 5, "observation_source_concept_id", 10)}
PERSISTENCE_DAYS = 30


def read_inputs(spark: SparkSession, source: str, *, silver_snapshot: str | None = None,
                allow_snapshot_mismatch: bool = False) -> tuple[dict[str, DataFrame], dict[str, Any]]:
    frames, lineage = read_silver(spark, source, SILVER_TABLES, silver_snapshot=silver_snapshot,
                                  allow_snapshot_mismatch=allow_snapshot_mismatch)
    snapshot_file = lake.join(lake.root("silver", "vocab"), "_snapshot.json")
    if not lake.exists(snapshot_file):
        raise BuildError("vocabulary snapshot not found (run omop_lakehouse.silver.vocab_snapshot first)")
    snapshot = json.loads(lake.read_text(snapshot_file))
    lineage["vocabulary"] = {"release": snapshot["versions"]["None"], "snapshot_run_id": snapshot["run_id"]}
    for table in VOCAB_TABLES:
        path = lake.published("silver", "vocab", table)
        if path is None:
            raise BuildError(f"vocabulary snapshot has no {table!r} (rerun omop_lakehouse.silver.vocab_snapshot)")
        frames[table] = spark.read.parquet(path)
    return frames, lineage


def materialize(spark: SparkSession, df: DataFrame, path: str) -> DataFrame:
    """Write an intermediate result as Parquet and read it back: cuts the query plan (the claim plans are large;
    caching them made Spark render plan strings of hundreds of MB) and lets large steps spill to disk."""
    df.write.mode("overwrite").parquet(str(path))
    return df.sparkSession.read.parquet(str(path))


def build_tables(spark: SparkSession, schema: str, ddl_schema: str, inputs: dict[str, DataFrame],
                 lineage: dict[str, Any], run: RunContext, work: str
                 ) -> tuple[dict[str, DataFrame], dict[str, DataFrame], dict[str, DataFrame]]:
    """Lazy CDM tables, the extended key maps, and the intermediates the metrics read (all materialized in `work`)."""
    specs = {t: load_spec(SPEC_SOURCE, t) for t in TABLES}
    silver = {t: inputs[t] for t in SILVER_TABLES}

    def mat(df: DataFrame, name: str) -> DataFrame:
        return materialize(spark, df, lake.join(work, name))

    bene = mat(claims.beneficiaries(silver), "beneficiaries")
    latest = claims.latest_year(bene)
    claim_rows = mat(claims.claim_rows(silver), "claim_rows")
    keys = mat(claims.visit_keys(claim_rows), "visit_keys")
    claims_v = claims.claim_visits(claim_rows, keys)
    npis = mat(claims.npis(silver, claims_v), "npis")

    maps = {
        "person": keymap.extend(spark, schema, "person", bene.select(F.col("desynpuf_id").alias("key"))),
        "location": keymap.extend(spark, schema, "location", latest.select(claims.location_key(latest).alias("key"))),
        "visit": keymap.extend(spark, schema, "visit", keys.select(F.col("visit_key").alias("key"))),
        "care_site": keymap.extend(spark, schema, "care_site", claims_v.where(
            F.col("claim_type") != "carrier").select(F.col("institution").alias("key"))),
        "provider": keymap.extend(spark, schema, "provider", npis),
    }
    maps = {name: mat(df, f"keymap_{name}") for name, df in maps.items()}

    latest_p = mat(keymap.lookup(keymap.lookup(latest, maps["person"], "desynpuf_id", "person_id"),
                                 maps["location"], claims.location_key(latest), "location_id"), "latest")
    bene_p = keymap.lookup(bene, maps["person"], "desynpuf_id", "person_id")
    cv = keymap.lookup(claims_v, maps["person"], "desynpuf_id", "person_id")
    cv = keymap.lookup(cv, maps["visit"], "visit_key", "visit_occurrence_id")
    cv = keymap.lookup(cv, maps["provider"], "npi", "provider_id")
    cv = mat(keymap.lookup(cv, maps["care_site"], F.when(F.col("claim_type") != "carrier", F.col("institution")),
                           "care_site_id"), "claims_v")

    visits = mat(cdm_ddl.conform(claims.visit_occurrence(cv, specs["visit_occurrence"]), ddl_schema,
                                 "visit_occurrence"), "visit_occurrence")
    codes = claims.claim_codes(silver, cv).withColumn("quantity", F.lit(None).cast("double")).withColumn(
        "days_supply", F.lit(None).cast("int"))
    pde = keymap.lookup(claims.pde_rows(silver), maps["person"], "desynpuf_id", "person_id").select(
        *[c for c in codes.columns if c not in ("visit_occurrence_id", "provider_id")],
        F.lit(None).cast("int").alias("visit_occurrence_id"), F.lit(None).cast("int").alias("provider_id"))
    raw = mat(codes.unionByName(pde), "raw_events")
    mapping = mat(claims.code_map(inputs["concept_source"], inputs["maps_to"], raw), "code_map")
    events = mat(claims.route(raw, mapping), "events")

    event_tables = {name: mat(cdm_ddl.conform(builder(events, specs[name]), ddl_schema, name), name)
                    for name, builder in claims.EVENT_BUILDERS.items()}
    enrolled = keymap.lookup(claims.enrollment(bene), maps["person"], "desynpuf_id", "person_id")
    periods = claims.observation_period(enrolled, visits, event_tables["drug_exposure"], specs["observation_period"])
    built = {
        "cdm_source": transforms.cdm_source(spark, specs["cdm_source"], vocabulary_version=lineage["vocabulary"][
            "release"], run_date=date.fromisoformat(run.started_at[:10]), git_commit=run.git_commit),
        "location": claims.location(latest_p, specs["location"]),
        "care_site": claims.care_site(cv, specs["care_site"]),
        "provider": claims.provider(maps["provider"].join(npis, "key", "inner")),
        "person": claims.person(latest_p, specs["person"]),
        "observation_period": periods,
        "visit_occurrence": visits,
        **event_tables,
        "death": claims.death(bene_p, specs["death"]),
        "condition_era": transforms.condition_era(event_tables["condition_occurrence"], PERSISTENCE_DAYS),
        "drug_era": transforms.drug_era(event_tables["drug_exposure"], inputs["drug_ingredient"], PERSISTENCE_DAYS),
    }
    tables = {name: df if name in event_tables or name == "visit_occurrence"
              else cdm_ddl.conform(df, ddl_schema, name) for name, df in built.items()}
    parts = {"bene": bene, "claim_rows": claim_rows, "keys": keys, "cv": cv, "mapping": mapping, "events": events,
             "specs": specs, "silver": silver}
    return tables, maps, parts


def claim_metrics(bene: DataFrame, claim_rows: DataFrame, keys: DataFrame, cv: DataFrame, mapping: DataFrame,
                  events: DataFrame, tables: dict[str, DataFrame]) -> dict[str, Any]:
    m: dict[str, Any] = {}
    m["persons_in_source"] = bene.select("desynpuf_id").distinct().count()
    m["persons_changing_between_years"] = claims.changing_persons(bene)
    rows = claim_rows.groupBy("claim_type").agg(
        F.count(F.lit(1)).alias("rows"), F.sum(F.col("included").cast("int")).alias("included"),
        F.sum(F.col("_date_inherited").cast("int")).alias("dates_inherited")).collect()
    m["claims"] = {r["claim_type"]: {"rows": r["rows"], "included": r["included"],
                                     "dates_inherited": r["dates_inherited"]} for r in rows}
    k = keys.groupBy("claim_type").agg(F.count(F.lit(1)).alias("own_keys"),
                                       F.sum(F.col("rolled_up").cast("int")).alias("rolled_up")).collect()
    for r in k:
        m["claims"][r["claim_type"]].update(own_keys=r["own_keys"], rolled_up=r["rolled_up"])
    m["included_claim_rows"] = claim_rows.where("included").count()
    m["claim_rows_with_visit"] = cv.count()
    m["claim_rows_without_person"] = cv.where(F.col("person_id").isNull()).count()
    by_kind = events.groupBy("kind").agg(
        F.countDistinct("claim_type", "clm_id", "code").alias("codes"),
        F.sum((F.col("source_concept_id") != 0).cast("int")).alias("with_source_concept"),
        F.sum((F.col("concept_id") != 0).cast("int")).alias("with_target"),
        F.count(F.lit(1)).alias("rows")).collect()
    m["kinds"] = {r["kind"]: r.asDict() for r in by_kind}
    matrix = events.groupBy("kind", "domain").count().collect()
    m["matrix"] = {}
    for r in matrix:
        m["matrix"].setdefault(r["kind"], {})[r["domain"]] = r["count"]
    m["not_written"] = {d: n for doms in m["matrix"].values() for d, n in doms.items()
                        if d not in claims.TABLE_OF_DOMAIN}
    m["ambiguous_codes"] = mapping.where("matches > 1").select("kind", "code").distinct().count()
    m["routed"] = {claims.TABLE_OF_DOMAIN[d]: sum(doms.get(d, 0) for doms in m["matrix"].values())
                   for d in claims.TABLE_OF_DOMAIN}
    zero = {}
    for table, (std, std_max, src, src_max) in DQD_ZERO.items():
        r = tables[table].agg(F.count(F.lit(1)).alias("n"), F.sum((F.col(std) == 0).cast("int")).alias("z"),
                              F.sum((F.col(src) == 0).cast("int")).alias("s")).first()
        zero[table] = {"rows": r["n"], "concept_0": r["z"] or 0, "source_concept_0": r["s"] or 0,
                       "fields": (std, std_max, src, src_max)}
    m["concept_zero"] = zero
    op = tables["observation_period"]
    drug = tables["drug_exposure"].alias("d").join(
        op.alias("o"), (F.col("d.person_id") == F.col("o.person_id"))
        & F.col("d.drug_exposure_start_date").between(F.col("o.observation_period_start_date"),
                                                      F.col("o.observation_period_end_date")), "inner")
    m["periods"] = {"rows": op.count(), "persons": op.select("person_id").distinct().count(),
                    "persons_without": tables["person"].join(op, "person_id", "left_anti").count(),
                    "drug_end_after_period": drug.where(F.col("d.drug_exposure_end_date")
                                                        > F.col("o.observation_period_end_date")).count()}
    return m


def gates(tables: dict[str, DataFrame], metrics: dict[str, Any], ddl_schema: str) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []

    def add(check: str, table: str, value: int, ok: bool | None = None) -> None:
        results.append({"check": check, "table": table, "value": value, "ok": value == 0 if ok is None else ok})

    for name, df in tables.items():
        add("NOT NULL and varchar length (rows rejected by PostgreSQL)", name,
            sum(cdm_ddl.violations(df, ddl_schema, name).values()))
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
        start, end = DATES[name]
        end = None if name in PERIOD_BY_START else end
        ev = tables[name].select("person_id", F.col(start).alias("_s"),
                                 F.coalesce(F.col(end), F.col(start)).alias("_e") if end else F.col(start).alias("_e"))
        inside = ev.join(periods, (ev["person_id"] == periods["person_id"]) & (F.col("_s") >= F.col("_ps"))
                         & (F.col("_e") <= F.col("_pe")), "left_semi")
        add("events outside the person's observation periods", name, ev.count() - inside.count())
    for name, (start, end) in DATES.items():
        if end:
            add("start date after end date", name, tables[name].where(F.col(start) > F.col(end)).count())
    overlap = (tables["observation_period"].alias("a").join(
        tables["observation_period"].alias("b"),
        (F.col("a.person_id") == F.col("b.person_id")) & (F.col("a.observation_period_id")
                                                          < F.col("b.observation_period_id"))
        & (F.col("a.observation_period_start_date") <= F.col("b.observation_period_end_date"))
        & (F.col("b.observation_period_start_date") <= F.col("a.observation_period_end_date"))).count())
    add("overlapping observation periods of one person", "observation_period", overlap)
    add("persons = distinct desynpuf_id of the beneficiary files (difference)", "person",
        tables["person"].count() - metrics["persons_in_source"])
    add("included claim rows without exactly one visit (difference)", "visit_occurrence",
        metrics["included_claim_rows"] - metrics["claim_rows_with_visit"])
    add("claim rows whose person is not in a beneficiary file", "visit_occurrence",
        metrics["claim_rows_without_person"])
    for table, routed in metrics["routed"].items():
        add(f"events routed to {table} - rows written (rows lost when IDs were joined back)", table,
            routed - tables[table].count())
    add("negative gap_days", "drug_era", tables["drug_era"].where(F.col("gap_days") < 0).count())
    return results


def stage(spark: SparkSession, schema: str, tables: dict[str, DataFrame], maps: dict[str, DataFrame],
          lineage: dict[str, Any], specs: dict[str, Any], run: RunContext
          ) -> tuple[dict[str, DataFrame], dict[str, dict[str, Any]]]:
    """Every table and key map written to the staging folder and read back; the gates run on what will be
    published."""
    back: dict[str, DataFrame] = {}
    written: dict[str, dict[str, Any]] = {}
    for name, df in tables.items():
        files = max(1, min(16, df.rdd.getNumPartitions()))
        target = lake.staged("omop", schema, name, run.run_id)
        df.coalesce(files).write.mode("errorifexists").parquet(target)
        back[name] = spark.read.parquet(target)
        written[name] = {"rows": back[name].count(), "fingerprint": fingerprint(back[name])}
        spec = specs[name]
        info = {"schema": schema, "table": name, "run_id": run.run_id, **written[name], "inputs": lineage,
                "spec": f"{spec['version']} ({spec['status']})", "code_sha256": run.code_sha256,
                "git_commit": run.git_commit, "built_at": utc_now()}
        lake.write_text(lake.join(target, "_lineage.json"), json.dumps(info, indent=2) + "\n")
    for name, df in maps.items():
        df.coalesce(1).write.mode("errorifexists").parquet(lake.staged("omop", schema, keymap.table(name),
                                                                       run.run_id))
    return back, written


def publish_all(schema: str, tables: dict[str, Any], maps: dict[str, Any], run_id: str) -> None:
    """Publish the staged tables and key maps (together, after the gates passed)."""
    for name in tables:
        lake.publish("omop", schema, name, run_id)
    for name in maps:
        lake.publish("omop", schema, keymap.table(name), run_id)


def run_build(spark: SparkSession, source: str, schema: str | None = None, *, skip_database: bool = False,
              run: RunContext | None = None, silver_snapshot: str | None = None,
              allow_snapshot_mismatch: bool = False) -> tuple[str, dict[str, Any], RunContext]:
    run = run or RunContext(f"omop_claims_{source}")
    ddl_schema = load_spec(SPEC_SOURCE, "person")["target"]["schema"]
    schema = schema or ddl_schema
    result: dict[str, Any] = {"status": "FAIL", "skip_database": skip_database, "source": source}
    work = lake.work("omop", schema, run.run_id)
    try:
        with run.step("inputs") as record:
            inputs, lineage = read_inputs(spark, source, silver_snapshot=silver_snapshot,
                                          allow_snapshot_mismatch=allow_snapshot_mismatch)
            result["lineage"] = lineage
            record["outputs"] = lineage
        with run.step("transforms") as record:
            tables, maps, parts = build_tables(spark, schema, ddl_schema, inputs, lineage, run, work)
        with run.step("staged parquet") as record:
            staged_tables, result["written"] = stage(spark, schema, tables, maps, lineage, parts["specs"], run)
            record["outputs"] = result["written"]
        with run.step("gates") as record:
            metrics = claim_metrics(parts["bene"], parts["claim_rows"], parts["keys"], parts["cv"], parts["mapping"],
                                    parts["events"], staged_tables)
            metrics["specs"] = {t: f"{s['version']} ({s['status']})" for t, s in parts["specs"].items()}
            for claim_type, n in claims.segment_conflicts(parts["silver"]).items():
                if claim_type in metrics["claims"]:
                    metrics["claims"][claim_type]["segment_provider_conflicts"] = n
            result["metrics"] = metrics
            result["gates"] = gates(staged_tables, metrics, ddl_schema)
            failed = [g for g in result["gates"] if not g["ok"]]
            record["metrics"] = {"failed": len(failed)}
            if failed:
                raise BuildError(f"{len(failed)} gate(s) failed; nothing published")
        with run.step("publish"):
            publish_all(schema, tables, maps, run.run_id)
        if not skip_database:
            with run.step("postgresql") as record:
                frames = {name: spark.read.parquet(lake.published("omop", schema, name)) for name in TABLES}
                result["database"] = load_database(spark, schema, frames, TABLES)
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
        lake.cleanup("omop", schema, run.run_id, [*TABLES, *(keymap.table(n) for n in KEYMAPS)])
    return schema, result, run


def write_evidence(schema: str, run: RunContext, result: dict[str, Any]) -> Path:
    m, lineage = result.get("metrics", {}), result.get("lineage", {})
    lines = [
        f"# OMOP CDM build (claims): `{schema}`", "",
        f"Generated by `omop_lakehouse.omop.claims_build` at {utc_now()} (UTC), overwritten on every run. Counts "
        "only; the CDM data stay local. Synthetic data (CMS DE-SynPUF). Design: ADR-007.", "",
        "| Item | Value |", "| --- | --- |",
        f"| Status | **{result['status']}** {result.get('note', '')} |",
        f"| Source | `{result['source']}` (Silver); specs `config/mappings/{SPEC_SOURCE}/` |",
        f"| Run id | `{run.run_id}` (manifest `data/_runs/{run.run_id}.manifest.json`) |",
        f"| Code | package SHA-256 `{run.code_sha256[:16]}`; git HEAD at run time "
        f"`{(run.git_commit or 'unknown')[:12]}` |"]
    if m:
        lines.append(f"| Specs | {', '.join(f'{t} {v}' for t, v in m['specs'].items())} |")
    if lineage:
        silver = ", ".join(f"{t} `{v['fingerprint']}` ({v['silver_rows']:,} rows)"
                           for t, v in lineage["silver"].items())
        lines += [f"| Input Silver | {silver} |", snapshot_evidence(lineage),
                  f"| Input vocabulary | {lineage['vocabulary']['release']} "
                  f"(snapshot run `{lineage['vocabulary']['snapshot_run_id']}`) |"]
    lines += [f"| Output | `data/omop/{schema}/<table>/` and key maps `data/omop/{schema}/_keymaps/`"
              f"{'' if result.get('skip_database') else f'; PostgreSQL `{schema}`'} |", ""]
    written, db = result.get("written", {}), result.get("database", {})
    if written:
        lines += ["| CDM table | Rows (Parquet) | Rows (PostgreSQL) | Fingerprint |", "| --- | ---: | ---: | --- |"]
        lines += [f"| {n} | {w['rows']:,} | {(f'{db[n]:,}' if n in db else '-')} | `{w['fingerprint']}` |"
                  for n, w in written.items()] + [""]
    if result.get("gates"):
        lines += ["## Gates", "", "| Check | Table | Value | Result |", "| --- | --- | ---: | --- |"]
        lines += [f"| {g['check']} | {g['table']} | {g['value']:,} | {'PASS' if g['ok'] else 'FAIL'} |"
                  for g in result["gates"]] + [""]
    if m:
        lines += ["## Claims and visits (decisions CV-1 to CV-3)", "",
                  "| Claim type | Rows | Included (from date) | Dates from segment 1 | Claims whose segments name "
                  "another provider number (claim value used) | Visit keys | Rolled up into an inpatient visit |",
                  "| --- | ---: | ---: | ---: | ---: | ---: | ---: |"]
        for t, c in sorted(m["claims"].items()):
            conflicts = f"{c['segment_provider_conflicts']:,}" if "segment_provider_conflicts" in c else "-"
            lines.append(f"| {t} | {c['rows']:,} | {c['included']:,} | {c['dates_inherited']:,} | {conflicts} | "
                         f"{c.get('own_keys', 0):,} | {c.get('rolled_up', 0):,} |")
        lines += ["", f"- Persons in the beneficiary files: {m['persons_in_source']:,}; with attributes that change "
                  f"between years (latest year used, CP-1): {m['persons_changing_between_years']:,}",
                  f"- Observation periods (CO-1): {m['periods']['rows']:,} for {m['periods']['persons']:,} persons; "
                  f"persons without an enrolled month and without an event (no period, the person row is kept): "
                  f"{m['periods']['persons_without']:,}; drug exposures whose inferred end date runs past the end of "
                  f"their period (dispensing date inside): {m['periods']['drug_end_after_period']:,}", "",
                  "## Codes and domains (decisions CE-1, CE-2)", "",
                  "| Kind | Event rows | With a source concept | With a standard target |",
                  "| --- | ---: | ---: | ---: |"]
        for kind, x in sorted(m["kinds"].items()):
            lines.append(f"| {kind} | {x['rows']:,} | {x['with_source_concept']:,} "
                         f"({pct(x['with_source_concept'], x['rows'])}) | {x['with_target']:,} "
                         f"({pct(x['with_target'], x['rows'])}) |")
        domains = sorted({d for doms in m["matrix"].values() for d in doms})
        lines += ["", "| Kind | " + " | ".join(domains) + " |", "| --- | " + " | ".join("---:" for _ in domains) + " |"]
        lines += [f"| {k} | " + " | ".join(f"{doms.get(d, 0):,}" for d in domains) + " |"
                  for k, doms in sorted(m["matrix"].items())]
        lines += ["", "Not written (no table in this ETL): " + (", ".join(
            f"{d} {n:,}" for d, n in sorted(m["not_written"].items())) or "none") +
                  f". Codes matching more than one source concept: {m['ambiguous_codes']:,}.", "",
                  "## Concept coverage (DataQualityDashboard v2.9.1 thresholds, for information)", "",
                  "| Table | Rows | concept_id = 0 | Threshold | source_concept_id = 0 | Threshold |",
                  "| --- | ---: | ---: | ---: | ---: | ---: |"]
        for table, z in m["concept_zero"].items():
            std, std_max, src, src_max = z["fields"]
            lines.append(f"| {table} | {z['rows']:,} | {z['concept_0']:,} ({pct(z['concept_0'], z['rows'])}) | "
                         f"{std_max}% | {z['source_concept_0']:,} ({pct(z['source_concept_0'], z['rows'])}) | "
                         f"{src_max}% |")
        lines += ["", "CPT-4 is not in the vocabulary (licensed; ADR-007): CPT-4 codes keep concept 0 with their "
                  "source value."]
    path = repo_root() / "docs" / "evidence" / f"omop_{schema}.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(lines) + "\n")
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build the claims CDM (CMS DE-SynPUF) from Silver.")
    parser.add_argument("--source", required=True, help="Silver source with the CMS layout: cms_desynpuf_sample1, "
                        "etl_cms_de0, cms_inc_demo or cms_inc_demo_ref")
    parser.add_argument("--schema", help="output schema (default: the specs' target, cdm_synpuf)")
    parser.add_argument("--skip-database", action="store_true", help="write Parquet only, do not load PostgreSQL")
    add_snapshot_options(parser)
    args = parser.parse_args(argv)
    spark = get_spark(f"omop_claims_{args.source}", jdbc=not args.skip_database)
    schema, result, run = run_build(spark, args.source, args.schema, skip_database=args.skip_database,
                                    silver_snapshot=args.silver_snapshot,
                                    allow_snapshot_mismatch=args.allow_snapshot_mismatch)
    for g in result.get("gates", []):
        if not g["ok"]:
            print(f"FAIL  gate  {g['table']:<21} {g['check']}: {g['value']:,}")
    for name, w in result.get("written", {}).items():
        in_db = result.get("database", {}).get(name)
        print(f"{name:<21} parquet {w['rows']:>11,}  postgresql {('-' if in_db is None else f'{in_db:,}'):>11}  "
              f"fingerprint {w['fingerprint']}")
    evidence = write_evidence(schema, run, result)
    manifest = run.finish("succeeded" if result["status"] == "PASS" else "failed")
    print(f"\n{result['status']}{(' ' + result['note']) if result.get('note') else ''}. Evidence -> "
          f"{evidence.relative_to(repo_root()).as_posix()}; run manifest -> "
          f"{manifest.relative_to(repo_root()).as_posix()}")
    spark.stop()
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
