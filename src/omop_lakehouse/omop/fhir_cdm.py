"""MIMIC-IV Demo on FHIR 2.1.0 → OMOP CDM 5.4 (`cdm_mimic_fhir`), Week 8 FHIR R4 track.

The same build as mimic_iv_demo (omop/build.py: vocabulary matching, routing by domain, IDs, observation periods,
eras, gates, Parquet and the atomic PostgreSQL load) wherever FHIR carries the same facts, and the FHIR rules of the
delta specs in config/mappings/mimic_iv_fhir_demo/ where it does not (decisions FH-*):

- person: year_of_birth from birth_date; race and ethnicity from the US Core OMB codes (FH-P1, FH-P2)
- visit_occurrence: visit_source_value is the Encounter class (FH-V1); the visit concept rule is the base rule
- condition_occurrence: no diagnosis priority in FHIR, so status 0; resource_id breaks ID ties (FH-C1, FH-C2)
- events: diagnoses, procedures, labs and prescriptions; IDs keyed without seq_num or drug_type (FH-EV1)
- drug_exposure: start = starttime, else authored_on for the orders without a validityPeriod (FH-D1); the label map
  uses the drug name alone (FH-D2); no quantity or dose unit (FH-D3)
- death: dod, no datetime, type EHR (FH-DT1)
Pure functions plus build_tables (same contract as build.build_tables); no I/O.
"""

from __future__ import annotations

from datetime import date
from functools import reduce
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from omop_lakehouse.common.runlog import RunContext
from omop_lakehouse.common.specs import load_spec
from omop_lakehouse.omop import build, cdm_ddl, events, transforms
from omop_lakehouse.omop.lookups import lookup_concept

SOURCES = ("mimic_iv_fhir_demo",)
SILVER_TABLES = ("patients", "admissions", "diagnoses_icd", "procedures_icd", "labevents", "prescriptions")


def person(patients: DataFrame, spec: dict[str, Any]) -> DataFrame:
    lk = spec["lookups"]
    null = transforms.null
    return patients.select(
        F.col("subject_id").cast("int").alias("person_id"),
        lookup_concept(lk["gender"], "gender", if_null=0).alias("gender_concept_id"),
        F.year("birth_date").alias("year_of_birth"),                                       # FH-P1
        null("int").alias("month_of_birth"),
        null("int").alias("day_of_birth"),
        null("timestamp").alias("birth_datetime"),
        lookup_concept(lk["race"], "race_code", if_null=0).alias("race_concept_id"),         # FH-P2
        lookup_concept(lk["ethnicity"], "ethnicity_code", if_null=0).alias("ethnicity_concept_id"),
        null("int").alias("location_id"),
        null("int").alias("provider_id"),
        null("int").alias("care_site_id"),
        F.col("subject_id").cast("string").alias("person_source_value"),
        F.col("gender").alias("gender_source_value"),
        F.lit(0).alias("gender_source_concept_id"),
        F.col("race_code").alias("race_source_value"),
        F.lit(0).alias("race_source_concept_id"),
        F.col("ethnicity_code").alias("ethnicity_source_value"),
        F.lit(0).alias("ethnicity_source_concept_id"),
    )


def death(patients: DataFrame, spec: dict[str, Any]) -> DataFrame:
    """Every patient with dod; no datetime and type EHR, since FHIR Silver has no deathtime (FH-DT1)."""
    null = transforms.null
    return patients.where(F.col("dod").isNotNull()).select(
        F.col("subject_id").cast("int").alias("person_id"),
        F.col("dod").alias("death_date"),
        null("timestamp").alias("death_datetime"),
        F.lit(int(spec["concepts"]["ehr"]["concept_id"])).alias("death_type_concept_id"),
        null("int").alias("cause_concept_id"),
        null("string").alias("cause_source_value"),
        null("int").alias("cause_source_concept_id"))


def coded(source: str, df: DataFrame, rule: dict[str, Any], admissions: DataFrame, vocab: dict[str, DataFrame]
          ) -> DataFrame:
    """diagnoses_icd and procedures_icd as events (base EV-2 routing and dates). Without seq_num, k2 is the
    occurrence number of the same code in the stay, ordered by the FHIR resource id (FH-EV1)."""
    occurrence = F.row_number().over(Window.partitionBy("hadm_id", "icd_version", "icd_code").orderBy("resource_id"))
    mapped = (events.map_codes(df.withColumn("_occurrence", occurrence), rule, vocab["concept_source"],
                               vocab["maps_to"])
              .join(events.stays(admissions), "hadm_id", "left"))
    domain, concept, source_concept = events.routed(mapped, events.HOME[source])
    if source == "diagnoses_icd":
        start, end = F.col("_visit_start"), F.col("_visit_end")                          # decision C-2
    else:
        start, end = F.col("chartdate").cast("timestamp"), F.lit(None)                   # decision PR-1
    return events.shape(mapped, source, k1=F.col("hadm_id"), k2=F.col("_occurrence"),
                        k3=F.concat_ws(":", F.col("icd_version").cast("string"), F.col("icd_code")),
                        domain=domain, concept_id=concept, source_value=F.col(rule["code"]),
                        source_concept_id=source_concept, person_id=F.col("subject_id"),
                        visit_occurrence_id=F.col("hadm_id"), start_datetime=start, end_datetime=end)


def drug_start() -> Column:
    """FH-D1: the order's start, else when it was written."""
    return F.coalesce(F.col("starttime"), F.col("authored_on"))


def prescriptions(rx: DataFrame, rule: dict[str, Any], spec: dict[str, Any], vocab: dict[str, DataFrame]) -> DataFrame:
    """NDC 'Maps to' first, then the label map on the drug name alone (FH-D2), else 0; start FH-D1; end = stoptime
    unless before the start (base); no quantity or dose unit (FH-D3)."""
    maps = spec["custom_maps"]
    df = rx.withColumn("_label", F.trim(F.col("drug")))
    df = events.map_codes(df, rule, vocab["concept_source"], vocab["maps_to"])
    df = events.custom_map(df, F.when(F.col("_target").isNull(), F.col("_label")), vocab["stcm"], vocab["stcm_target"],
                           maps["drug_label"], "_drug")
    df = events.custom_map(df, events.text("route"), vocab["stcm"], vocab["stcm_target"], maps["route"], "_route")
    start = drug_start()
    end = F.when(F.col("stoptime") >= start, F.col("stoptime")).otherwise(start)
    return events.shape(df, "prescriptions", k1=F.col("pharmacy_id"), k2=F.col("ingredient_seq"), k3=F.col("drug"),
                        domain=F.coalesce(F.col("_target_domain"), F.col("_drug_domain"),
                                          F.lit(events.HOME["prescriptions"])),
                        concept_id=F.coalesce(F.col("_target"), F.col("_drug_target"), F.lit(0)),
                        source_value=F.coalesce(events.code_of(rule), F.substring(F.col("_label"), 1, 50)),
                        source_concept_id=F.coalesce(F.col("_source_concept_id"), F.lit(0)),
                        person_id=F.col("subject_id"), visit_occurrence_id=F.col("hadm_id"),
                        start_datetime=start, end_datetime=end,
                        route_concept_id=F.when(F.col("_route_code").isNotNull(),
                                                F.coalesce(F.col("_route_target"), F.lit(0))),
                        route_source_value=F.col("_route_code"))


def all_events(silver: dict[str, DataFrame], vocab: dict[str, DataFrame], specs: dict[str, dict[str, Any]],
               rules: dict[str, dict[str, Any]]) -> DataFrame:
    adm = silver["admissions"]
    parts = [coded("diagnoses_icd", silver["diagnoses_icd"], rules["diagnoses"], adm, vocab),
             coded("procedures_icd", silver["procedures_icd"], rules["procedures"], adm, vocab),
             events.labs(silver["labevents"], adm, specs["measurement"], vocab),
             prescriptions(silver["prescriptions"], rules["prescriptions"], specs["drug_exposure"], vocab)]
    return reduce(DataFrame.unionByName, parts)


def fhir_metrics(silver: dict[str, DataFrame], tables: dict[str, DataFrame]) -> dict[str, Any]:
    """Counts behind the FHIR decisions, for the evidence."""
    rx = silver["prescriptions"]
    conditions = tables["condition_occurrence"]
    return {
        "prescriptions_rows": rx.count(),
        "drug_start_from_authored_on": rx.where(F.col("starttime").isNull() & F.col("authored_on").isNotNull()).count(),
        "drug_start_missing": rx.where(drug_start().isNull()).count(),
        "condition_rows": conditions.count(),
        "condition_status_0": conditions.where(F.col("condition_status_concept_id") == 0).count(),
        "admissions_with_ed_time": silver["admissions"].where(F.col("edregtime").isNotNull()).count(),
        "admissions": silver["admissions"].count(),
        "deaths": tables["death"].count(),
    }


def evidence_lines(m: dict[str, Any]) -> list[str]:
    pct = build.pct
    authored, rx = m["drug_start_from_authored_on"], m["prescriptions_rows"]
    return ["", "## FHIR source (delta specs config/mappings/mimic_iv_fhir_demo/, decisions FH-*)", "",
            "| Measure | Rows |", "| --- | ---: |",
            f"| prescriptions rows (Silver) | {m['prescriptions_rows']:,} |",
            f"| of which the drug start is authored_on, no validityPeriod in FHIR (FH-D1) | "
            f"{authored:,} ({pct(authored, rx)}) |",
            f"| of which no start at all (would fail the NOT NULL gate) | {m['drug_start_missing']:,} |",
            f"| condition_occurrence rows with status 0, no diagnosis priority in FHIR (FH-C1) | "
            f"{m['condition_status_0']:,} of {m['condition_rows']:,} |",
            f"| admissions with an ED time from a linked ED Encounter (visit concept 262, V-2) | "
            f"{m['admissions_with_ed_time']:,} of {m['admissions']:,} |",
            f"| death rows, type EHR and no datetime (FH-DT1) | {m['deaths']:,} |"]


def build_tables(spark: SparkSession, source: str, inputs: dict[str, DataFrame], lineage: dict[str, Any],
                 run: RunContext) -> tuple[str, dict[str, DataFrame], dict[str, Any]]:
    """Same contract as build.build_tables: (schema, conformed tables, metrics)."""
    specs = {t: load_spec(source, t) for t in build.TABLES}
    schemas = {s["target"]["schema"] for s in specs.values()}
    if len(schemas) != 1:
        raise build.BuildError(f"specs target more than one schema: {sorted(schemas)}")
    schema = schemas.pop()
    patients, admissions, diagnoses = (inputs[t] for t in ("patients", "admissions", "diagnoses_icd"))
    person_rows = person(patients, specs["person"])
    visits = transforms.visit_occurrence(admissions, specs["visit_occurrence"], source_value="encounter_class")
    conditions, routing = transforms.condition_occurrence(
        diagnoses, admissions, inputs["concept_source"], inputs["maps_to"], specs["condition_occurrence"],
        build.matching_rule(source, "condition_occurrence"), status_column=None, tie_breaker="resource_id")
    cov = build.coverage(source)
    rules = {e["name"]: e for e in cov["entries"]}
    silver = {t: inputs[t] for t in SILVER_TABLES}
    vocab = {t: inputs[t] for t in build.VOCAB_TABLES}
    mapped = all_events(silver, vocab, specs, rules).persist()
    event_tables = {"procedure_occurrence": transforms.procedure_occurrence(mapped, specs["procedure_occurrence"]),
                    "measurement": transforms.measurement(mapped, specs["measurement"]),
                    "observation": transforms.observation(mapped, specs["observation"]),
                    "drug_exposure": transforms.drug_exposure(mapped, specs["drug_exposure"])}
    event_tables = {name: cdm_ddl.conform(df, schema, name).persist() for name, df in event_tables.items()}
    periods = transforms.observation_period({"visit_occurrence": visits, "condition_occurrence": conditions,
                                             **event_tables}, specs["observation_period"])
    source_row = transforms.cdm_source(spark, specs["cdm_source"], vocabulary_version=lineage["vocabulary"]["release"],
                                       run_date=date.fromisoformat(run.started_at[:10]), git_commit=run.git_commit)
    built = {"cdm_source": source_row, "person": person_rows, "observation_period": periods,
             "visit_occurrence": visits, "condition_occurrence": conditions, **event_tables,
             "death": death(patients, specs["death"]),
             "condition_era": transforms.condition_era(conditions, build.PERSISTENCE_DAYS),
             "drug_era": transforms.drug_era(event_tables["drug_exposure"], vocab["drug_ingredient"],
                                             build.PERSISTENCE_DAYS)}
    tables = {name: df if name in event_tables else cdm_ddl.conform(df, schema, name).persist()
              for name, df in built.items()}
    lk_p, lk_v = specs["person"]["lookups"], specs["visit_occurrence"]["lookups"]
    checks = [("person", patients, {"gender": (lk_p["gender"], "gender"), "race": (lk_p["race"], "race_code"),
                                    "ethnicity": (lk_p["ethnicity"], "ethnicity_code")}),
              ("visit_occurrence", admissions, {"admitted_from": (lk_v["admitted_from"], "admission_location"),
                                                "discharged_to": (lk_v["discharged_to"], "discharge_location")})]
    uncovered = {f"{table}.{name}": values for table, df, lookups in checks
                 for name, values in transforms.lookup_metrics(df, lookups).items()}
    metrics = {"routing": routing, "uncovered": uncovered,
               "specs": {t: f"{s['version']} ({s['status']})" for t, s in specs.items()},
               "events": build.event_metrics(mapped, silver, vocab, rules, cov["routing"], tables),
               "fhir": fhir_metrics(silver, tables)}
    mapped.unpersist()
    return schema, tables, metrics
