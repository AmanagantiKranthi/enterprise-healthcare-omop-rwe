"""MIMIC-IV Demo → OMOP CDM 5.4 transforms, one function per CDM table, following the reviewed specs in
config/mappings/mimic_iv_demo/ (lookups, constants and literals are read from the specs, not copied into code).
Pure functions: Silver DataFrames and the vocabulary snapshot in, CDM-shaped DataFrames out; no I/O. The Week 4
event tables are cut by domain from omop.events (one mapped row per source row and target)."""

from __future__ import annotations

import re
from datetime import date
from functools import reduce
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from omop_lakehouse.common.specs import SpecError, constant_concept
from omop_lakehouse.omop.lookups import lookup_concept, uncovered

LITERAL = re.compile(r"'([^']*)'")


def null(spark_type: str) -> Column:
    return F.lit(None).cast(spark_type)


def spec_literal(spec: dict[str, Any], column: str) -> str:
    """The first quoted literal in a field's rule, e.g. rule "'5.4'" -> 5.4 (the spec holds the value itself)."""
    found = LITERAL.search(str(spec["fields"][column]["rule"]))
    if not found:
        raise SpecError(f"{spec['spec']}.{column}: rule has no quoted literal")
    return found.group(1)


def visit_start() -> Column:
    """Spec derived.visit_start: the earlier of ED registration and admission (least() ignores NULL)."""
    return F.least(F.col("edregtime"), F.col("admittime"))


def sequence_ids(df: DataFrame, order: list[str], name: str) -> DataFrame:
    """1..n in a total sort order (the caller's columns must be unique together and not NULL): the same input gives
    the same IDs. Only the sort keys go through zipWithIndex (a global Window would pull every row into one
    partition; timestamps never make a round trip through Python); the IDs are joined back on the keys."""
    keys = df.select(*order).orderBy(*order)
    rows = keys.rdd.zipWithIndex().map(lambda pair: (*pair[0], pair[1] + 1))
    ids = df.sparkSession.createDataFrame(rows, keys.schema.add(name, IntegerType(), nullable=False))
    return df.join(ids, order, "inner")


def lookup_metrics(df: DataFrame, checks: dict[str, tuple[dict[str, Any], str]]) -> dict[str, list[str]]:
    """Source values a lookup does not cover (counts go to the evidence, values only to the console)."""
    found = {}
    for name, (lookup, column) in checks.items():
        values = df.where(uncovered(lookup, column)).select(column).distinct().collect()
        found[name] = sorted(str(r[column]) for r in values)
    return found


def person(patients: DataFrame, admissions: DataFrame, spec: dict[str, Any]) -> DataFrame:
    lk = spec["lookups"]
    first = Window.partitionBy("subject_id").orderBy("admittime", "hadm_id")
    race = (admissions.withColumn("_n", F.row_number().over(first)).where(F.col("_n") == 1)
            .select("subject_id", F.col("race").alias("first_admission_race")))
    p = patients.join(race, "subject_id", "left")
    return p.select(
        F.col("subject_id").cast("int").alias("person_id"),
        lookup_concept(lk["gender"], "gender", if_null=0).alias("gender_concept_id"),
        (F.col("anchor_year").cast("int") - F.col("anchor_age").cast("int")).alias("year_of_birth"),
        null("int").alias("month_of_birth"),
        null("int").alias("day_of_birth"),
        null("timestamp").alias("birth_datetime"),
        lookup_concept(lk["race"], "first_admission_race", if_null=0).alias("race_concept_id"),
        lookup_concept(lk["ethnicity"], "first_admission_race", if_null=0).alias("ethnicity_concept_id"),
        null("int").alias("location_id"),
        null("int").alias("provider_id"),
        null("int").alias("care_site_id"),
        F.col("subject_id").cast("string").alias("person_source_value"),
        F.col("gender").alias("gender_source_value"),
        F.lit(0).alias("gender_source_concept_id"),
        F.col("first_admission_race").alias("race_source_value"),
        F.lit(0).alias("race_source_concept_id"),
        F.col("first_admission_race").alias("ethnicity_source_value"),
        F.lit(0).alias("ethnicity_source_concept_id"),
    )


def visit_occurrence(admissions: DataFrame, spec: dict[str, Any], *, source_value: str = "admission_type"
                     ) -> DataFrame:
    """`source_value`: the column for visit_source_value (FHIR: encounter_class, decision FH-V1)."""
    lk, concepts = spec["lookups"], spec["concepts"]
    visits = admissions.select(
        F.col("hadm_id").cast("int").alias("visit_occurrence_id"),
        F.col("subject_id").cast("int").alias("person_id"),
        F.when(F.col("edregtime").isNotNull(), F.lit(int(concepts["er_and_inpatient"]["concept_id"])))
         .otherwise(F.lit(int(concepts["inpatient"]["concept_id"]))).alias("visit_concept_id"),
        visit_start().cast("date").alias("visit_start_date"),
        visit_start().alias("visit_start_datetime"),
        F.col("dischtime").cast("date").alias("visit_end_date"),
        F.col("dischtime").alias("visit_end_datetime"),
        F.lit(constant_concept(spec, "visit_type_concept_id")).alias("visit_type_concept_id"),
        null("int").alias("provider_id"),
        null("int").alias("care_site_id"),
        F.col(source_value).alias("visit_source_value"),
        F.lit(0).alias("visit_source_concept_id"),
        lookup_concept(lk["admitted_from"], "admission_location").alias("admitted_from_concept_id"),
        F.col("admission_location").alias("admitted_from_source_value"),
        lookup_concept(lk["discharged_to"], "discharge_location").alias("discharged_to_concept_id"),
        F.col("discharge_location").alias("discharged_to_source_value"),
    )
    previous = Window.partitionBy("person_id").orderBy("visit_start_datetime", "visit_occurrence_id")
    return visits.withColumn("preceding_visit_occurrence_id", F.lag("visit_occurrence_id").over(previous))


def condition_occurrence(diagnoses: DataFrame, admissions: DataFrame, concept_source: DataFrame,
                         maps_to: DataFrame, spec: dict[str, Any], rule: dict[str, Any], *,
                         status_column: str | None = "seq_num", tie_breaker: str = "seq_num"
                         ) -> tuple[DataFrame, dict[str, Any]]:
    """Rows for the Condition domain and the routing metrics. `rule` is the machine-readable concept-matching rule
    of the spec (config/mappings/coverage.yaml entry for condition_occurrence). `status_column`: the column of the
    condition_status lookup (None: status 0, decision FH-C1); `tie_breaker`: the second ID sort key (FH-C2)."""
    vocab_field, values = rule["vocabulary"]["field"], rule["vocabulary"]["values"]
    vocabulary = F.lit(None).cast("string")
    for source_value, vocabulary_id in values.items():
        matches = F.col(vocab_field).cast("string") == source_value
        vocabulary = F.when(matches, F.lit(vocabulary_id)).otherwise(vocabulary)
    dx = (diagnoses.withColumn("_vocabulary_id", vocabulary)
                   .withColumn("_code", F.trim(F.col(rule["code"]))))

    code = F.regexp_replace("concept_code", r"\.", "") if rule["code_match"] == "ignore_dots" else F.col("concept_code")
    sources = (concept_source.where(F.col("vocabulary_id").isin(list(values.values())))
               .select(F.col("vocabulary_id").alias("_vocabulary_id"), code.alias("_code"),
                       F.col("concept_id").alias("_source_concept_id")))
    per_code = sources.groupBy("_vocabulary_id", "_code").agg(F.count(F.lit(1)).alias("_n"),
                                                             F.min("_source_concept_id").alias("_source_concept_id"))
    dx = dx.join(per_code, ["_vocabulary_id", "_code"], "left")
    ambiguous = dx.where(F.col("_n") > 1).select("_vocabulary_id", "_code").distinct().count()

    targets = (maps_to.where(F.col("invalid_reason").isNull() & (F.col("target_standard_concept") == "S")
                             & F.col("target_invalid_reason").isNull())
               .select(F.col("concept_id_1").alias("_source_concept_id"),
                       F.col("concept_id_2").alias("_target_concept_id"),
                       F.col("target_domain_id").alias("_target_domain")).distinct())
    rows = dx.join(targets, "_source_concept_id", "left")
    in_domain = F.col("_target_domain").isNull() | (F.col("_target_domain") == rule["target_domain"])

    stays = admissions.select("hadm_id", visit_start().alias("_start"), F.col("dischtime").alias("_end"))
    if status_column:
        status = lookup_concept(spec["lookups"]["condition_status"], F.col(status_column).cast("string"), if_null=0)
        status_source = F.col(status_column).cast("string")
    else:
        status, status_source = F.lit(0), null("string")
    condition = rows.where(in_domain).join(stays, "hadm_id", "left").select(
        F.col("subject_id").cast("int").alias("person_id"),
        F.coalesce(F.col("_target_concept_id"), F.lit(0)).cast("int").alias("condition_concept_id"),
        F.col("_start").cast("date").alias("condition_start_date"),
        F.col("_start").alias("condition_start_datetime"),
        F.col("_end").cast("date").alias("condition_end_date"),
        F.col("_end").alias("condition_end_datetime"),
        F.lit(constant_concept(spec, "condition_type_concept_id")).alias("condition_type_concept_id"),
        status.alias("condition_status_concept_id"),
        null("string").alias("stop_reason"),
        null("int").alias("provider_id"),
        F.col("hadm_id").cast("int").alias("visit_occurrence_id"),
        null("int").alias("visit_detail_id"),
        F.col("icd_code").alias("condition_source_value"),
        F.coalesce(F.col("_source_concept_id"), F.lit(0)).cast("int").alias("condition_source_concept_id"),
        status_source.alias("condition_status_source_value"),
        # sort keys of decision C-1, dropped after the IDs are assigned
        F.col("hadm_id").alias("_k1"), F.col(tie_breaker).alias("_k2"), F.col("icd_version").alias("_k3"),
        F.col("icd_code").alias("_k4"))
    before_ids = condition.count()
    condition = sequence_ids(condition, ["_k1", "_k2", "_k3", "_k4", "condition_concept_id"],
                             "condition_occurrence_id").drop("_k1", "_k2", "_k3", "_k4")

    source_rows = dx.count()
    all_rows = rows.count()
    by_domain = {r["_target_domain"]: r["count"]
                 for r in rows.where(~in_domain).groupBy("_target_domain").count().collect()}
    metrics = {
        "source_rows": source_rows,
        "written": condition.count(),
        "rows_before_ids": before_ids,
        "written_concept_0": condition.where(F.col("condition_concept_id") == 0).count(),
        "routed": sum(by_domain.values()),
        "routed_by_domain": dict(sorted(by_domain.items())),
        "extra_one_to_many": all_rows - source_rows,
        "no_source_concept": dx.where(F.col("_source_concept_id").isNull()).count(),
        "ambiguous_source_codes": ambiguous,
        "by_vocabulary": {r["_vocabulary_id"]: {"rows": r["rows"], "source_concept": r["src"]}
                          for r in dx.groupBy("_vocabulary_id").agg(
                              F.count(F.lit(1)).alias("rows"),
                              F.sum(F.col("_source_concept_id").isNotNull().cast("int")).alias("src")).collect()},
    }
    return condition, metrics


# Start and end date columns of every CDM event table (observation_period spec derived.events, decision O-4).
EVENT_DATES = {"visit_occurrence": ("visit_start_date", "visit_end_date"),
               "condition_occurrence": ("condition_start_date", "condition_end_date"),
               "procedure_occurrence": ("procedure_date", "procedure_end_date"),
               "measurement": ("measurement_date", None),
               "observation": ("observation_date", None),
               "drug_exposure": ("drug_exposure_start_date", "drug_exposure_end_date")}


def event_dates(name: str, df: DataFrame) -> DataFrame:
    start, end = EVENT_DATES[name]
    return df.select("person_id", F.col(start).alias("_s"),
                     (F.coalesce(F.col(end), F.col(start)) if end else F.col(start)).alias("_e"))


def observation_period(tables: dict[str, DataFrame], spec: dict[str, Any]) -> DataFrame:
    """Spec derived.events: every event of the person in the CDM event tables of this ETL; NULL end = start."""
    events = reduce(DataFrame.unionByName, [event_dates(name, df) for name, df in tables.items()])
    periods = events.groupBy("person_id").agg(F.min("_s").alias("observation_period_start_date"),
                                              F.max("_e").alias("observation_period_end_date"))
    return periods.select(
        F.col("person_id").alias("observation_period_id"),          # decision O-2
        "person_id", "observation_period_start_date", "observation_period_end_date",
        F.lit(constant_concept(spec, "period_type_concept_id")).alias("period_type_concept_id"))


def cdm_source(spark: SparkSession, spec: dict[str, Any], *, vocabulary_version: str, run_date: date,
               git_commit: str | None) -> DataFrame:
    """The one metadata row; every literal comes from the spec's rules (decisions CS-1 to CS-3)."""
    if not git_commit:
        raise SpecError("cdm_etl_reference needs the git commit of the run (decision CS-2)")
    row = {
        "cdm_source_name": spec_literal(spec, "cdm_source_name"),
        "cdm_source_abbreviation": spec_literal(spec, "cdm_source_abbreviation"),
        "cdm_holder": spec_literal(spec, "cdm_holder"),
        "source_description": spec_literal(spec, "source_description"),
        "source_documentation_reference": spec_literal(spec, "source_documentation_reference"),
        "cdm_etl_reference": spec_literal(spec, "cdm_etl_reference") + git_commit,
        "source_release_date": date.fromisoformat(spec_literal(spec, "source_release_date")),
        "cdm_release_date": run_date,
        "cdm_version": spec_literal(spec, "cdm_version"),
        "cdm_version_concept_id": constant_concept(spec, "cdm_version_concept_id"),
        "vocabulary_version": vocabulary_version,
    }
    schema = ("cdm_source_name string, cdm_source_abbreviation string, cdm_holder string, source_description string, "
              "source_documentation_reference string, cdm_etl_reference string, source_release_date date, "
              "cdm_release_date date, cdm_version string, cdm_version_concept_id int, vocabulary_version string")
    return spark.createDataFrame([tuple(row.values())], schema)


# --- Week 4 event tables (specs procedure_occurrence, measurement, observation, drug_exposure) ----------------------

ID_ORDER = ["rank", "k1", "k2", "k3", "concept_id"]         # decision EV-1


def type_concept(spec: dict[str, Any]) -> Column:
    """concepts.type_by_source of the spec; a source the spec does not name gives NULL (a NOT NULL gate fails)."""
    expr = F.lit(None).cast("int")
    for source, concept in spec["concepts"]["type_by_source"].items():
        expr = F.when(F.col("source") == source, F.lit(int(concept["concept_id"]))).otherwise(expr)
    return expr


def event_table(events: DataFrame, spec: dict[str, Any], id_name: str, columns: dict[str, Column]) -> DataFrame:
    """The events of the spec's domain, with IDs in the EV-1 order."""
    rows = events.where(F.col("domain") == spec["domain"]).select(
        *ID_ORDER, *[column.alias(name) for name, column in columns.items()])
    return sequence_ids(rows, ID_ORDER, id_name).drop(*ID_ORDER)


def procedure_occurrence(events: DataFrame, spec: dict[str, Any]) -> DataFrame:
    return event_table(events, spec, "procedure_occurrence_id", {
        "person_id": F.col("person_id"),
        "procedure_concept_id": F.col("concept_id"),
        "procedure_date": F.col("start_datetime").cast("date"),
        "procedure_datetime": F.col("start_datetime"),
        "procedure_end_date": F.col("end_datetime").cast("date"),
        "procedure_end_datetime": F.col("end_datetime"),
        "procedure_type_concept_id": type_concept(spec),
        "modifier_concept_id": null("int"),
        "quantity": null("int"),
        "provider_id": null("int"),
        "visit_occurrence_id": F.col("visit_occurrence_id"),
        "visit_detail_id": null("int"),
        "procedure_source_value": F.col("source_value"),
        "procedure_source_concept_id": F.col("source_concept_id"),
        "modifier_source_value": null("string"),
    })


def measurement(events: DataFrame, spec: dict[str, Any]) -> DataFrame:
    return event_table(events, spec, "measurement_id", {
        "person_id": F.col("person_id"),
        "measurement_concept_id": F.col("concept_id"),
        "measurement_date": F.col("start_datetime").cast("date"),
        "measurement_datetime": F.col("start_datetime"),
        "measurement_time": null("string"),
        "measurement_type_concept_id": type_concept(spec),
        "operator_concept_id": F.col("operator_concept_id"),
        "value_as_number": F.col("value_as_number"),
        "value_as_concept_id": null("int"),
        "unit_concept_id": F.col("unit_concept_id"),
        "range_low": F.col("range_low"),
        "range_high": F.col("range_high"),
        "provider_id": null("int"),
        "visit_occurrence_id": F.col("visit_occurrence_id"),
        "visit_detail_id": null("int"),
        "measurement_source_value": F.col("source_value"),
        "measurement_source_concept_id": F.col("source_concept_id"),
        "unit_source_value": F.col("unit_source_value"),
        "unit_source_concept_id": null("int"),
        "value_source_value": F.col("value_source_value"),
        "measurement_event_id": null("int"),
        "meas_event_field_concept_id": null("int"),
    })


def observation(events: DataFrame, spec: dict[str, Any]) -> DataFrame:
    return event_table(events, spec, "observation_id", {
        "person_id": F.col("person_id"),
        "observation_concept_id": F.col("concept_id"),
        "observation_date": F.col("start_datetime").cast("date"),
        "observation_datetime": F.col("start_datetime"),
        "observation_type_concept_id": type_concept(spec),
        "value_as_number": F.col("value_as_number"),
        "value_as_string": F.col("value_as_string"),
        "value_as_concept_id": F.col("value_as_concept_id"),
        "qualifier_concept_id": null("int"),
        "unit_concept_id": F.col("unit_concept_id"),
        "provider_id": null("int"),
        "visit_occurrence_id": F.col("visit_occurrence_id"),
        "visit_detail_id": null("int"),
        "observation_source_value": F.col("source_value"),
        "observation_source_concept_id": F.col("source_concept_id"),
        "unit_source_value": F.col("unit_source_value"),
        "qualifier_source_value": null("string"),
        "value_source_value": F.col("value_source_value"),
        "observation_event_id": null("int"),
        "obs_event_field_concept_id": null("int"),
    })


def drug_exposure(events: DataFrame, spec: dict[str, Any]) -> DataFrame:
    end = F.coalesce(F.col("end_datetime"), F.col("start_datetime"))          # routed procedures: the chartdate
    return event_table(events, spec, "drug_exposure_id", {
        "person_id": F.col("person_id"),
        "drug_concept_id": F.col("concept_id"),
        "drug_exposure_start_date": F.col("start_datetime").cast("date"),
        "drug_exposure_start_datetime": F.col("start_datetime"),
        "drug_exposure_end_date": end.cast("date"),
        "drug_exposure_end_datetime": end,
        "verbatim_end_date": null("date"),
        "drug_type_concept_id": type_concept(spec),
        "stop_reason": null("string"),
        "refills": null("int"),
        "quantity": F.col("quantity"),
        "days_supply": null("int"),
        "sig": null("string"),
        "route_concept_id": F.col("route_concept_id"),
        "lot_number": null("string"),
        "provider_id": null("int"),
        "visit_occurrence_id": F.col("visit_occurrence_id"),
        "visit_detail_id": null("int"),
        "drug_source_value": F.col("source_value"),
        "drug_source_concept_id": F.col("source_concept_id"),
        "route_source_value": F.col("route_source_value"),
        "dose_unit_source_value": F.col("dose_unit_source_value"),
    })


def death(patients: DataFrame, admissions: DataFrame, spec: dict[str, Any]) -> DataFrame:
    """Every patient with dod (DT-1); the in-hospital deathtime as datetime when it falls on dod (DT-2), type by
    where the death is known from (DT-3)."""
    in_hospital = (admissions.where(F.col("deathtime").isNotNull()).groupBy("subject_id")
                   .agg(F.max("deathtime").alias("_deathtime")))
    rows = patients.where(F.col("dod").isNotNull()).join(in_hospital, "subject_id", "left")
    concepts = spec["concepts"]
    return rows.select(
        F.col("subject_id").cast("int").alias("person_id"),
        F.col("dod").alias("death_date"),
        F.when(F.col("_deathtime").cast("date") == F.col("dod"), F.col("_deathtime")).alias("death_datetime"),
        F.when(F.col("_deathtime").isNotNull(), F.lit(int(concepts["in_hospital"]["concept_id"])))
         .otherwise(F.lit(int(concepts["state_record"]["concept_id"]))).alias("death_type_concept_id"),
        null("int").alias("cause_concept_id"),
        null("string").alias("cause_source_value"),
        null("int").alias("cause_source_concept_id"))


def islands(df: DataFrame, keys: list[str], gap_days: int) -> DataFrame:
    """Adds _grp: per key, rows sorted by (_s, _e) start a new group when _s is more than gap_days after the latest
    _e seen so far (condition_era/drug_era derived.era; equals the OHDSI end-date padding)."""
    order = Window.partitionBy(*keys).orderBy("_s", "_e")
    before = order.rowsBetween(Window.unboundedPreceding, -1)
    df = df.withColumn("_prev", F.max("_e").over(before))
    new = (F.col("_prev").isNull() | (F.col("_s") > F.date_add(F.col("_prev"), gap_days))).cast("int")
    return df.withColumn("_grp", F.sum(new).over(order.rowsBetween(Window.unboundedPreceding, 0)))


def condition_era(conditions: DataFrame, gap_days: int = 30) -> DataFrame:
    rows = conditions.where(F.col("condition_concept_id") != 0).select(
        "person_id", F.col("condition_concept_id").alias("_c"), F.col("condition_start_date").alias("_s"),
        F.coalesce("condition_end_date", "condition_start_date").alias("_e"))
    eras = (islands(rows, ["person_id", "_c"], gap_days).groupBy("person_id", "_c", "_grp")
            .agg(F.min("_s").alias("condition_era_start_date"), F.max("_e").alias("condition_era_end_date"),
                 F.count(F.lit(1)).cast("int").alias("condition_occurrence_count")))
    eras = eras.select(F.col("person_id"), F.col("_c").alias("condition_concept_id"), "condition_era_start_date",
                       "condition_era_end_date", "condition_occurrence_count")
    return sequence_ids(eras, ["person_id", "condition_concept_id", "condition_era_start_date"], "condition_era_id")


def drug_era(drugs: DataFrame, drug_ingredient: DataFrame, gap_days: int = 30) -> DataFrame:
    """Ingredient-level eras: exposures -> sub-exposures (overlapping or touching) -> eras (gap <= 30 days);
    gap_days = era length - days of its sub-exposures (drug_era derived)."""
    pairs = drug_ingredient.select(F.col("drug_concept_id").alias("_d"), F.col("ingredient_concept_id").alias("_c"))
    rows = (drugs.where(F.col("drug_concept_id") != 0)
            .join(pairs, F.col("drug_concept_id") == F.col("_d"))
            .select("person_id", "_c", F.col("drug_exposure_start_date").alias("_s"),
                    F.col("drug_exposure_end_date").alias("_e")))
    subs = (islands(rows, ["person_id", "_c"], 0).groupBy("person_id", "_c", "_grp")
            .agg(F.min("_s").alias("_s"), F.max("_e").alias("_e"), F.count(F.lit(1)).alias("_n"))
            .drop("_grp").withColumn("_days", F.datediff("_e", "_s")))
    eras = (islands(subs, ["person_id", "_c"], gap_days).groupBy("person_id", "_c", "_grp")
            .agg(F.min("_s").alias("drug_era_start_date"), F.max("_e").alias("drug_era_end_date"),
                 F.sum("_n").cast("int").alias("drug_exposure_count"), F.sum("_days").alias("_exposed")))
    eras = eras.select("person_id", F.col("_c").alias("drug_concept_id"), "drug_era_start_date", "drug_era_end_date",
                       "drug_exposure_count",
                       (F.datediff("drug_era_end_date", "drug_era_start_date") - F.col("_exposed")).cast("int")
                       .alias("gap_days"))
    return sequence_ids(eras, ["person_id", "drug_concept_id", "drug_era_start_date"], "drug_era_id")
