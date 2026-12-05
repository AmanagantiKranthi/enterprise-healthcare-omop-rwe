"""CMS DE-SynPUF -> OMOP CDM 5.4 transforms (ADR-007; specs config/mappings/cms_desynpuf_sample1/).

Pure functions: Silver DataFrames, the vocabulary snapshot, key maps and the reviewed specs in, CDM DataFrames out.
The orchestration (key maps, gates, Parquet, PostgreSQL) is omop_lakehouse.omop.claims_build.

Claim codes are handled as one event frame (one row per claim, code kind and code after CE-2), mapped to source
concepts and standard targets on the distinct codes only (a few thousand) and routed to the CDM table of the target's
domain (CE-1). Part D events join the same frame. Event columns:
    claim_type, clm_id, kind, level, status, person_id, visit_occurrence_id, provider_id, start_date, end_date,
    source_value, source_concept_id, concept_id, domain, quantity, days_supply
"""

from __future__ import annotations

from functools import reduce
from typing import Any

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from omop_lakehouse.common.specs import constant_concept

YEARS = (2008, 2009, 2010)
CLAIM_TABLES = {"inpatient": ("inpatient_claims",), "outpatient": ("outpatient_claims",),
                "carrier": ("carrier_claims_a", "carrier_claims_b")}
# Code fields: (column, kind, level, status). kind decides the vocabulary rule and the home domain; level and claim
# type decide the type concept (CE-3); status is the diagnosis position (CE-2).
_FACILITY = ([("admtng_icd9_dgns_cd", "dx", "header", "admitting")]
             + [(f"icd9_dgns_cd_{i}", "dx", "header", "principal" if i == 1 else "other") for i in range(1, 11)]
             + [(f"icd9_prcdr_cd_{i}", "px", "header", None) for i in range(1, 7)]
             + [(f"hcpcs_cd_{i}", "hcpcs", "detail", None) for i in range(1, 46)])
CODE_FIELDS = {
    "inpatient": _FACILITY,
    "outpatient": _FACILITY,
    "carrier": ([(f"icd9_dgns_cd_{i}", "dx", "header", "principal" if i == 1 else "other") for i in range(1, 9)]
                + [(f"line_icd9_dgns_cd_{i}", "dx", "detail", "other") for i in range(1, 14)]
                + [(f"hcpcs_cd_{i}", "hcpcs", "detail", None) for i in range(1, 14)]),
}
HOME = {"dx": "Condition", "px": "Procedure", "hcpcs": "Procedure", "ndc": "Drug"}
STATUS_RANK = {"principal": 1, "admitting": 2, "other": 3}
# Vocabulary rule per kind: the source vocabularies tried in order, and whether dots are ignored (CE-1).
VOCABULARY = {"dx": (("ICD9CM",), True), "px": (("ICD9Proc", "ICD9CM"), True), "hcpcs": (("HCPCS",), False),
              "ndc": (("NDC",), False)}
TABLE_OF_DOMAIN = {"Condition": "condition_occurrence", "Procedure": "procedure_occurrence", "Drug": "drug_exposure",
                   "Device": "device_exposure", "Measurement": "measurement", "Observation": "observation"}


def text(col: str | Column) -> Column:
    """NULLIF(TRIM(value), '')."""
    column = F.col(col) if isinstance(col, str) else col
    return F.when(F.trim(column) == "", None).otherwise(F.trim(column))


# --- beneficiaries -----------------------------------------------------------------------------------------------

def beneficiaries(silver: dict[str, DataFrame]) -> DataFrame:
    """The three yearly files as one frame with `year`."""
    frames = [silver[f"beneficiary_summary_{y}"].select(F.lit(y).alias("year"), *[
        "desynpuf_id", "bene_birth_dt", "bene_death_dt", "bene_sex_ident_cd", "bene_race_cd", "sp_state_code",
        "bene_county_cd", "bene_hi_cvrage_tot_mons", "bene_smi_cvrage_tot_mons", "bene_hmo_cvrage_tot_mons",
        "plan_cvrg_mos_num"]) for y in YEARS]
    return reduce(DataFrame.unionByName, frames)


def latest_year(bene: DataFrame) -> DataFrame:
    """One row per person: the latest year that holds the person (CP-1)."""
    w = Window.partitionBy("desynpuf_id").orderBy(F.col("year").desc())
    return bene.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def changing_persons(bene: DataFrame) -> int:
    """Persons whose birth date, sex or race differ between years, or with two different death dates (CP-1,
    reported). A death date that appears in the year of death is not a change."""
    agg = bene.groupBy("desynpuf_id").agg(
        *[F.countDistinct(F.col(c)).alias(c) for c in ("bene_birth_dt", "bene_sex_ident_cd", "bene_race_cd",
                                                       "bene_death_dt")])
    return agg.where(" OR ".join(f"{c} > 1" for c in ("bene_birth_dt", "bene_sex_ident_cd", "bene_race_cd",
                                                        "bene_death_dt"))).count()


def location_key(df: DataFrame) -> Column:
    return F.concat_ws("-", F.col("sp_state_code").cast("string"), F.col("bene_county_cd").cast("string"))


def lookup_value(spec: dict[str, Any], name: str, column: Column) -> Column:
    """A spec lookup with match 'equals' on a text value; unmapped -> 0."""
    expr = F.lit(0)
    for item in spec["lookups"][name]["values"]:
        expr = F.when(column == F.lit(str(item["source_value"])), F.lit(int(item["concept_id"]))).otherwise(expr)
    return expr


def person(latest: DataFrame, spec: dict[str, Any]) -> DataFrame:
    """Input: latest_year joined with person_id and location_id."""
    sex, race = F.col("bene_sex_ident_cd").cast("string"), F.col("bene_race_cd").cast("string")
    return latest.select(
        "person_id",
        lookup_value(spec, "gender", sex).alias("gender_concept_id"),
        F.year("bene_birth_dt").alias("year_of_birth"),
        F.month("bene_birth_dt").alias("month_of_birth"),
        F.dayofmonth("bene_birth_dt").alias("day_of_birth"),
        F.col("bene_birth_dt").cast("timestamp").alias("birth_datetime"),
        lookup_value(spec, "race", race).alias("race_concept_id"),
        lookup_value(spec, "ethnicity", race).alias("ethnicity_concept_id"),
        "location_id",
        F.lit(None).cast("int").alias("provider_id"),
        F.lit(None).cast("int").alias("care_site_id"),
        F.col("desynpuf_id").alias("person_source_value"),
        sex.alias("gender_source_value"),
        F.lit(0).alias("gender_source_concept_id"),
        race.alias("race_source_value"),
        F.lit(0).alias("race_source_concept_id"),
        race.alias("ethnicity_source_value"),
        F.lit(0).alias("ethnicity_source_concept_id"))


def location(latest: DataFrame, spec: dict[str, Any]) -> DataFrame:
    """Input: latest_year with location_id; one row per location."""
    return latest.select(
        "location_id",
        F.lit(None).cast("string").alias("address_1"), F.lit(None).cast("string").alias("address_2"),
        F.lit(None).cast("string").alias("city"), F.col("sp_state_code").cast("string").alias("state"),
        F.lit(None).cast("string").alias("zip"), F.col("bene_county_cd").cast("string").alias("county"),
        location_key(latest).alias("location_source_value"),
        F.lit(constant_concept(spec, "country_concept_id")).alias("country_concept_id"),
        F.lit("US").alias("country_source_value"),
        F.lit(None).cast("double").alias("latitude"), F.lit(None).cast("double").alias("longitude")).dropDuplicates(
        ["location_id"])


def death(bene: DataFrame, spec: dict[str, Any]) -> DataFrame:
    """Input: beneficiaries with person_id. Death date of the latest year that has one (CDE-1)."""
    w = Window.partitionBy("person_id").orderBy(F.col("year").desc())
    rows = bene.where(F.col("bene_death_dt").isNotNull()).withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
    return rows.select(
        "person_id", F.col("bene_death_dt").alias("death_date"),
        F.col("bene_death_dt").cast("timestamp").alias("death_datetime"),
        F.lit(constant_concept(spec, "death_type_concept_id")).alias("death_type_concept_id"),
        F.lit(None).cast("int").alias("cause_concept_id"), F.lit(None).cast("string").alias("cause_source_value"),
        F.lit(None).cast("int").alias("cause_source_concept_id"))


def enrollment(bene: DataFrame) -> DataFrame:
    """Enrolled years as intervals (_s, _e) per desynpuf_id (spec observation_period derived.enrolled_years)."""
    months = F.greatest("bene_hi_cvrage_tot_mons", "bene_smi_cvrage_tot_mons", "bene_hmo_cvrage_tot_mons",
                        "plan_cvrg_mos_num")
    start = F.make_date(F.col("year"), F.lit(1), F.lit(1))
    end = F.least(F.make_date(F.col("year"), F.lit(12), F.lit(31)), F.col("bene_death_dt"))
    return bene.where(months > 0).select("desynpuf_id", start.alias("_s"), end.alias("_e")).where("_s <= _e")


# --- claims and visits -------------------------------------------------------------------------------------------

def claim_rows(silver: dict[str, DataFrame]) -> DataFrame:
    """Every claim row with its claim type and the fields visits need. A claim is one visit (CV-3, revised in spec
    1.1.0): every segment carries the claim's dates, institution and attending NPI, i.e. the first non-empty value in
    segment order, so all segments of a claim share one visit key even when a later segment names another provider
    number. Column `included`: the claim has a from date afterwards."""
    whole = Window.partitionBy("clm_id").orderBy("segment").rowsBetween(Window.unboundedPreceding,
                                                                         Window.unboundedFollowing)

    def claim_value(column: Column) -> Column:
        return F.first(column, ignorenulls=True).over(whole)

    facility = []
    for claim_type in ("inpatient", "outpatient"):
        df = silver[CLAIM_TABLES[claim_type][0]]
        facility.append(df.select(
            F.lit(claim_type).alias("claim_type"), "desynpuf_id", "clm_id", "segment",
            claim_value(F.col("clm_from_dt")).alias("clm_from_dt"),
            claim_value(F.col("clm_thru_dt")).alias("clm_thru_dt"),
            F.col("clm_from_dt").isNull().alias("_date_inherited"),
            claim_value(text("prvdr_num")).alias("institution"),
            claim_value(text("at_physn_npi")).alias("npi")))
    carrier = [silver[t].select(
        F.lit("carrier").alias("claim_type"), "desynpuf_id", "clm_id", F.lit(1).cast("smallint").alias("segment"),
        "clm_from_dt", "clm_thru_dt", F.lit(False).alias("_date_inherited"), text("tax_num_1").alias("institution"),
        text("prf_physn_npi_1").alias("npi")) for t in CLAIM_TABLES["carrier"]]
    rows = reduce(DataFrame.unionByName, facility + carrier)
    rows = rows.withColumn("_date_inherited", F.col("_date_inherited") & F.col("clm_from_dt").isNotNull())
    return rows.withColumn("included", F.col("clm_from_dt").isNotNull())


def segment_conflicts(silver: dict[str, DataFrame]) -> dict[str, int]:
    """Facility claims whose segments name more than one provider number (CV-3: the claim's first value is used for
    every segment; reported)."""
    return {claim_type: silver[CLAIM_TABLES[claim_type][0]].groupBy("clm_id").agg(
        F.countDistinct(text("prvdr_num")).alias("_n")).where("_n > 1").count()
        for claim_type in ("inpatient", "outpatient")}


def own_key() -> Column:
    """ETL-CMS visit key: claim type, person, from, thru, institution."""
    return F.concat_ws("|", "claim_type", "desynpuf_id", F.col("clm_from_dt").cast("string"),
                       F.col("clm_thru_dt").cast("string"), F.coalesce("institution", F.lit("")))


def visit_keys(claims: DataFrame) -> DataFrame:
    """One row per own key with `visit_key` after the inpatient roll-up (CV-1): an outpatient or carrier key whose
    dates lie within an inpatient key of the same person takes the earliest such inpatient key."""
    keys = (claims.where("included").select("claim_type", "desynpuf_id", "clm_from_dt", "clm_thru_dt", "institution")
            .dropDuplicates(["claim_type", "desynpuf_id", "clm_from_dt", "clm_thru_dt", "institution"])
            .withColumn("own_key", own_key()))
    ip = keys.where(F.col("claim_type") == "inpatient").select(
        F.col("desynpuf_id").alias("_p"), F.col("clm_from_dt").alias("_f"), F.col("clm_thru_dt").alias("_t"),
        F.col("own_key").alias("_ip_key"))
    others = keys.where(F.col("claim_type") != "inpatient")
    inside = others.join(ip, (F.col("desynpuf_id") == F.col("_p")) & (F.col("clm_from_dt") >= F.col("_f"))
                         & (F.col("clm_thru_dt") <= F.col("_t")))
    first = Window.partitionBy("own_key").orderBy("_f", "_t", "_ip_key")
    chosen = (inside.withColumn("_rn", F.row_number().over(first)).where("_rn = 1")
              .select("own_key", F.col("_ip_key").alias("_rolled_to")))
    return keys.join(chosen, "own_key", "left").withColumn(
        "visit_key", F.coalesce("_rolled_to", "own_key")).withColumn(
        "rolled_up", F.col("_rolled_to").isNotNull()).drop("_rolled_to")


def claim_visits(claims: DataFrame, keys: DataFrame) -> DataFrame:
    """Included claims with their own_key and visit_key."""
    return claims.where("included").withColumn("own_key", own_key()).join(
        keys.select("own_key", "visit_key", "rolled_up"), "own_key", "inner")


def visit_occurrence(claims_v: DataFrame, spec: dict[str, Any]) -> DataFrame:
    """Input: claim_visits with person_id, visit_occurrence_id, provider_id and care_site_id; one row per visit,
    attributes from the visit key's own claims (the inpatient claim for rolled-up visits)."""
    own = claims_v.where(F.col("own_key") == F.col("visit_key"))
    w = Window.partitionBy("visit_occurrence_id").orderBy("clm_id", "segment")
    first = own.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
    by_claim = spec["concepts"]["visit_by_claim"]
    type_by_claim = spec["concepts"]["type_by_claim"]

    def concept(table: dict[str, Any]) -> Column:
        expr = F.lit(None).cast("int")
        for claim_type, c in table.items():
            expr = F.when(F.col("claim_type") == claim_type, F.lit(int(c["concept_id"]))).otherwise(expr)
        return expr

    visits = first.select(
        "visit_occurrence_id", "person_id", concept(by_claim).alias("visit_concept_id"),
        F.col("clm_from_dt").alias("visit_start_date"), F.col("clm_from_dt").cast("timestamp").alias(
            "visit_start_datetime"),
        F.col("clm_thru_dt").alias("visit_end_date"), F.col("clm_thru_dt").cast("timestamp").alias(
            "visit_end_datetime"),
        concept(type_by_claim).alias("visit_type_concept_id"), "provider_id",
        F.when(F.col("claim_type") != "carrier", F.col("care_site_id")).alias("care_site_id"),
        F.col("claim_type").alias("visit_source_value"), F.lit(0).alias("visit_source_concept_id"),
        F.lit(None).cast("int").alias("admitted_from_concept_id"),
        F.lit(None).cast("string").alias("admitted_from_source_value"),
        F.lit(None).cast("int").alias("discharged_to_concept_id"),
        F.lit(None).cast("string").alias("discharged_to_source_value"))
    order = Window.partitionBy("person_id").orderBy("visit_start_date", "visit_end_date", "visit_occurrence_id")
    return visits.withColumn("preceding_visit_occurrence_id", F.lag("visit_occurrence_id").over(order))


# --- codes and events --------------------------------------------------------------------------------------------

def claim_codes(silver: dict[str, DataFrame], claims_v: DataFrame) -> DataFrame:
    """One row per (claim type, clm_id, kind, code) of the included claims, with the best level and status (CE-2).
    Segments of one claim are one claim."""
    parts = []
    for claim_type, tables in CLAIM_TABLES.items():
        fields = CODE_FIELDS[claim_type]
        stack = ", ".join(f"'{c}', '{k}', '{lvl}', {('NULL' if s is None else repr(s))}, `{c}`"
                          for c, k, lvl, s in fields)
        for table in tables:
            parts.append(silver[table].selectExpr(
                f"'{claim_type}' AS claim_type", "clm_id",
                f"stack({len(fields)}, {stack}) AS (field, kind, level, status, code)"))
    codes = reduce(DataFrame.unionByName, parts).withColumn("code", text("code")).where(F.col("code").isNotNull())
    rank = (F.when(F.col("level") == "header", 0).otherwise(1) * 10
            + F.coalesce(F.create_map(*[x for k, v in STATUS_RANK.items() for x in (F.lit(k), F.lit(v))])[
                F.col("status")], F.lit(9)))
    best = Window.partitionBy("claim_type", "clm_id", "kind", "code").orderBy(rank, "field")
    codes = codes.withColumn("_rn", F.row_number().over(best)).where("_rn = 1").drop("_rn", "field")
    first = Window.partitionBy("claim_type", "clm_id").orderBy("segment")
    heads = (claims_v.withColumn("_rn", F.row_number().over(first)).where("_rn = 1")
             .select("claim_type", "clm_id", "person_id", "visit_occurrence_id", "provider_id",
                     F.col("clm_from_dt").alias("start_date"), F.col("clm_thru_dt").alias("end_date")))
    return codes.join(heads, ["claim_type", "clm_id"], "inner")


def code_map(concept_source: DataFrame, maps_to: DataFrame, codes: DataFrame) -> DataFrame:
    """(kind, code) -> source_concept_id, ambiguous, target, target_domain for the distinct codes only: one row per
    valid 'Maps to' target (a code can map to several); no target -> NULL target."""
    distinct = codes.select("kind", "code").distinct()
    valid = (maps_to.where(F.col("invalid_reason").isNull() & (F.col("target_standard_concept") == "S")
                           & F.col("target_invalid_reason").isNull())
             .select(F.col("concept_id_1").alias("source_concept_id"), F.col("concept_id_2").alias("target"),
                     F.col("target_domain_id").alias("target_domain")).distinct())
    found = []
    for kind, (vocabularies, ignore_dots) in VOCABULARY.items():
        key = F.regexp_replace("concept_code", r"\.", "") if ignore_dots else F.col("concept_code")
        for priority, vocabulary in enumerate(vocabularies):
            found.append(concept_source.where(F.col("vocabulary_id") == vocabulary).select(
                F.lit(kind).alias("kind"), key.alias("code"), F.lit(priority).alias("_priority"),
                F.col("concept_id").alias("source_concept_id")))
    candidates = reduce(DataFrame.unionByName, found).join(distinct, ["kind", "code"], "inner")
    per_code = candidates.groupBy("kind", "code").agg(
        F.min("_priority").alias("_priority"))
    best = candidates.join(per_code, ["kind", "code", "_priority"], "inner")
    resolved = best.groupBy("kind", "code").agg(F.min("source_concept_id").alias("source_concept_id"),
                                                 F.count(F.lit(1)).alias("matches"))
    mapped = distinct.join(resolved, ["kind", "code"], "left").join(valid, "source_concept_id", "left")
    return mapped.select("kind", "code", "source_concept_id", F.coalesce("matches", F.lit(0)).alias("matches"),
                         "target", "target_domain")


def route(rows: DataFrame, mapping: DataFrame) -> DataFrame:
    """Adds source_concept_id (0 when none), concept_id (0 when no target) and domain (the target's, else the kind's
    home domain): one row per target."""
    home = F.create_map(*[x for k, v in HOME.items() for x in (F.lit(k), F.lit(v))])
    out = rows.join(F.broadcast(mapping), ["kind", "code"], "left")
    return out.select(
        "*", F.coalesce("source_concept_id", F.lit(0)).cast("int").alias("_sc"),
        F.coalesce("target", F.lit(0)).cast("int").alias("concept_id"),
        F.coalesce("target_domain", home[F.col("kind")]).alias("domain")).drop(
        "source_concept_id", "target", "target_domain", "matches").withColumnRenamed("_sc", "source_concept_id")


def pde_rows(silver: dict[str, DataFrame]) -> DataFrame:
    """Part D events in the event shape before mapping (CD-1); events without a service date are left out."""
    pde = silver["prescription_drug_events"].where(F.col("srvc_dt").isNotNull())
    days = F.when(F.col("days_suply_num") > 0, F.col("days_suply_num"))
    return pde.select(
        F.lit("part_d").alias("claim_type"), F.col("pde_id").alias("clm_id"), F.lit("ndc").alias("kind"),
        F.lit("part_d").alias("level"), F.lit(None).cast("string").alias("status"),
        text("prod_srvc_id").alias("code"), "desynpuf_id", F.col("srvc_dt").alias("start_date"),
        F.coalesce(F.date_add("srvc_dt", days - 1), F.col("srvc_dt")).alias("end_date"),
        F.when(F.col("qty_dspnsd_num") > 0, F.col("qty_dspnsd_num")).alias("quantity"),
        days.cast("int").alias("days_supply")).where(F.col("code").isNotNull())


def type_concept(spec: dict[str, Any]) -> Column:
    """concepts.type_by_source keyed by '<claim type>_<level>' (CE-3); Part D -> concepts.part_d."""
    expr = F.lit(None).cast("int")
    for name, concept in spec["concepts"]["type_by_source"].items():
        claim_type, level = name.split("_", 1)
        expr = F.when((F.col("claim_type") == claim_type) & (F.col("level") == level),
                      F.lit(int(concept["concept_id"]))).otherwise(expr)
    if "part_d" in spec["concepts"]:
        expr = F.when(F.col("claim_type") == "part_d", F.lit(int(spec["concepts"]["part_d"]["concept_id"]))
                      ).otherwise(expr)
    return expr


EVENT_ORDER = ["person_id", "claim_type", "clm_id", "kind", "code", "concept_id"]


def _event_table(events: DataFrame, domain: str, id_name: str, columns: dict[str, Column]) -> DataFrame:
    """The events of one domain with IDs 1..n in EVENT_ORDER (unique: one row per claim, kind, code and target)."""
    from omop_lakehouse.common.keymap import ordered_ids
    order = [f"_k_{c}" for c in EVENT_ORDER]
    rows = events.where(F.col("domain") == domain).select(
        *[F.col(c).alias(f"_k_{c}") for c in EVENT_ORDER], *[c.alias(n) for n, c in columns.items()])
    return ordered_ids(rows, order, id_name).drop(*order)


def _null(t: str) -> Column:
    return F.lit(None).cast(t)


def condition_occurrence(events: DataFrame, spec: dict[str, Any]) -> DataFrame:
    status = spec["concepts"]["condition_status"]
    status_concept = F.lit(None).cast("int")
    for name, concept in status.items():
        status_concept = F.when(F.col("status") == name, F.lit(int(concept["concept_id"]))).otherwise(status_concept)
    return _event_table(events, "Condition", "condition_occurrence_id", {
        "person_id": F.col("person_id"), "condition_concept_id": F.col("concept_id"),
        "condition_start_date": F.col("start_date"), "condition_start_datetime": F.col("start_date").cast("timestamp"),
        "condition_end_date": F.col("end_date"), "condition_end_datetime": F.col("end_date").cast("timestamp"),
        "condition_type_concept_id": type_concept(spec), "condition_status_concept_id": status_concept,
        "stop_reason": _null("string"), "provider_id": F.col("provider_id"),
        "visit_occurrence_id": F.col("visit_occurrence_id"), "visit_detail_id": _null("int"),
        "condition_source_value": F.col("code"), "condition_source_concept_id": F.col("source_concept_id"),
        "condition_status_source_value": F.col("status")})


def procedure_occurrence(events: DataFrame, spec: dict[str, Any]) -> DataFrame:
    return _event_table(events, "Procedure", "procedure_occurrence_id", {
        "person_id": F.col("person_id"), "procedure_concept_id": F.col("concept_id"),
        "procedure_date": F.col("start_date"), "procedure_datetime": F.col("start_date").cast("timestamp"),
        "procedure_end_date": F.col("end_date"), "procedure_end_datetime": F.col("end_date").cast("timestamp"),
        "procedure_type_concept_id": type_concept(spec), "modifier_concept_id": _null("int"),
        "quantity": _null("int"), "provider_id": F.col("provider_id"),
        "visit_occurrence_id": F.col("visit_occurrence_id"), "visit_detail_id": _null("int"),
        "procedure_source_value": F.col("code"), "procedure_source_concept_id": F.col("source_concept_id"),
        "modifier_source_value": _null("string")})


def drug_exposure(events: DataFrame, spec: dict[str, Any]) -> DataFrame:
    return _event_table(events, "Drug", "drug_exposure_id", {
        "person_id": F.col("person_id"), "drug_concept_id": F.col("concept_id"),
        "drug_exposure_start_date": F.col("start_date"),
        "drug_exposure_start_datetime": F.col("start_date").cast("timestamp"),
        "drug_exposure_end_date": F.col("end_date"),
        "drug_exposure_end_datetime": F.col("end_date").cast("timestamp"),
        "verbatim_end_date": _null("date"), "drug_type_concept_id": type_concept(spec),
        "stop_reason": _null("string"), "refills": _null("int"), "quantity": F.col("quantity"),
        "days_supply": F.col("days_supply"), "sig": _null("string"), "route_concept_id": _null("int"),
        "lot_number": _null("string"), "provider_id": F.col("provider_id"),
        "visit_occurrence_id": F.col("visit_occurrence_id"), "visit_detail_id": _null("int"),
        "drug_source_value": F.col("code"), "drug_source_concept_id": F.col("source_concept_id"),
        "route_source_value": _null("string"), "dose_unit_source_value": _null("string")})


def device_exposure(events: DataFrame, spec: dict[str, Any]) -> DataFrame:
    return _event_table(events, "Device", "device_exposure_id", {
        "person_id": F.col("person_id"), "device_concept_id": F.col("concept_id"),
        "device_exposure_start_date": F.col("start_date"),
        "device_exposure_start_datetime": F.col("start_date").cast("timestamp"),
        "device_exposure_end_date": F.col("end_date"),
        "device_exposure_end_datetime": F.col("end_date").cast("timestamp"),
        "device_type_concept_id": type_concept(spec), "unique_device_id": _null("string"),
        "production_id": _null("string"), "quantity": _null("int"), "provider_id": F.col("provider_id"),
        "visit_occurrence_id": F.col("visit_occurrence_id"), "visit_detail_id": _null("int"),
        "device_source_value": F.col("code"), "device_source_concept_id": F.col("source_concept_id"),
        "unit_concept_id": _null("int"), "unit_source_value": _null("string"), "unit_source_concept_id": _null("int")})


def measurement(events: DataFrame, spec: dict[str, Any]) -> DataFrame:
    return _event_table(events, "Measurement", "measurement_id", {
        "person_id": F.col("person_id"), "measurement_concept_id": F.col("concept_id"),
        "measurement_date": F.col("start_date"), "measurement_datetime": F.col("start_date").cast("timestamp"),
        "measurement_time": _null("string"), "measurement_type_concept_id": type_concept(spec),
        "operator_concept_id": _null("int"), "value_as_number": _null("double"), "value_as_concept_id": _null("int"),
        "unit_concept_id": _null("int"), "range_low": _null("double"), "range_high": _null("double"),
        "provider_id": F.col("provider_id"), "visit_occurrence_id": F.col("visit_occurrence_id"),
        "visit_detail_id": _null("int"), "measurement_source_value": F.col("code"),
        "measurement_source_concept_id": F.col("source_concept_id"), "unit_source_value": _null("string"),
        "unit_source_concept_id": _null("int"), "value_source_value": _null("string"),
        "measurement_event_id": _null("int"), "meas_event_field_concept_id": _null("int")})


def observation(events: DataFrame, spec: dict[str, Any]) -> DataFrame:
    return _event_table(events, "Observation", "observation_id", {
        "person_id": F.col("person_id"), "observation_concept_id": F.col("concept_id"),
        "observation_date": F.col("start_date"), "observation_datetime": F.col("start_date").cast("timestamp"),
        "observation_type_concept_id": type_concept(spec), "value_as_number": _null("double"),
        "value_as_string": _null("string"), "value_as_concept_id": _null("int"), "qualifier_concept_id": _null("int"),
        "unit_concept_id": _null("int"), "provider_id": F.col("provider_id"),
        "visit_occurrence_id": F.col("visit_occurrence_id"), "visit_detail_id": _null("int"),
        "observation_source_value": F.col("code"), "observation_source_concept_id": F.col("source_concept_id"),
        "unit_source_value": _null("string"), "qualifier_source_value": _null("string"),
        "value_source_value": _null("string"), "observation_event_id": _null("int"),
        "obs_event_field_concept_id": _null("int")})


EVENT_BUILDERS = {"condition_occurrence": condition_occurrence, "procedure_occurrence": procedure_occurrence,
                  "drug_exposure": drug_exposure, "device_exposure": device_exposure, "measurement": measurement,
                  "observation": observation}


# --- observation periods, care sites, providers --------------------------------------------------------------------

def observation_period(enrolled: DataFrame, visits: DataFrame, drugs: DataFrame, spec: dict[str, Any]) -> DataFrame:
    """CO-1 (spec 1.1.0): enrolled intervals (with person_id) united with the visits (start .. end) and the dispensing
    date of every drug exposure, merged when they overlap or touch. The drug end date is inferred from the days supply,
    not observed, so it does not extend a period (1.0.0 used it: periods ran past death and past 2010-12-31)."""
    from omop_lakehouse.common.keymap import ordered_ids
    from omop_lakehouse.omop.transforms import islands
    intervals = reduce(DataFrame.unionByName, [
        enrolled.select("person_id", "_s", "_e"),
        visits.select("person_id", F.col("visit_start_date").alias("_s"), F.col("visit_end_date").alias("_e")),
        drugs.select("person_id", F.col("drug_exposure_start_date").alias("_s"),
                     F.col("drug_exposure_start_date").alias("_e"))])
    periods = (islands(intervals, ["person_id"], 1).groupBy("person_id", "_grp")
               .agg(F.min("_s").alias("observation_period_start_date"),
                    F.max("_e").alias("observation_period_end_date")).drop("_grp"))
    periods = periods.withColumn("period_type_concept_id", F.lit(constant_concept(spec, "period_type_concept_id")))
    return ordered_ids(periods, ["person_id", "observation_period_start_date"], "observation_period_id")


def care_site(claims_v: DataFrame, spec: dict[str, Any]) -> DataFrame:
    """Input: included inpatient and outpatient claims with care_site_id (CS-1)."""
    c = spec["concepts"]
    facilities = claims_v.where(F.col("claim_type").isin("inpatient", "outpatient") & F.col("care_site_id").isNotNull())
    per = facilities.groupBy("care_site_id", "institution").agg(
        F.max(F.when(F.col("claim_type") == "inpatient", 1).otherwise(0)).alias("_ip"))
    return per.select(
        "care_site_id", F.lit(None).cast("string").alias("care_site_name"),
        F.when(F.col("_ip") == 1, F.lit(int(c["inpatient_facility"]["concept_id"])))
         .otherwise(F.lit(int(c["outpatient_facility"]["concept_id"]))).alias("place_of_service_concept_id"),
        F.lit(None).cast("int").alias("location_id"), F.col("institution").alias("care_site_source_value"),
        F.when(F.col("_ip") == 1, F.lit("Inpatient Facility")).otherwise(F.lit("Outpatient Facility")).alias(
            "place_of_service_source_value"))


def npis(silver: dict[str, DataFrame], included: DataFrame) -> DataFrame:
    """Every NPI of the included claims (column `key`), for the provider key map (CS-1)."""
    keep = included.select("claim_type", "clm_id").distinct()
    parts = []
    for claim_type, tables in CLAIM_TABLES.items():
        cols = (["at_physn_npi", "op_physn_npi", "ot_physn_npi"] if claim_type != "carrier"
                else [f"prf_physn_npi_{i}" for i in range(1, 14)])
        for table in tables:
            df = silver[table].select(F.lit(claim_type).alias("claim_type"), "clm_id",
                                      F.explode(F.array(*[text(c) for c in cols])).alias("key"))
            parts.append(df.where(F.col("key").isNotNull()))
    return reduce(DataFrame.unionByName, parts).join(keep, ["claim_type", "clm_id"], "inner").select("key").distinct()


def provider(keymap_rows: DataFrame) -> DataFrame:
    """Input: (key = NPI, id) of the NPIs used by this build."""
    return keymap_rows.select(
        F.col("id").alias("provider_id"), F.lit(None).cast("string").alias("provider_name"),
        F.col("key").alias("npi"), F.lit(None).cast("string").alias("dea"),
        F.lit(None).cast("int").alias("specialty_concept_id"), F.lit(None).cast("int").alias("care_site_id"),
        F.lit(None).cast("int").alias("year_of_birth"), F.lit(None).cast("int").alias("gender_concept_id"),
        F.col("key").alias("provider_source_value"), F.lit(None).cast("string").alias("specialty_source_value"),
        F.lit(None).cast("int").alias("specialty_source_concept_id"),
        F.lit(None).cast("string").alias("gender_source_value"),
        F.lit(None).cast("int").alias("gender_source_concept_id"))
