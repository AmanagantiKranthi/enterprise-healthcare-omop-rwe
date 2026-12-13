"""Week 4 event sources: every source row is mapped to standard concepts and routed to the CDM table of the target's
domain (Week 4 decisions D6, D7; spec decisions EV-1 to EV-3). Pure functions: Silver DataFrames, the vocabulary
snapshot and the reviewed specs in, one DataFrame of events out; the CDM tables are cut from it by domain.

Event columns (one row per source row and target; a row without a target keeps its home domain and concept 0):
    source, rank, k1, k2, k3            the source table and the ID sort keys of decision EV-1
    domain, concept_id, source_value, source_concept_id
    person_id, visit_occurrence_id, start_datetime, end_datetime
    value_as_number, value_as_string, value_as_concept_id, value_source_value, operator_concept_id,
    unit_concept_id, unit_source_value, range_low, range_high,
    quantity, route_concept_id, route_source_value, dose_unit_source_value
"""

from __future__ import annotations

from functools import reduce
from typing import Any

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from omop_lakehouse.common.specs import SpecError
from omop_lakehouse.omop.lookups import lookup_concept

RANK = {"diagnoses_icd": 1, "procedures_icd": 2, "hcpcsevents": 3, "labevents": 4, "prescriptions": 5,
        "admissions": 6, "drgcodes": 7}
HOME = {"diagnoses_icd": "Condition", "procedures_icd": "Procedure", "hcpcsevents": "Procedure",
        "labevents": "Measurement", "prescriptions": "Drug", "admissions": "Observation", "drgcodes": "Observation"}
ADMISSION_FIELDS = (("insurance", "Insurance", 1), ("marital_status", "Marital status", 2), ("language", "Language", 3))
# drug_label of the drug_exposure spec (OHDSI/MIMIC lk_drug.sql): container rows take the pharmacy medication
CONTAINERS = ("Bag", "Vial", "Syringe", "Syringe.", "Syringe (Neonatal)", "Syringe (Chemo)", "Soln", "Soln.",
              "Sodium Chloride 0.9%  Flush")
PLAIN_NUMBER = r"^[0-9]+([.][0-9]+)?$"

COLUMNS = {
    "source": "string", "rank": "int", "k1": "bigint", "k2": "bigint", "k3": "string",
    "domain": "string", "concept_id": "int", "source_value": "string", "source_concept_id": "int",
    "person_id": "int", "visit_occurrence_id": "int", "start_datetime": "timestamp", "end_datetime": "timestamp",
    "value_as_number": "double", "value_as_string": "string", "value_as_concept_id": "int",
    "value_source_value": "string", "operator_concept_id": "int", "unit_concept_id": "int",
    "unit_source_value": "string", "range_low": "double", "range_high": "double", "quantity": "double",
    "route_concept_id": "int", "route_source_value": "string", "dose_unit_source_value": "string",
}


def text(col: str | Column) -> Column:
    """NULLIF(TRIM(value), ''): an empty or blank text is no value."""
    column = F.col(col) if isinstance(col, str) else col
    return F.when(F.trim(column) == "", None).otherwise(F.trim(column))


def visit_start() -> Column:
    return F.least(F.col("edregtime"), F.col("admittime"))


def stays(admissions: DataFrame) -> DataFrame:
    return admissions.select("hadm_id", visit_start().alias("_visit_start"), F.col("dischtime").alias("_visit_end"))


def shape(df: DataFrame, source: str, **columns: Column) -> DataFrame:
    """The event columns in a fixed order; columns a source does not have are NULL."""
    columns.setdefault("rank", F.lit(RANK[source]))
    columns.setdefault("source", F.lit(source))
    return df.select(*[(columns[c] if c in columns else F.lit(None)).cast(t).alias(c) for c, t in COLUMNS.items()])


# --- concept matching -----------------------------------------------------------------------------------------------

def vocabulary_of(rule: dict[str, Any]) -> Column:
    """The source vocabulary of a row, from a coverage.yaml entry (field + values, value, or by_pattern)."""
    v = rule["vocabulary"]
    if "value" in v:
        return F.lit(v["value"])
    if "field" in v:
        expr = F.lit(None).cast("string")
        for source_value, vocabulary_id in v["values"].items():
            expr = F.when(F.col(v["field"]).cast("string") == str(source_value), F.lit(vocabulary_id)).otherwise(expr)
        return expr
    if "by_pattern" in v:
        expr = F.lit(None).cast("string")
        for item in reversed(v["by_pattern"]):                      # first match wins
            expr = F.when(F.trim(F.col(rule["code"])).rlike(item["pattern"]), F.lit(item["vocabulary"])).otherwise(expr)
        return expr
    raise SpecError(f"coverage entry {rule['name']}: unknown vocabulary rule {sorted(v)}")


def vocabularies(rule: dict[str, Any]) -> list[str]:
    v = rule["vocabulary"]
    if "value" in v:
        return [v["value"]]
    if "field" in v:
        return list(v["values"].values())
    return [item["vocabulary"] for item in v["by_pattern"]]


def code_of(rule: dict[str, Any]) -> Column:
    code = text(rule["code"])
    missing = [str(m) for m in rule.get("missing_codes", [])]
    return F.when(code.isin(missing), None).otherwise(code) if missing else code


def valid_targets(maps_to: DataFrame) -> DataFrame:
    return (maps_to.where(F.col("invalid_reason").isNull() & (F.col("target_standard_concept") == "S")
                          & F.col("target_invalid_reason").isNull())
            .select(F.col("concept_id_1").alias("_source_concept_id"), F.col("concept_id_2").alias("_target"),
                    F.col("target_domain_id").alias("_target_domain")).distinct())


def map_codes(df: DataFrame, rule: dict[str, Any], concept_source: DataFrame, maps_to: DataFrame) -> DataFrame:
    """Adds _source_concept_id (NULL: not found), _n (source concepts with this code; > 1 is ambiguous), _target and
    _target_domain (NULL: no valid standard 'Maps to'); one row per target (a code can map to several)."""
    names = vocabularies(rule)
    code = (F.regexp_replace("concept_code", r"\.", "") if rule["code_match"] == "ignore_dots"
            else F.col("concept_code"))
    per_code = (concept_source.where(F.col("vocabulary_id").isin(names))
                .select(F.col("vocabulary_id").alias("_vocabulary_id"), code.alias("_code"), "concept_id")
                .groupBy("_vocabulary_id", "_code")
                .agg(F.count(F.lit(1)).alias("_n"), F.min("concept_id").alias("_source_concept_id")))
    df = df.withColumn("_vocabulary_id", vocabulary_of(rule)).withColumn("_code", code_of(rule))
    return df.join(per_code, ["_vocabulary_id", "_code"], "left").join(valid_targets(maps_to), "_source_concept_id",
                                                                     "left")


def custom_targets(stcm: DataFrame, stcm_target: DataFrame, vocabulary_id: str, prefix: str) -> DataFrame:
    """SOURCE_TO_CONCEPT_MAP rows of one source vocabulary: (<prefix>_code, <prefix>_target, <prefix>_domain)."""
    rows = stcm.where((F.col("source_vocabulary_id") == vocabulary_id) & F.col("invalid_reason").isNull())
    domains = stcm_target.select(F.col("concept_id").alias("target_concept_id"), "domain_id")
    return rows.join(domains, "target_concept_id", "left").select(
        F.col("source_code").alias(f"{prefix}_code"), F.col("target_concept_id").alias(f"{prefix}_target"),
        F.col("domain_id").alias(f"{prefix}_domain"))


def custom_map(df: DataFrame, value: Column, stcm: DataFrame, stcm_target: DataFrame, vocabulary_id: str,
               prefix: str) -> DataFrame:
    """Left join of a value to its custom-map target (the map has one target per code, checked in the build)."""
    targets = custom_targets(stcm, stcm_target, vocabulary_id, prefix)
    return (df.withColumn(f"{prefix}_code", value).join(targets, f"{prefix}_code", "left"))


def routed(df: DataFrame, home: str) -> tuple[Column, Column, Column]:
    """(domain, concept_id, source_concept_id) after map_codes: the target's domain, or the home domain and 0."""
    return (F.coalesce(F.col("_target_domain"), F.lit(home)), F.coalesce(F.col("_target"), F.lit(0)),
            F.coalesce(F.col("_source_concept_id"), F.lit(0)))


# --- sources ------------------------------------------------------------------------------------------------------

def billing(source: str, df: DataFrame, rule: dict[str, Any], admissions: DataFrame, concept_source: DataFrame,
            maps_to: DataFrame) -> DataFrame:
    """diagnoses_icd, procedures_icd, hcpcsevents. Diagnoses are dated by their visit (decision C-2), the others by
    chartdate at midnight (PR-1); hcpcsevents without chartdate take the visit start (Silver rule HC-W1)."""
    mapped = map_codes(df, rule, concept_source, maps_to).join(stays(admissions), "hadm_id", "left")
    domain, concept, source_concept = routed(mapped, HOME[source])
    if source == "diagnoses_icd":
        start, end = F.col("_visit_start"), F.col("_visit_end")
        k3 = F.concat_ws(":", F.col("icd_version").cast("string"), F.col("icd_code"))
    elif source == "procedures_icd":
        start, end = F.col("chartdate").cast("timestamp"), F.lit(None)
        k3 = F.concat_ws(":", F.col("icd_version").cast("string"), F.col("icd_code"))
    else:
        start, end = F.coalesce(F.col("chartdate").cast("timestamp"), F.col("_visit_start")), F.lit(None)
        k3 = F.col("hcpcs_cd")
    return shape(mapped, source, k1=F.col("hadm_id"), k2=F.col("seq_num"), k3=k3, domain=domain,
                 concept_id=concept, source_value=F.col(rule["code"]), source_concept_id=source_concept,
                 person_id=F.col("subject_id"), visit_occurrence_id=F.col("hadm_id"), start_datetime=start,
                 end_datetime=end)


def lab_visits(labevents: DataFrame, admissions: DataFrame) -> DataFrame:
    """labevent_id -> visit: hadm_id, else the person's earliest visit whose window contains charttime (M-2)."""
    open_ = labevents.where(F.col("hadm_id").isNull()).select("labevent_id", "subject_id", "charttime")
    windows = admissions.select(F.col("subject_id"), F.col("hadm_id").alias("_hadm"), visit_start().alias("_s"),
                                F.col("dischtime").alias("_e"))
    hits = (open_.join(windows, "subject_id")
            .where((F.col("charttime") >= F.col("_s")) & (F.col("charttime") <= F.col("_e")))
            .withColumn("_n", F.row_number().over(Window.partitionBy("labevent_id").orderBy("_s", "_hadm")))
            .where(F.col("_n") == 1).select("labevent_id", F.col("_hadm").alias("_window_hadm")))
    return labevents.join(hits, "labevent_id", "left").withColumn(
        "_visit", F.coalesce(F.col("hadm_id"), F.col("_window_hadm")))


def units(df: DataFrame, concept_unit: DataFrame, stcm: DataFrame, stcm_target: DataFrame,
          vocabulary_id: str) -> tuple[DataFrame, Column]:
    """unit_concept_id (M-4): empty -> NULL; exact valid standard UCUM code; else the custom unit map; else 0."""
    ucum = (concept_unit.where((F.col("standard_concept") == "S") & F.col("invalid_reason").isNull())
            .groupBy(F.col("concept_code").alias("_unit_code"))
            .agg(F.min("concept_id").alias("_ucum"), F.count(F.lit(1)).alias("_ucum_n")))
    df = df.withColumn("_unit_code", text("valueuom")).join(ucum, "_unit_code", "left")
    df = custom_map(df, F.col("_unit_code"), stcm, stcm_target, vocabulary_id, "_unit")
    concept = F.when(F.col("_unit_code").isNull(), None).otherwise(
        F.coalesce(F.col("_ucum"), F.col("_unit_target"), F.lit(0)))
    return df, concept


def labs(labevents: DataFrame, admissions: DataFrame, spec: dict[str, Any], vocab: dict[str, DataFrame]) -> DataFrame:
    maps = spec["custom_maps"]
    df = lab_visits(labevents, admissions)
    df = custom_map(df, F.col("itemid").cast("string"), vocab["stcm"], vocab["stcm_target"], maps["lab_item"], "_item")
    df, unit = units(df, vocab["concept_unit"], vocab["stcm"], vocab["stcm_target"], maps["unit"])
    operator = lookup_concept(spec["lookups"]["operator"], "value")
    return shape(df, "labevents", k1=F.col("labevent_id"), k2=F.lit(0), k3=F.lit(""),
                 domain=F.coalesce(F.col("_item_domain"), F.lit(HOME["labevents"])),
                 concept_id=F.coalesce(F.col("_item_target"), F.lit(0)),
                 source_value=F.col("itemid").cast("string"), source_concept_id=F.lit(0),
                 person_id=F.col("subject_id"), visit_occurrence_id=F.col("_visit"),
                 start_datetime=F.col("charttime"), value_as_number=F.col("valuenum"),
                 value_source_value=F.col("value"), operator_concept_id=F.when(operator != 0, operator),
                 unit_concept_id=unit, unit_source_value=F.col("_unit_code"),
                 range_low=F.col("ref_range_lower"), range_high=F.col("ref_range_upper"))


def drug_label() -> Column:
    medication = F.when(F.col("drug").isin(list(CONTAINERS)), F.col("medication")).otherwise(F.col("drug"))
    strength = F.coalesce(F.col("prod_strength"), F.lit(""))
    return F.trim(F.concat(F.coalesce(medication, F.lit("")), F.lit(" "), strength))


def prescriptions(rx: DataFrame, pharmacy: DataFrame, rule: dict[str, Any], spec: dict[str, Any],
                  vocab: dict[str, DataFrame]) -> DataFrame:
    """NDC 'Maps to' first, then the label map, else 0 (DR-1); end = stoptime unless before the start (event_end)."""
    maps = spec["custom_maps"]
    df = rx.join(pharmacy.select("pharmacy_id", "medication"), "pharmacy_id", "left").withColumn("_label", drug_label())
    df = map_codes(df, rule, vocab["concept_source"], vocab["maps_to"])
    df = custom_map(df, F.when(F.col("_target").isNull(), F.col("_label")), vocab["stcm"], vocab["stcm_target"],
                    maps["drug_label"], "_drug")
    df = custom_map(df, text("route"), vocab["stcm"], vocab["stcm_target"], maps["route"], "_route")
    ndc = code_of(rule)
    end = F.when(F.col("stoptime") >= F.col("starttime"), F.col("stoptime")).otherwise(F.col("starttime"))
    quantity = F.when(F.trim("form_val_disp").rlike(PLAIN_NUMBER), F.trim("form_val_disp").cast("double"))
    return shape(df, "prescriptions", k1=F.col("pharmacy_id"), k2=F.lit(0),
                 k3=F.concat_ws(":", F.col("drug_type"), F.col("drug")),
                 domain=F.coalesce(F.col("_target_domain"), F.col("_drug_domain"), F.lit(HOME["prescriptions"])),
                 concept_id=F.coalesce(F.col("_target"), F.col("_drug_target"), F.lit(0)),
                 source_value=F.coalesce(ndc, F.substring(F.col("_label"), 1, 50)),
                 source_concept_id=F.coalesce(F.col("_source_concept_id"), F.lit(0)),
                 person_id=F.col("subject_id"), visit_occurrence_id=F.col("hadm_id"),
                 start_datetime=F.col("starttime"), end_datetime=end, quantity=quantity,
                 route_concept_id=F.when(F.col("_route_code").isNotNull(),
                                         F.coalesce(F.col("_route_target"), F.lit(0))),
                 route_source_value=F.col("_route_code"), dose_unit_source_value=text("form_unit_disp"))


def observed_value(df: DataFrame, value: Column, vocab: dict[str, DataFrame], vocabulary_id: str) -> DataFrame:
    return custom_map(df.withColumn("_value", value), F.col("_value"), vocab["stcm"], vocab["stcm_target"],
                      vocabulary_id, "_val")


def admission_facts(admissions: DataFrame, spec: dict[str, Any], vocab: dict[str, DataFrame]) -> DataFrame:
    """One OBSERVATION row per admission and recorded insurance, marital status and language (OB-1, OB-2)."""
    parts = []
    for field, label, k2 in ADMISSION_FIELDS:
        df = observed_value(admissions, text(field), vocab, spec["custom_maps"][field])
        df = df.where(F.col("_value").isNotNull())
        concept = int(spec["concepts"]["observation_by_field"][field]["concept_id"])
        parts.append(shape(df, "admissions", k1=F.col("hadm_id"), k2=F.lit(k2), k3=F.lit(""),
                           domain=F.lit("Observation"), concept_id=F.lit(concept), source_value=F.lit(label),
                           source_concept_id=F.lit(0), person_id=F.col("subject_id"),
                           visit_occurrence_id=F.col("hadm_id"), start_datetime=visit_start(),
                           value_as_string=F.substring("_value", 1, 60),
                           value_as_concept_id=F.coalesce(F.col("_val_target"), F.lit(0)),
                           value_source_value=F.substring("_value", 1, 50)))
    return reduce(DataFrame.unionByName, parts)


def drg_facts(drgcodes: DataFrame, admissions: DataFrame, spec: dict[str, Any], vocab: dict[str, DataFrame]
              ) -> DataFrame:
    """One OBSERVATION row per drgcodes row: concept 'Cost containment', the description as its value (OB-1..OB-4)."""
    df = observed_value(drgcodes, text("description"), vocab, spec["custom_maps"]["drg"])
    df = df.join(admissions.select("hadm_id", "admittime", "edregtime"), "hadm_id", "left")
    concept = int(spec["concepts"]["observation_by_field"]["drg"]["concept_id"])
    return shape(df, "drgcodes", k1=F.col("hadm_id"), k2=F.lit(0), k3=F.col("drg_type"), domain=F.lit("Observation"),
                 concept_id=F.lit(concept), source_value=F.concat_ws(":", F.col("drg_type"), F.col("drg_code")),
                 source_concept_id=F.lit(0), person_id=F.col("subject_id"), visit_occurrence_id=F.col("hadm_id"),
                 start_datetime=visit_start(), value_as_string=F.substring("_value", 1, 60),
                 value_as_concept_id=F.when(F.col("_value").isNotNull(), F.coalesce(F.col("_val_target"), F.lit(0))),
                 value_source_value=F.substring("_value", 1, 50))


def all_events(silver: dict[str, DataFrame], vocab: dict[str, DataFrame], specs: dict[str, dict[str, Any]],
               rules: dict[str, dict[str, Any]]) -> DataFrame:
    """Every Week 4 event, one row per source row and target. CONDITION_OCCURRENCE keeps its own transform (spec
    1.0.x); its diagnoses rows outside the Condition domain come from here."""
    adm = silver["admissions"]
    parts = [billing("diagnoses_icd", silver["diagnoses_icd"], rules["diagnoses"], adm, vocab["concept_source"],
                     vocab["maps_to"]),
             billing("procedures_icd", silver["procedures_icd"], rules["procedures"], adm, vocab["concept_source"],
                     vocab["maps_to"]),
             billing("hcpcsevents", silver["hcpcsevents"], rules["hcpcs"], adm, vocab["concept_source"],
                     vocab["maps_to"]),
             labs(silver["labevents"], adm, specs["measurement"], vocab),
             prescriptions(silver["prescriptions"], silver["pharmacy"], rules["prescriptions"],
                           specs["drug_exposure"], vocab),
             admission_facts(adm, specs["observation"], vocab),
             drg_facts(silver["drgcodes"], adm, specs["observation"], vocab)]
    return reduce(DataFrame.unionByName, parts)


def ambiguous_codes(silver: dict[str, DataFrame], vocab: dict[str, DataFrame], rules: dict[str, dict[str, Any]]
                    ) -> dict[str, int]:
    """Source codes that match more than one source concept, per entry (the join would duplicate rows; gate 0)."""
    tables = {"procedures": "procedures_icd", "hcpcs": "hcpcsevents", "prescriptions": "prescriptions"}
    found = {}
    for name, table in tables.items():
        if table not in silver or name not in rules:              # a source without this table (FHIR: hcpcsevents)
            continue
        mapped = map_codes(silver[table], rules[name], vocab["concept_source"], vocab["maps_to"])
        found[name] = mapped.where(F.col("_n") > 1).select("_vocabulary_id", "_code").distinct().count()
    ucum = vocab["concept_unit"].where((F.col("standard_concept") == "S") & F.col("invalid_reason").isNull())
    used = silver["labevents"].select(text("valueuom").alias("concept_code")).distinct()
    found["ucum_units"] = (ucum.join(used, "concept_code").groupBy("concept_code").count()
                           .where(F.col("count") > 1).count())
    return found
