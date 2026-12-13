"""FHIR adapter for Silver: latest Bronze FHIR batches → text columns shaped like the MIMIC-IV tables.

Bronze keeps each FHIR resource as its raw JSON text (bronze.py, format: ndjson). Silver's checks (types, required
columns, keys, references, rules, quarantine and the balance gate) work on text columns, so for a source with
`adapter: fhir` this module turns resources into the columns of each Silver table, as text, and silver/build.py runs
the same checks as for the CSV source. Nothing is typed or dropped here: a value that does not fit is passed on as
received and caught by Silver.

Conventions (checked against the MIMIC-IV Demo CSV files on 2026-12-13, see config/lakehouse/silver.yaml):
- dateTime values carry the offset the converter added by date (-04:00 or -05:00). MIMIC times are local wall times,
  so the offset is dropped, not applied: 2180-05-06T22:23:00-04:00 → 2180-05-06 22:23:00. Any other shape is passed
  through unchanged, so Silver reports it as an invalid timestamp.
- References ("Patient/<id>") are resolved to the MIMIC identifier of the referenced resource (subject_id, hadm_id).
  A reference that does not resolve leaves the column NULL and adds the reason unresolved_ref:<column>, which sends
  the row to quarantine.
- Numbers are read through Spark's JSON parser, which renders them like Java doubles: 1.10 becomes 1.1, and a value
  below 0.001 or from 1e7 up is written in E-notation. On 2026-12-13 every FHIR number was already plain with no
  trailing zeros (the converter wrote them from MIMIC valuenum), so nothing changed; Silver rule LAB-W3 counts any
  E-notation value. The CSV `value` text keeps trailing zeros ("1.10") in 5,573 rows: FHIR does not.
- Columns FHIR does not carry (seq_num, anchor_age, admission_type, drug_type, ...) are not in these tables; they
  are never invented.

Row accounting: most tables have one row per resource. prescriptions has one row per medication of a pharmacy order
(a MedicationMix is expanded into its ingredients) and leaves out the POE orders, which have no pharmacy id and are
not prescriptions rows. Every adapter reports resources read, rows left out (by reason) and rows produced, counted on
the data, and resources - left out + added by expansion must equal the rows produced.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from omop_lakehouse.common import lake

LINEAGE = ("_source_file", "_source_sha256")
REASONS = "_adapter_reasons"
DATETIME = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}"
DATE = r"^\d{4}-\d{2}-\d{2}"
NS = "http://mimic.mit.edu/fhir/mimic"

# Only the fields the adapter reads are declared; from_json ignores the rest of each resource.
CODING = "array<struct<system:string,code:string>>"
IDENTIFIER = "array<struct<system:string,value:string>>"
REFERENCE = "struct<reference:string>"
QUANTITY = "struct<value:string,unit:string,code:string,comparator:string>"
SCHEMAS = {
    "mimic_patient": (
        f"struct<identifier:{IDENTIFIER},gender:string,birthDate:string,deceasedDateTime:string,"
        f"maritalStatus:struct<coding:{CODING}>,"
        "extension:array<struct<url:string,extension:array<struct<url:string,"
        "valueCoding:struct<code:string>,valueString:string>>>>>"),
    "mimic_encounter": (
        f"struct<identifier:{IDENTIFIER},subject:{REFERENCE},period:struct<start:string,end:string>,"
        f"class:struct<code:string>,priority:struct<coding:{CODING}>,"
        f"hospitalization:struct<admitSource:struct<coding:{CODING}>,dischargeDisposition:struct<coding:{CODING}>>>"),
    "mimic_encounter_ed": f"struct<partOf:{REFERENCE},period:struct<start:string,end:string>>",
    "mimic_condition": f"struct<subject:{REFERENCE},encounter:{REFERENCE},code:struct<coding:{CODING}>>",
    "mimic_procedure": (
        f"struct<subject:{REFERENCE},encounter:{REFERENCE},code:struct<coding:{CODING}>,performedDateTime:string>"),
    "mimic_observation_labevents": (
        f"struct<identifier:{IDENTIFIER},subject:{REFERENCE},encounter:{REFERENCE},code:struct<coding:{CODING}>,"
        f"effectiveDateTime:string,issued:string,status:string,valueQuantity:{QUANTITY},valueString:string,"
        "referenceRange:array<struct<low:struct<value:string>,high:struct<value:string>>>,"
        "extension:array<struct<url:string,valueString:string>>,note:array<struct<text:string>>>"),
    "mimic_medication_request": (
        f"struct<identifier:{IDENTIFIER},subject:{REFERENCE},encounter:{REFERENCE},medicationReference:{REFERENCE},"
        "status:string,authoredOn:string,dispenseRequest:struct<validityPeriod:struct<start:string,end:string>>,"
        f"dosageInstruction:array<struct<route:struct<coding:{CODING}>>>>"),
    "mimic_medication": f"struct<identifier:{IDENTIFIER}>",
    "mimic_medication_mix": "struct<ingredient:array<struct<itemReference:struct<reference:string>>>>",
}


class AdapterError(RuntimeError):
    """The FHIR adapter cannot build a table (missing Bronze input, accounting that does not add up)."""


@dataclass
class Adapted:
    df: DataFrame                                   # contract columns as text + LINEAGE + REASONS
    inputs: list[dict[str, Any]]                    # Bronze batches read
    accounting: dict[str, int] = field(default_factory=dict)


# --------------------------------------------------------------------------------------------------- helpers
def local_datetime(c: Column) -> Column:
    """FHIR dateTime → MIMIC local wall time (offset dropped); any other shape unchanged."""
    return F.when(c.rlike(DATETIME), F.regexp_replace(F.substring(c, 1, 19), "T", " ")).otherwise(c)


def local_date(c: Column) -> Column:
    """FHIR date or dateTime → its date part; any other shape unchanged."""
    return F.when(c.rlike(DATE), F.substring(c, 1, 10)).otherwise(c)


def ref_id(c: Column) -> Column:
    """'Patient/abc' → 'abc' (NULL when there is no reference)."""
    return F.nullif(F.regexp_extract(c, r"^[A-Za-z]+/(.+)$", 1), F.lit(""))


def first(array: Column) -> Column:
    """First element of an array, NULL when the array is NULL or empty (safe under ANSI mode)."""
    return F.get(array, 0)


def where(array: Column, test: Callable[[Column], Column]) -> Column:
    return first(F.filter(array, test))


def identifier(r: str, suffix: str) -> Column:
    """Value of the identifier whose system ends with /identifier/<suffix> (or /CodeSystem/<suffix>)."""
    return where(F.col(f"{r}.identifier"), lambda x: x["system"].endswith(f"/{suffix}"))["value"]


def code(coding: Column) -> Column:
    return first(coding)["code"]


def version_from_system(system: Column, prefix: str) -> Column:
    """.../mimic-diagnosis-icd9 → '9', ...-icd10 → '10'; any other system is passed on and fails as smallint."""
    return (F.when(system == F.lit(f"{NS}/CodeSystem/{prefix}-icd9"), F.lit("9"))
             .when(system == F.lit(f"{NS}/CodeSystem/{prefix}-icd10"), F.lit("10"))
             .otherwise(system))


class Context:
    """Latest Bronze batches of one FHIR source, parsed with the adapter's schemas, and the reference lookups."""

    def __init__(self, spark: SparkSession, ledger: list[dict[str, Any]], latest: Callable[..., dict[str, Any]]):
        self.spark, self.ledger, self.latest = spark, ledger, latest
        self.inputs: list[dict[str, Any]] = []
        self._cache: dict[str, DataFrame] = {}

    def load(self, table: str) -> DataFrame:
        """resource_id, the parsed resource `r`, and lineage, for the latest Bronze batch of `table`."""
        if table not in self._cache:
            batch = self.latest(self.ledger, table)
            df = self.spark.read.parquet(lake.data_location(batch["path"]))
            rows = df.count()
            if rows != batch["rows"]:
                raise AdapterError(f"Bronze batch of {table} has {rows:,} rows, the ledger recorded {batch['rows']:,}")
            self.inputs.append({k: batch[k] for k in ("table", "run_id", "rows", "file", "sha256")})
            self._cache[table] = df.select("resource_id", F.from_json("resource_json", SCHEMAS[table]).alias("r"),
                                           *LINEAGE)
        return self._cache[table]

    def ids(self, table: str, suffix: str) -> DataFrame:
        """Lookup resource id → MIMIC identifier (`ref`, `value`)."""
        return self.load(table).select(F.col("resource_id").alias("ref"), identifier("r", suffix).alias("value"))


def resolve(df: DataFrame, reference: Column, lookup: DataFrame, out: str, reasons: list[Column]) -> DataFrame:
    """Add column `out` = identifier of the referenced resource; an unresolved reference adds a reason."""
    key, flag = f"__ref_{out}", f"__unresolved_{out}"
    df = df.withColumn(key, ref_id(reference))
    df = df.join(lookup.select(F.col("ref").alias(key), F.col("value").alias(out)), on=key, how="left")
    reasons.append(F.when(F.col(flag), F.lit(f"unresolved_ref:{out}")))
    return df.withColumn(flag, F.col(key).isNotNull() & F.col(out).isNull()).drop(key)


def finish(df: DataFrame, columns: dict[str, Column], reasons: list[Column]) -> DataFrame:
    """Contract columns as text, lineage, and the adapter's reasons (array, empty when none)."""
    tagged = F.filter(F.array(F.lit(None).cast("string"), *reasons), lambda x: x.isNotNull())
    return df.select(*[c.cast("string").alias(name) for name, c in columns.items()], *LINEAGE,
                     tagged.alias(REASONS))


# ---------------------------------------------------------------------------------------------- the tables
def patients(ctx: Context) -> tuple[DataFrame, dict[str, int]]:
    p = ctx.load("mimic_patient")
    race = where(F.col("r.extension"), lambda x: x["url"].endswith("/us-core-race"))
    ethnicity = where(F.col("r.extension"), lambda x: x["url"].endswith("/us-core-ethnicity"))
    gender = F.col("r.gender")
    return finish(p, {
        "subject_id": identifier("r", "patient"),
        "gender": F.when(gender == "male", "M").when(gender == "female", "F").otherwise(gender),
        "birth_date": local_date(F.col("r.birthDate")),
        "dod": local_date(F.col("r.deceasedDateTime")),
        "race_code": where(race["extension"], lambda x: x["url"] == "ombCategory")["valueCoding"]["code"],
        "race_text": where(race["extension"], lambda x: x["url"] == "text")["valueString"],
        "ethnicity_code": where(ethnicity["extension"], lambda x: x["url"] == "ombCategory")["valueCoding"]["code"],
        "marital_status": code(F.col("r.maritalStatus.coding")),
        "resource_id": F.col("resource_id"),
    }, []), {}


def admissions(ctx: Context) -> tuple[DataFrame, dict[str, int]]:
    reasons: list[Column] = []
    e = resolve(ctx.load("mimic_encounter"), F.col("r.subject.reference"), ctx.ids("mimic_patient", "patient"),
                "subject_id", reasons)
    # ED stays are separate Encounters whose partOf points to the hospital encounter: earliest start, latest end.
    ed = (ctx.load("mimic_encounter_ed")
          .select(ref_id(F.col("r.partOf.reference")).alias("resource_id"),
                  local_datetime(F.col("r.period.start")).alias("ed_start"),
                  local_datetime(F.col("r.period.end")).alias("ed_end"))
          .where(F.col("resource_id").isNotNull())
          .groupBy("resource_id").agg(F.min("ed_start").alias("edregtime"), F.max("ed_end").alias("edouttime")))
    e = e.join(ed, on="resource_id", how="left")
    hosp = F.col("r.hospitalization")
    return finish(e, {
        "subject_id": F.col("subject_id"),
        "hadm_id": identifier("r", "encounter-hosp"),
        "admittime": local_datetime(F.col("r.period.start")),
        "dischtime": local_datetime(F.col("r.period.end")),
        "encounter_class": F.col("r.class.code"),
        "priority": code(F.col("r.priority.coding")),
        "admission_location": code(hosp["admitSource"]["coding"]),
        "discharge_location": code(hosp["dischargeDisposition"]["coding"]),
        "edregtime": F.col("edregtime"),
        "edouttime": F.col("edouttime"),
        "resource_id": F.col("resource_id"),
    }, reasons), {}


def _coded_event(ctx: Context, table: str, prefix: str, extra: dict[str, Column]) -> DataFrame:
    reasons: list[Column] = []
    df = resolve(ctx.load(table), F.col("r.subject.reference"), ctx.ids("mimic_patient", "patient"), "subject_id",
                 reasons)
    df = resolve(df, F.col("r.encounter.reference"), ctx.ids("mimic_encounter", "encounter-hosp"), "hadm_id", reasons)
    coding = first(F.col("r.code.coding"))
    return finish(df, {"subject_id": F.col("subject_id"), "hadm_id": F.col("hadm_id"), **extra,
                       "icd_code": coding["code"], "icd_version": version_from_system(coding["system"], prefix),
                       "resource_id": F.col("resource_id")}, reasons)


def diagnoses_icd(ctx: Context) -> tuple[DataFrame, dict[str, int]]:
    return _coded_event(ctx, "mimic_condition", "mimic-diagnosis", {}), {}


def procedures_icd(ctx: Context) -> tuple[DataFrame, dict[str, int]]:
    return _coded_event(ctx, "mimic_procedure", "mimic-procedure",
                        {"chartdate": local_date(F.col("r.performedDateTime"))}), {}


def labevents(ctx: Context) -> tuple[DataFrame, dict[str, int]]:
    reasons: list[Column] = []
    df = resolve(ctx.load("mimic_observation_labevents"), F.col("r.subject.reference"),
                 ctx.ids("mimic_patient", "patient"), "subject_id", reasons)
    df = resolve(df, F.col("r.encounter.reference"), ctx.ids("mimic_encounter", "encounter-hosp"), "hadm_id", reasons)
    q = F.col("r.valueQuantity")
    rng = first(F.col("r.referenceRange"))
    # MIMIC keeps a censored result such as ">100" as text with valuenum NULL; FHIR splits it into comparator and
    # value. Silver follows MIMIC (valuenum only for an uncensored number) and keeps the comparator.
    # When MIMIC has no value, the converter copies the lab comment into valueString as well as into note: a
    # valueString equal to a note text is that copy, not a result, so value is NULL and value_from_note = 1
    # (2026-12-13: 9,586 such rows, all with an empty CSV value; 10 rows whose CSV value equals its comment lose the
    # value text; counted by Silver rule LAB-W4).
    from_note = F.coalesce(F.exists(F.col("r.note"), lambda n: n["text"] == F.col("r.valueString")), F.lit(False))
    value = F.when(from_note, F.lit(None)).otherwise(
        F.coalesce(F.col("r.valueString"), F.concat(F.coalesce(q["comparator"], F.lit("")), q["value"])))
    return finish(df, {
        "labevent_id": identifier("r", "observation-labevents"),
        "subject_id": F.col("subject_id"),
        "hadm_id": F.col("hadm_id"),
        "itemid": code(F.col("r.code.coding")),
        "charttime": local_datetime(F.col("r.effectiveDateTime")),
        "storetime": local_datetime(F.col("r.issued")),
        "value": value,
        "value_from_note": F.when(from_note, F.lit(1)).otherwise(F.lit(0)),
        "valuenum": F.when(q["comparator"].isNull(), q["value"]),
        "comparator": q["comparator"],
        "valueuom": q["unit"],
        "ref_range_lower": rng["low"]["value"],
        "ref_range_upper": rng["high"]["value"],
        "priority": where(F.col("r.extension"), lambda x: x["url"].endswith("/lab-priority"))["valueString"],
        "status": F.col("r.status"),
        "resource_id": F.col("resource_id"),
    }, reasons), {}


def prescriptions(ctx: Context) -> tuple[DataFrame, dict[str, int]]:
    requests = ctx.load("mimic_medication_request")
    pharmacy_id = identifier("r", "medication-request-phid")
    resources = requests.count()
    orders = requests.where(pharmacy_id.isNotNull())
    poe = resources - orders.count()
    reasons: list[Column] = []
    df = resolve(orders, F.col("r.subject.reference"), ctx.ids("mimic_patient", "patient"), "subject_id", reasons)
    df = resolve(df, F.col("r.encounter.reference"), ctx.ids("mimic_encounter", "encounter-hosp"), "hadm_id", reasons)
    # A pharmacy order names one Medication, or a MedicationMix whose ingredients are Medications (the BASE, MAIN
    # and ADDITIVE rows of prescriptions). One row per medication, numbered within the order.
    mixes = ctx.load("mimic_medication_mix").select(
        F.col("resource_id").alias("__target"),
        F.posexplode("r.ingredient").alias("__pos", "__item"))
    df = df.withColumn("__target", ref_id(F.col("r.medicationReference.reference")))
    df = df.join(mixes, on="__target", how="left")
    df = (df.withColumn("ingredient_seq", F.coalesce(F.col("__pos") + 1, F.lit(1)))
            .withColumn("__medication", F.coalesce(ref_id(F.col("__item.itemReference.reference")),
                                                   F.col("__target"))))
    medication = ctx.load("mimic_medication").select(
        F.col("resource_id").alias("__medication"),
        identifier("r", "mimic-medication-name").alias("drug"),
        identifier("r", "mimic-medication-ndc").alias("ndc"),
        identifier("r", "mimic-medication-formulary-drug-cd").alias("formulary_drug_cd"),
        F.lit(True).alias("__found"))
    df = df.join(medication, on="__medication", how="left")
    reasons.append(F.when(F.col("__medication").isNotNull() & F.col("__found").isNull(),
                          F.lit("unresolved_ref:medication")))
    out = finish(df, {
        "subject_id": F.col("subject_id"),
        "hadm_id": F.col("hadm_id"),
        "pharmacy_id": pharmacy_id,
        "ingredient_seq": F.col("ingredient_seq"),
        "starttime": local_datetime(F.col("r.dispenseRequest.validityPeriod.start")),
        "stoptime": local_datetime(F.col("r.dispenseRequest.validityPeriod.end")),
        "authored_on": local_datetime(F.col("r.authoredOn")),
        "drug": F.col("drug"),
        "ndc": F.col("ndc"),
        "formulary_drug_cd": F.col("formulary_drug_cd"),
        "route": code(first(F.col("r.dosageInstruction"))["route"]["coding"]),
        "status": F.col("r.status"),
        "medication_resource_id": F.col("__medication"),
        "resource_id": F.col("resource_id"),
    }, reasons)
    return out, {"left_out:poe_order_without_pharmacy_id": poe}


ADAPTERS: dict[str, tuple[tuple[str, ...], Callable[[Context], tuple[DataFrame, dict[str, int]]]]] = {
    "patients": (("mimic_patient",), patients),
    "admissions": (("mimic_encounter", "mimic_encounter_ed", "mimic_patient"), admissions),
    "diagnoses_icd": (("mimic_condition", "mimic_patient", "mimic_encounter"), diagnoses_icd),
    "procedures_icd": (("mimic_procedure", "mimic_patient", "mimic_encounter"), procedures_icd),
    "labevents": (("mimic_observation_labevents", "mimic_patient", "mimic_encounter"), labevents),
    "prescriptions": (("mimic_medication_request", "mimic_patient", "mimic_encounter", "mimic_medication_mix",
                       "mimic_medication"), prescriptions),
}


def adapt(spark: SparkSession, table: str, ledger: list[dict[str, Any]], latest: Callable[..., dict[str, Any]]
          ) -> Adapted:
    """Build the text columns of one Silver table from Bronze FHIR, with row accounting checked on the data."""
    if table not in ADAPTERS:
        raise AdapterError(f"no FHIR adapter for table {table!r}")
    inputs, build = ADAPTERS[table]
    ctx = Context(spark, ledger, latest)
    df, left_out = build(ctx)
    df = df.persist()
    main = inputs[0]
    resources = ctx.load(main).count()
    rows = df.count()
    accounting = {"resources": resources, **left_out, "rows": rows}
    accounting["added_by_expansion"] = rows - (resources - sum(left_out.values()))
    if accounting["added_by_expansion"] < 0 or (accounting["added_by_expansion"] and table != "prescriptions"):
        df.unpersist()
        raise AdapterError(f"{table}: {resources:,} resources - {sum(left_out.values()):,} left out "
                           f"does not account for {rows:,} rows")
    return Adapted(df, ctx.inputs, accounting)


def required_inputs(table: str) -> tuple[str, ...]:
    return ADAPTERS[table][0] if table in ADAPTERS else ()
