"""Golden test of the claims ETL (ADR-007 decision CT-1): our CDM built from the ETL-CMS DE_0 fixture against the
OMOP output ETL-CMS hand-coded for it (data/landing/etl_cms_de0/expected_output/, ETL-CMS @ 30dc509).

The expected output was made with a 2015 vocabulary and CDM 5.0, so target concepts, type concepts and IDs are not
compared as equal. What must agree are the source-level facts: persons and their attributes, observation periods,
visit dates, and the set of (person, date, source code) facts over all event tables (independent of the domain a
vocabulary routes a code to). Domain and concept agreement are reported. Differences are listed in full (the
fixture is two synthetic beneficiaries in a public repository) and must be explained in
config/quality/golden_etl_cms_de0.yaml; an unexplained difference fails the test.

Usage (Spark container): python3.11 -m omop_lakehouse.quality.golden_cms --schema cdm_synpuf_de0
Evidence: docs/evidence/golden_etl_cms_de0.md
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from omop_lakehouse.common.paths import layer_path, repo_root
from omop_lakehouse.common.runlog import utc_now
from omop_lakehouse.common.spark import get_spark

EXPECTED = Path("data") / "landing" / "etl_cms_de0" / "expected_output"
EXPLAINED = Path("config") / "quality" / "golden_etl_cms_de0.yaml"
CPT_PATTERN = re.compile(r"\d{4}[0-9A-Z]")  # CPT-4 code shape (5 digits, or 4 digits and a letter)
# (table, date column, source value column, concept column) of the event tables in both outputs
EVENTS = [("condition_occurrence", "condition_start_date", "condition_source_value", "condition_concept_id"),
          ("procedure_occurrence", "procedure_date", "procedure_source_value", "procedure_concept_id"),
          ("drug_exposure", "drug_exposure_start_date", "drug_source_value", "drug_concept_id"),
          ("device_exposure", "device_exposure_start_date", "device_source_value", "device_concept_id"),
          ("measurement", "measurement_date", "measurement_source_value", "measurement_concept_id"),
          ("observation", "observation_date", "observation_source_value", "observation_concept_id")]


def expected(spark: SparkSession, table: str) -> DataFrame:
    """An expected-output CSV as text, header names stripped of spaces (two headers have a stray space)."""
    df = spark.read.option("header", True).csv(str(repo_root() / EXPECTED / f"{table}.csv"))
    return df.toDF(*[c.replace(" ", "") for c in df.columns])


def ours(spark: SparkSession, schema: str, table: str) -> DataFrame:
    return spark.read.parquet(str(layer_path("omop", schema, table)))


def facts_expected(spark: SparkSession) -> DataFrame:
    parts = [expected(spark, t).select(F.col("person_id").alias("person"), F.col(d).alias("date"),
                                       F.col(s).alias("code"), F.lit(t).alias("table"),
                                       F.col(c).alias("concept"))
             for t, d, s, c in EVENTS]
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


def facts_ours(spark: SparkSession, schema: str, persons: DataFrame) -> DataFrame:
    parts = [ours(spark, schema, t).join(persons, "person_id").select(
        F.col("person_source_value").alias("person"), F.col(d).cast("string").alias("date"),
        F.col(s).alias("code"), F.lit(t).alias("table"), F.col(c).cast("string").alias("concept"))
        for t, d, s, c in EVENTS]
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


def rows(df: DataFrame, columns: list[str]) -> set[tuple]:
    return {tuple(r[c] for c in columns) for r in df.select(*columns).distinct().collect()}


def compare(spark: SparkSession, schema: str) -> dict[str, Any]:
    persons = ours(spark, schema, "person")
    pid = persons.select("person_id", "person_source_value")
    out: dict[str, Any] = {}
    cols = ["person", "year_of_birth", "month_of_birth", "day_of_birth", "gender_concept_id", "race_concept_id",
            "ethnicity_concept_id"]
    e = rows(expected(spark, "person").withColumnRenamed("person_source_value", "person"), cols)
    o = rows(persons.withColumnRenamed("person_source_value", "person").select(
        "person", *[F.col(c).cast("string").alias(c) for c in cols[1:]]), cols)
    out["person"] = (e, o)
    pcols = ["person", "start", "end"]
    e = rows(expected(spark, "observation_period").select(F.col("person_id").alias("person"), F.col(
        "observation_period_start_date").alias("start"), F.col("observation_period_end_date").alias("end")), pcols)
    o = rows(ours(spark, schema, "observation_period").join(pid, "person_id").select(
        F.col("person_source_value").alias("person"), F.col("observation_period_start_date").cast("string").alias(
            "start"), F.col("observation_period_end_date").cast("string").alias("end")), pcols)
    out["observation_period"] = (e, o)
    e = rows(expected(spark, "visit_occurrence").select(F.col("person_id").alias("person"), F.col(
        "visit_start_date").alias("start"), F.col("visit_end_date").alias("end")), pcols)
    o = rows(ours(spark, schema, "visit_occurrence").join(pid, "person_id").select(
        F.col("person_source_value").alias("person"), F.col("visit_start_date").cast("string").alias("start"),
        F.col("visit_end_date").cast("string").alias("end")), pcols)
    out["visit dates"] = (e, o)
    fe, fo = facts_expected(spark), facts_ours(spark, schema, pid)
    out["event facts (person, date, code)"] = (rows(fe, ["person", "date", "code"]),
                                               rows(fo, ["person", "date", "code"]))
    both = fe.alias("e").join(fo.alias("o"), ["person", "date", "code"])
    out["same table"] = both.where(F.col("e.table") == F.col("o.table")).select("person", "date", "code").distinct(
        ).count()
    out["same concept"] = both.where(F.col("e.concept") == F.col("o.concept")).select(
        "person", "date", "code").distinct().count()
    out["common facts"] = both.select("person", "date", "code").distinct().count()
    out["changed facts"] = sorted(tuple(r) for r in both.where(
        (F.col("e.table") != F.col("o.table")) | (F.col("e.concept") != F.col("o.concept"))).select(
        "person", "date", "code", F.col("e.table"), F.col("o.table"), F.col("e.concept"), F.col("o.concept"))
        .distinct().collect())
    e = rows(expected(spark, "death").select(F.col("person_id").alias("person"), "death_date"), ["person",
                                                                                                "death_date"])
    o = rows(ours(spark, schema, "death").join(pid, "person_id").select(
        F.col("person_source_value").alias("person"), F.col("death_date").cast("string")), ["person", "death_date"])
    out["death"] = (e, o)
    return out


def explained() -> dict[str, list[dict[str, Any]]]:
    path = repo_root() / EXPLAINED
    if not path.exists():
        return {}
    return yaml.safe_load(path.read_text(encoding="utf-8")).get("differences", {})


def evaluate(result: dict[str, Any]) -> tuple[bool, list[str]]:
    notes = explained()
    lines: list[str] = []
    ok = True
    for name, value in result.items():
        if not isinstance(value, tuple):
            continue
        e, o = value
        only_e, only_o = sorted(e - o, key=str), sorted(o - e, key=str)
        known = {(d["side"], tuple(d["row"])): d["why"] for d in notes.get(name, [])}
        unexplained = [("expected", r) for r in only_e if ("expected", tuple(map(str, r))) not in known] + \
                      [("ours", r) for r in only_o if ("ours", tuple(map(str, r))) not in known]
        ok &= not unexplained
        status = "PASS" if not unexplained else "**FAIL**"
        lines += [f"### {name}: {status}", "",
                  f"Expected {len(e)}, ours {len(o)}, equal {len(e & o)}, only expected {len(only_e)}, "
                  f"only ours {len(only_o)}, unexplained {len(unexplained)}.", ""]
        if only_e or only_o:
            lines += ["| Side | Row | Explanation |", "| --- | --- | --- |"]
            for side, rows_ in (("expected", only_e), ("ours", only_o)):
                for r in rows_:
                    why = known.get((side, tuple(map(str, r))), "**not explained**")
                    lines.append(f"| {side} | {', '.join(map(str, r))} | {why} |")
            lines.append("")
    return ok, lines


def changed_lines(changed: list[tuple]) -> list[str]:
    """Facts both outputs have, in another table or with another concept_id (reported only, not a failure)."""
    if not changed:
        return []
    lines = ["### Common facts with another table or concept_id (reported only)", "",
             "| Person | Date | Code | Table (expected / ours) | concept_id (expected / ours) | Likely reason |",
             "| --- | --- | --- | --- | --- | --- |"]
    for person, date, code, e_table, o_table, e_concept, o_concept in changed:
        if str(o_concept) == "0" and CPT_PATTERN.fullmatch(str(code)):
            reason = "CPT-4 code shape; CPT-4 is not loaded (licensed), so ours is 0"
        elif e_table != o_table:
            reason = "target domain differs in the newer vocabulary"
        else:
            reason = "newer vocabulary maps to another standard concept"
        tables = e_table if e_table == o_table else f"{e_table} / {o_table}"
        lines.append(f"| {person} | {date} | {code} | {tables} | {e_concept} / {o_concept} | {reason} |")
    return [*lines, ""]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Golden test of the claims ETL against ETL-CMS DE_0.")
    parser.add_argument("--schema", default="cdm_synpuf_de0")
    args = parser.parse_args(argv)
    spark = get_spark("golden_cms")
    result = compare(spark, args.schema)
    ok, body = evaluate(result)
    common = result["common facts"]
    lines = [
        "# Golden test: claims ETL vs ETL-CMS DE_0 expected output", "",
        f"Generated by `omop_lakehouse.quality.golden_cms` at {utc_now()} (UTC), overwritten on every run. Input: "
        f"`data/omop/{args.schema}/` (our build of `etl_cms_de0`) and `{EXPECTED.as_posix()}/` (ETL-CMS @ 30dc509, "
        "hand-coded, CDM 5.0 with a 2015 vocabulary). Synthetic data (2 DE-SynPUF beneficiaries, public repository).",
        "", f"Status: **{'PASS' if ok else 'FAIL'}** (every difference must be explained in `{EXPLAINED.as_posix()}`)",
        "", "Of the event facts both outputs have, the same CDM table: "
        f"{result['same table']} of {common}; the same concept_id: {result['same concept']} of {common} "
        "(reported only: the vocabulary is 11 years newer, and CPT-4 is not loaded here).", "", *body,
        *changed_lines(result["changed facts"])]
    path = repo_root() / "docs" / "evidence" / "golden_etl_cms_de0.md"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print(f"{'PASS' if ok else 'FAIL'}: golden test -> {path.relative_to(repo_root()).as_posix()}")
    spark.stop()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
