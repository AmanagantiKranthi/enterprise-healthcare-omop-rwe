"""Spec lookups as Spark expressions: behaviour of each lookup key, and every lookup of the reviewed MIMIC specs."""

from __future__ import annotations

import pytest
from pyspark.sql import functions as F

from omop_lakehouse.common.specs import load_spec
from omop_lakehouse.omop.lookups import lookup_concept, uncovered

MIMIC_SPECS = ("person", "visit_occurrence", "condition_occurrence")


def apply(spark, lookup, values, **kwargs):
    df = spark.createDataFrame([(v,) for v in values], "v string")
    rows = df.select(lookup_concept(lookup, "v", **kwargs).alias("c"), uncovered(lookup, "v").alias("u")).collect()
    return [r["c"] for r in rows], [r["u"] for r in rows]


def test_equals_is_trimmed_and_case_insensitive(spark):
    lookup = {"match": "equals", "values": [{"source_value": "Home", "concept_id": 1}],
              "unmapped_to_zero": ["DIED"]}
    concepts, flags = apply(spark, lookup, ["home", " HOME ", "DIED", "MARS", None])
    assert concepts == [1, 1, 0, 0, None]
    assert flags == [False, False, False, True, False]


def test_prefix_first_match_wins(spark):
    lookup = {"match": "prefix", "values": [{"source_value": "ASIAN - CHINESE", "concept_id": 10},
                                            {"source_value": "ASIAN", "concept_id": 11}]}
    concepts, _ = apply(spark, lookup, ["ASIAN - CHINESE", "ASIAN - KOREAN", "ASIAN"])
    assert concepts == [10, 11, 11]


def test_default_covers_every_value(spark):
    lookup = {"match": "equals", "values": [{"source_value": "1", "concept_id": 32902}],
              "default": {"concept_id": 32908}}
    concepts, flags = apply(spark, lookup, ["1", "2", "39", None])
    assert concepts == [32902, 32908, 32908, None]
    assert flags == [False, False, False, False]


def test_otherwise_zero_is_covered(spark):
    lookup = {"match": "prefix", "values": [{"source_value": "HISPANIC", "concept_id": 38003563}], "otherwise": 0}
    concepts, flags = apply(spark, lookup, ["HISPANIC/LATINO - CUBAN", "WHITE"])
    assert concepts == [38003563, 0]
    assert flags == [False, False]


def test_if_null(spark):
    lookup = {"match": "equals", "values": [{"source_value": "F", "concept_id": 8532}]}
    concepts, _ = apply(spark, lookup, [None], if_null=0)
    assert concepts == [0]


def test_result_type_is_integer(spark):
    lookup = {"match": "equals", "values": [{"source_value": "F", "concept_id": 8532}]}
    df = spark.createDataFrame([("F",)], "v string").select(lookup_concept(lookup, "v").alias("c"))
    assert dict(df.dtypes)["c"] == "int"


@pytest.mark.parametrize("table", MIMIC_SPECS)
def test_every_spec_value_maps_to_its_concept(spark, table):
    """Each listed source value must reach its own concept_id: catches a value shadowed by an earlier prefix."""
    spec = load_spec("mimic_iv_demo", table)
    for name, lookup in spec.get("lookups", {}).items():
        values = [item["source_value"] for item in lookup.get("values", [])]
        expected = [int(item["concept_id"]) for item in lookup.get("values", [])]
        concepts, flags = apply(spark, lookup, [str(v) for v in values])
        assert concepts == expected, f"{table}.{name}"
        assert not any(flags), f"{table}.{name}"
        zeros = [str(v) for v in lookup.get("unmapped_to_zero", [])]
        if zeros:
            concepts, flags = apply(spark, lookup, zeros)
            assert set(concepts) == {0} and not any(flags), f"{table}.{name} unmapped_to_zero"


def test_uncovered_count_on_a_column(spark):
    spec = load_spec("mimic_iv_demo", "visit_occurrence")
    lookup = spec["lookups"]["admitted_from"]
    df = spark.createDataFrame([("EMERGENCY ROOM",), ("PACU",), ("TELEPORT",), (None,)], "loc string")
    assert df.filter(uncovered(lookup, F.col("loc"))).count() == 1
