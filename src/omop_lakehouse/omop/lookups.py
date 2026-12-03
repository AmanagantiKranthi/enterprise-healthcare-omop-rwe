"""Spec lookups as Spark column expressions.

A lookup in a spec (key `lookups`) maps a source value to a concept_id:

    match: equals | prefix        comparison on the trimmed, upper-cased source value
    values: [{source_value, concept_id}, ...]   first match wins (order matters for prefixes)
    default: {concept_id}         every non-NULL value that matched nothing above
    unmapped_to_zero: [...]       values deliberately mapped to 0 (a reviewed decision)
    otherwise: 0                  every other value deliberately 0

Anything else (a value the spec never saw) also becomes 0, and `uncovered()` flags it so the job can report new
source values instead of hiding them. NULL in the source gives `if_null` (NULL unless the caller says otherwise).
"""

from __future__ import annotations

from typing import Any

from pyspark.sql import Column
from pyspark.sql import functions as F


def _normalized(col: Column | str) -> Column:
    column = F.col(col) if isinstance(col, str) else col
    return F.upper(F.trim(column))


def _hit(normalized: Column, candidate: str, mode: str) -> Column:
    value = str(candidate).strip().upper()
    return normalized.startswith(value) if mode == "prefix" else normalized == F.lit(value)


def lookup_concept(lookup: dict[str, Any], col: Column | str, *, if_null: int | None = None) -> Column:
    mode = lookup.get("match", "equals")
    norm = _normalized(col)
    expr = F.when(norm.isNull(), F.lit(if_null).cast("int"))
    for item in lookup.get("values", []):
        expr = expr.when(_hit(norm, item["source_value"], mode), F.lit(int(item["concept_id"])))
    default = lookup.get("default")
    return expr.otherwise(F.lit(int(default["concept_id"]) if default else 0)).cast("int")


def uncovered(lookup: dict[str, Any], col: Column | str) -> Column:
    """True for a non-NULL source value that the spec does not cover (values, default, unmapped_to_zero, otherwise)."""
    if "default" in lookup or lookup.get("otherwise") == 0:
        return F.lit(False)
    mode = lookup.get("match", "equals")
    norm = _normalized(col)
    known = [*(item["source_value"] for item in lookup.get("values", [])), *lookup.get("unmapped_to_zero", [])]
    covered = F.lit(False)
    for value in known:
        covered = covered | _hit(norm, value, mode)
    return norm.isNotNull() & ~covered
