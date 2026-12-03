"""Load the YAML source-to-target mapping specs (config/mappings/<source>/<table>.yaml), the single source of truth
for the transformations. The ETL reads lookups and constants from the specs instead of copying them into code."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from omop_lakehouse.common.paths import repo_root

MATCH_MODES = {"equals", "prefix"}


class SpecError(ValueError):
    """A spec is missing something the ETL needs."""


def spec_path(source: str, table: str) -> Path:
    return repo_root() / "config" / "mappings" / source / f"{table}.yaml"


def load_spec(source: str, table: str, *, require_status: tuple[str, ...] = ("reviewed", "implemented", "tested")
              ) -> dict[str, Any]:
    """The spec for one target table. Only reviewed (or later) specs run in the pipeline by default."""
    path = spec_path(source, table)
    spec = yaml.safe_load(path.read_text(encoding="utf-8"))
    if spec.get("status") not in require_status:
        raise SpecError(f"{path.name}: status {spec.get('status')!r} is not one of {require_status}")
    for lookup_name, lookup in spec.get("lookups", {}).items():
        check_lookup(lookup_name, lookup)
    return spec


def check_lookup(name: str, lookup: dict[str, Any]) -> None:
    if lookup.get("match", "equals") not in MATCH_MODES:
        raise SpecError(f"lookup {name}: match must be one of {sorted(MATCH_MODES)}")
    for item in lookup.get("values", []):
        if "source_value" not in item or not isinstance(item.get("concept_id"), int):
            raise SpecError(f"lookup {name}: every value needs source_value and an integer concept_id")
    default = lookup.get("default")
    if default is not None and not isinstance(default.get("concept_id"), int):
        raise SpecError(f"lookup {name}: default needs an integer concept_id")
    if "otherwise" in lookup and lookup["otherwise"] != 0:
        raise SpecError(f"lookup {name}: otherwise may only be 0")


def constant_concept(spec: dict[str, Any], column: str) -> int:
    """concept_id of a field whose rule is `constant`, optionally followed by a note such as "(decision O-3)"."""
    field = spec["fields"][column]
    words = str(field.get("rule", "")).split()
    if not words or words[0] != "constant" or "concept" not in field:
        raise SpecError(f"{spec['spec']}.{column} is not a constant concept field")
    return int(field["concept"]["concept_id"])
