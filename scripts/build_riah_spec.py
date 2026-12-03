"""Write the YAML mapping specs into a Rabbit-in-a-Hat ETL file, so the diagram is generated from the specs.

Usage (repository root, Windows host .venv):
    .\\.venv\\Scripts\\python.exe scripts\\build_riah_spec.py --source mimic_iv_demo ^
        --input mappings\\rabbit_in_a_hat\\mimic_iv_demo_etl.json.gz ^
        --output mappings\\rabbit_in_a_hat\\mimic_iv_demo_etl_from_specs.json.gz

Input: a Rabbit-in-a-Hat file saved from the GUI after File > Open Scan Report and Edit > Set Target Database >
CDM v5.4 (it holds the scanned source model and the CDM model). Output: the same file with
  - one table arrow per (source table, target table) pair used by the specs (added if missing),
  - table-arrow Logic: spec file, version, status and grain,
  - one field arrow per lineage link (`fields.<column>.from`) with the spec's `rule` as Logic and `note` as
    Comment,
  - every field arrow drawn earlier in the GUI replaced: the YAML specs are the source of truth.
The input file is never modified. Both files embed the scan report (data values) and stay local
(git-ignored). Rabbit-in-a-Hat files use the json-io format (objects with @id, references with @ref).
"""

from __future__ import annotations

import argparse
import gzip
import json
import sys
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
MAPPINGS = REPO_ROOT / "config" / "mappings"
ITEM_MAP = "org.ohdsi.rabbitInAHat.dataModel.ItemToItemMap"


class Ids:
    """json-io object ids: reuse an object's @id or give it a new one."""

    def __init__(self, document: dict):
        self.next = max(self._collect(document)) + 1

    def _collect(self, node, found=None):
        found = [0] if found is None else found
        if isinstance(node, dict):
            if "@id" in node:
                found.append(node["@id"])
            for value in node.values():
                self._collect(value, found)
        elif isinstance(node, list):
            for value in node:
                self._collect(value, found)
        return found

    def ref(self, obj: dict) -> dict:
        if "@id" not in obj:
            obj["@id"] = self.next
            self.next += 1
        return {"@ref": obj["@id"]}


def item_map(source_ref: dict, cdm_ref: dict, logic: str = "", comment: str = "") -> dict:
    return {"@type": ITEM_MAP, "sourceItem": source_ref, "cdmItem": cdm_ref,
            "extraFieldToValue": {"@type": "java.util.HashMap"}, "comment": comment, "logic": logic,
            "isCompleted": False}


def tables_by_name(db: dict) -> dict[str, dict]:
    return {t["name"]: t for t in db["tables"]["@items"]}


def fields_by_name(table: dict) -> dict[str, dict]:
    return {f["name"]: f for f in table["fields"].get("@items", [])}


def resolve(document: dict) -> dict[int, dict]:
    found: dict[int, dict] = {}

    def walk(node):
        if isinstance(node, dict):
            if "@id" in node:
                found[node["@id"]] = node
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)
    walk(document)
    return found


def check_refs(document: dict) -> list[int]:
    ids = resolve(document)
    missing = []

    def walk(node):
        if isinstance(node, dict):
            if "@ref" in node and node["@ref"] not in ids:
                missing.append(node["@ref"])
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)
    walk(document)
    return missing


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate Rabbit-in-a-Hat arrows from the YAML mapping specs.")
    parser.add_argument("--source", required=True)
    parser.add_argument("--input", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    if args.input.resolve() == args.output.resolve():
        print("--output must differ from --input (the input file is kept unchanged)", file=sys.stderr)
        return 2

    with gzip.open(args.input, "rt", encoding="utf-8") as handle:
        etl = json.load(handle)
    if etl.get("@type") != "org.ohdsi.rabbitInAHat.dataModel.ETL":
        print("Input is not a Rabbit-in-a-Hat ETL file", file=sys.stderr)
        return 2
    ids = Ids(etl)
    by_id = resolve(etl)
    source_tables = tables_by_name(etl["sourceDb"])
    cdm_tables = tables_by_name(etl["cdmDb"])
    print(f"Input: {len(source_tables)} source tables, target {etl['cdmDb'].get('dbName')} "
          f"({len(cdm_tables)} tables)")

    table_maps = etl["tableToTableMaps"].setdefault("@items", [])
    existing_pairs = {(by_id[m["sourceItem"]["@ref"]]["name"], by_id[m["cdmItem"]["@ref"]]["name"]): m
                      for m in table_maps}
    field_maps: dict[tuple[str, str], list[dict]] = {}
    problems, added_tables = [], 0

    for spec_file in sorted((MAPPINGS / args.source).glob("*.yaml")):
        spec = yaml.safe_load(spec_file.read_text(encoding="utf-8"))
        target_name = spec["target"]["table"]
        target = cdm_tables.get(target_name)
        if target is None:
            problems.append(f"{spec_file.name}: target table {target_name} not in the Rabbit-in-a-Hat CDM model")
            continue
        target_fields = fields_by_name(target)
        rel = spec_file.relative_to(REPO_ROOT).as_posix()
        for column, field in spec["fields"].items():
            for link in field.get("from", []):
                src_table_name, src_field_name = link.split(".")
                src_table = source_tables.get(src_table_name)
                src_field = fields_by_name(src_table).get(src_field_name) if src_table else None
                tgt_field = target_fields.get(column)
                if src_field is None or tgt_field is None:
                    problems.append(f"{spec_file.name}: {link} -> {target_name}.{column} not in the scan/CDM model")
                    continue
                pair = (src_table_name, target_name)
                if pair not in existing_pairs:
                    existing_pairs[pair] = item_map(ids.ref(src_table), ids.ref(target))
                    table_maps.append(existing_pairs[pair])
                    added_tables += 1
                existing_pairs[pair]["logic"] = (f"Spec {rel} v{spec['version']} ({spec['status']}). "
                                                 f"Grain: {spec['grain']}")
                comment = str(field.get("note", "")).strip()
                field_maps.setdefault(pair, []).append(
                    item_map(ids.ref(src_field), ids.ref(tgt_field), str(field["rule"]).strip(), comment))

    if problems:
        for p in problems:
            print(f"FAIL  {p}")
        return 1

    keys, items = [], []
    for (src_name, tgt_name), arrows in sorted(field_maps.items()):
        keys.append(item_map(ids.ref(source_tables[src_name]), ids.ref(cdm_tables[tgt_name])))
        items.append({"@type": "java.util.ArrayList", "@items": arrows})
        print(f"  {src_name:<14} -> {tgt_name:<22} {len(arrows):>2} field arrows")
    etl["tableMapToFieldToFieldMaps"] = {"@type": "java.util.HashMap", "@keys": keys, "@items": items}

    missing = check_refs(etl)
    if missing:
        print(f"FAIL: unresolved json-io references {missing[:10]}", file=sys.stderr)
        return 1
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(args.output, "wt", encoding="utf-8") as handle:
        json.dump(etl, handle)
    total = sum(len(v) for v in field_maps.values())
    print(f"PASS: {len(field_maps)} table arrows used ({added_tables} added), {total} field arrows written to "
          f"{args.output}")
    print("Open it in Rabbit-in-a-Hat with File > Open ETL Specs.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
