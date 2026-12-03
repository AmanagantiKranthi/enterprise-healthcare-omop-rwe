"""Validate source-to-target mapping specs (YAML) before any ETL code is written.

Usage (repository root, Windows host .venv):
    .\\.venv\\Scripts\\python.exe scripts\\validate_mapping_specs.py --source mimic_iv_demo

Specs: config/mappings/<source>/*.yaml. For each spec:
  1. Structure     required keys are present
  2. Target        every column of the target table (official OMOP CDM DDL, rendered) has exactly one rule,
                   no unknown columns, and NOT NULL columns do not have a NULL rule
  3. Source        every table and field in `source_tables` exists in the staging schema, and every lookup
                   and every column-level lineage link (`from`) reads a declared source field
  4. Concepts      every {concept_id, domain} in the spec exists in vocab.concept, is standard ('S'), valid,
                   and has the expected domain
  5. Candidates    `reference_candidates` are looked up and reported (not gating): used to decide them
  6. Coverage      every lookup is applied to the real staging data: rows mapped to a concept, rows that are 0
                   by decision, rows whose value the spec does not cover (WARN)
Gate: checks 1-4. Report: docs/evidence/mapping_specs_<source>.md (counts, IDs and vocabulary metadata only;
source category values the spec does not cover are printed on the console, not written to Git).
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _pg  # noqa: E402
from validate_reference_cdm import COLUMN_DEF, TABLE_BLOCK  # noqa: E402

REPO_ROOT = _pg.REPO_ROOT
MAPPINGS = REPO_ROOT / "config" / "mappings"
STAGING = REPO_ROOT / "config" / "staging" / "sources.yaml"
RENDERED = REPO_ROOT / "sql" / "ddl" / "postgresql" / "rendered"
REQUIRED = ["spec", "source", "status", "version", "target", "grain", "source_tables", "fields"]


def walk_concepts(node, path="", skip_candidates=True):
    """Yield (path, dict) for every mapping that has concept_id and domain."""
    if isinstance(node, dict):
        if "concept_id" in node and "domain" in node:
            yield path, node
        for key, value in node.items():
            if skip_candidates and key == "reference_candidates":
                continue
            yield from walk_concepts(value, f"{path}.{key}" if path else str(key), skip_candidates)
    elif isinstance(node, list):
        for i, value in enumerate(node):
            yield from walk_concepts(value, f"{path}[{i}]", skip_candidates)


def covers(lookup: dict, value: str) -> str:
    """'mapped', 'zero' (deliberately 0) or 'unknown' for one source value."""
    if value is None:
        return "null"
    v = value.strip().upper()
    prefix = lookup.get("match") == "prefix"

    def hit(candidate: str) -> bool:
        c = str(candidate).strip().upper()
        return v.startswith(c) if prefix else v == c

    if any(hit(item["source_value"]) for item in lookup.get("values", [])):
        return "mapped"
    if "default" in lookup:
        return "mapped"
    if any(hit(item) for item in lookup.get("unmapped_to_zero", [])) or lookup.get("otherwise") == 0:
        return "zero"
    return "unknown"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate mapping specs against DDL, staging data and vocabulary.")
    parser.add_argument("--source", required=True)
    parser.add_argument("--vocab-schema", default="vocab")
    args = parser.parse_args(argv)
    vocab = _pg.check_identifier(args.vocab_schema)
    staging = yaml.safe_load(STAGING.read_text(encoding="utf-8"))["sources"][args.source]
    src_schema = _pg.check_identifier(staging["schema"])
    spec_files = sorted((MAPPINGS / args.source).glob("*.yaml"))
    if not spec_files:
        print(f"No specs in {MAPPINGS / args.source}", file=sys.stderr)
        return 2

    src_cols: dict[str, set[str]] = {}
    for table, column in _pg.query_script(
            "SELECT table_name, column_name FROM information_schema.columns "
            f"WHERE table_schema = '{src_schema}';"):
        src_cols.setdefault(table, set()).add(column)

    out, summary, gate = [], [], True
    for path in spec_files:
        spec = yaml.safe_load(path.read_text(encoding="utf-8"))
        name = spec.get("spec", path.stem)
        checks: list[tuple[str, bool, str]] = []

        missing_keys = [k for k in REQUIRED if k not in spec]
        checks.append(("1. Structure", not missing_keys, f"missing keys: {missing_keys}" if missing_keys else "ok"))

        target = spec.get("target", {})
        ddl_file = RENDERED / target.get("schema", "") / "01_tables.sql"
        ddl = {t.lower(): [(c.lower(), nn == "NOT NULL") for c, _, nn in COLUMN_DEF.findall(body)]
               for t, body in TABLE_BLOCK.findall(ddl_file.read_text(encoding="utf-8"))} if ddl_file.exists() else {}
        columns = ddl.get(target.get("table", ""), [])
        fields = spec.get("fields", {})
        miss = [c for c, _ in columns if c not in fields]
        extra = [f for f in fields if f not in {c for c, _ in columns}]
        null_rule = [c for c, nn in columns if nn and str(fields.get(c, {}).get("rule", "")).upper().startswith("NULL")]
        ok2 = bool(columns) and not miss and not extra and not null_rule
        checks.append(("2. Target columns", ok2,
                       f"{len(fields)}/{len(columns)} columns have rules" if ok2 else
                       f"missing {miss}; unknown {extra}; NOT NULL with NULL rule {null_rule}"))

        bad_src = [f"{t}.{c}" for t, cols in spec.get("source_tables", {}).items() for c in cols
                   if c not in src_cols.get(t, set())]
        declared = {f"{t}.{c}" for t, cols in spec.get("source_tables", {}).items() for c in cols}
        bad_lookup = [f"{k}: {lk['source']}" for k, lk in spec.get("lookups", {}).items()
                      if lk["source"] not in declared]
        lineage = [(col, src) for col, f in fields.items() for src in f.get("from", [])]
        bad_from = [f"{col} <- {src}" for col, src in lineage if src not in declared]
        ok3 = not bad_src and not bad_lookup and not bad_from
        checks.append(("3. Source fields", ok3,
                       f"{len(declared)} fields exist in {src_schema}; {len(lineage)} lineage links "
                       f"('from') point at declared fields" if ok3 else
                       f"not in {src_schema}: {bad_src}; lookups reading undeclared fields: {bad_lookup}; "
                       f"lineage to undeclared fields: {bad_from}"))

        refs = list(walk_concepts(spec))
        cands = [(lk_name, c) for lk_name, lk in spec.get("lookups", {}).items()
                 for c in lk.get("reference_candidates", [])]
        ids = sorted({int(c["concept_id"]) for _, c in refs} | {int(c["concept_id"]) for _, c in cands})
        found = {}
        if ids:
            for row in _pg.query_script(
                    "SELECT concept_id::text, vocabulary_id, domain_id, coalesce(standard_concept, ''), "
                    f"coalesce(invalid_reason, ''), concept_name FROM {vocab}.concept "
                    f"WHERE concept_id IN ({', '.join(map(str, ids))});"):
                found[int(row[0])] = row[1:]
        concept_lines, bad_concepts = [], []
        for where, c in refs:
            cid = int(c["concept_id"])
            row = found.get(cid)
            if row is None:
                bad_concepts.append(f"{cid} missing")
                concept_lines.append(f"| {cid} | {where} | {c['domain']} | - | - | - | - | FAIL: not in vocabulary |")
                continue
            vocab_id, domain, std, invalid, cname = row
            problems = [p for p, bad in (("domain " + domain, domain != c["domain"]),
                                         ("not standard", std != "S"), ("invalid " + invalid, invalid != ""))
                        if bad]
            hint = c.get("name_hint")
            hint_ok = "-" if not hint else ("yes" if hint.lower() == cname.lower() else "no")
            if hint and hint_ok == "no":
                print(f"  name check {name} {cid}: vocabulary name differs from hint {hint!r}")
            bad_concepts += [f"{cid} {', '.join(problems)}"] if problems else []
            concept_lines.append(f"| {cid} | {where} | {c['domain']} | {vocab_id} | {domain} | {std or '-'} | "
                                 f"{hint_ok} | {'PASS' if not problems else 'FAIL: ' + ', '.join(problems)} |")
        checks.append(("4. Concepts", not bad_concepts,
                       f"{len(refs)} references, {len({int(c['concept_id']) for _, c in refs})} distinct concepts valid"
                       if not bad_concepts else f"problems: {bad_concepts}"))

        cand_lines = []
        for lk_name, c in cands:
            row = found.get(int(c["concept_id"]))
            state = "not in vocabulary" if row is None else \
                f"{row[0]} / domain {row[1]} / standard {row[2] or '-'} / invalid {row[3] or '-'}"
            cand_lines.append(f"| {lk_name} | {c['source_value']} | {c['concept_id']} | {state} |")

        cov_lines = []
        for lk_name, lk in spec.get("lookups", {}).items():
            table, field = lk["source"].split(".")
            counts = {"mapped": 0, "zero": 0, "unknown": 0, "null": 0}
            unknown_values = []
            for value, n in _pg.query_script(
                    f"SELECT {_pg.check_identifier(field)}, count(*)::text "
                    f"FROM {src_schema}.{_pg.check_identifier(table)} "
                    "GROUP BY 1 ORDER BY 1;"):
                value = None if value == "\\N" else value
                kind = covers(lk, value)
                counts[kind] += int(n)
                if kind == "unknown":
                    unknown_values.append(value)
            total = sum(counts.values())
            for value in unknown_values:
                print(f"  not covered by {name}.{lk_name}: {value!r}")
            cov_lines.append(f"| {lk_name} | {lk['source']} | {total:,} | {counts['mapped']:,} | {counts['zero']:,} | "
                             f"{counts['null']:,} | {counts['unknown']:,} | {len(unknown_values)} | "
                             f"{'PASS' if not unknown_values else 'WARN'} |")

        spec_ok = all(ok for _, ok, _ in checks)
        gate &= spec_ok
        summary.append((name, spec.get("status"), spec.get("version"), spec_ok,
                        sum(1 for line in cov_lines if line.endswith("WARN |"))))
        out += [f"## {name} ({path.relative_to(REPO_ROOT).as_posix()})", "",
                f"Target `{target.get('schema')}.{target.get('table')}` (OMOP CDM {target.get('cdm_version')}); "
                f"status `{spec.get('status')}`, version {spec.get('version')}.", "",
                "| Check | Result | Detail |", "| --- | --- | --- |"]
        out += [f"| {c} | {'PASS' if ok else 'FAIL'} | {d} |" for c, ok, d in checks] + [""]
        out += ["Concepts used by the spec:", "",
                "| concept_id | Where | Expected domain | Vocabulary | Domain | Standard | Name = hint | Result |",
                "| ---: | --- | --- | --- | --- | --- | --- | --- |"] + concept_lines + [""]
        if cand_lines:
            out += ["Reference candidates (not used yet):", "",
                    "| Lookup | Source value | concept_id | Vocabulary / domain / standard / invalid |",
                    "| --- | --- | ---: | --- |"] + cand_lines + [""]
        if cov_lines:
            out += ["Lookup coverage on the staging data (rows):", "",
                    "| Lookup | Source field | Rows | Mapped | 0 by decision | NULL | Not covered | Values not covered "
                    "| Result |",
                    "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |"] + cov_lines + [""]

    stamp = datetime.now(UTC).isoformat(timespec="seconds")
    head = [f"# Mapping spec validation: `{args.source}`", "",
            f"Generated by `scripts/validate_mapping_specs.py` at {stamp} UTC (overwritten on every run). "
            f"Specs are checked against the rendered OMOP CDM DDL, staging schema `{src_schema}` and vocabulary "
            f"schema `{vocab}`.", "",
            f"- Gate (structure, target columns, source fields, concepts): **{'PASS' if gate else 'FAIL'}**", "",
            "| Spec | Status | Version | Gate | Lookups with uncovered values |", "| --- | --- | --- | --- | ---: |"]
    head += [f"| {n} | {st} | {v} | {'PASS' if ok else 'FAIL'} | {w} |" for n, st, v, ok, w in summary] + [""]
    report = REPO_ROOT / "docs" / "evidence" / f"mapping_specs_{args.source}.md"
    report.write_text("\n".join(head + out) + "\n", encoding="utf-8", newline="\n")
    for n, st, v, ok, w in summary:
        print(f"{'PASS' if ok else 'FAIL'}  {n:<22} {st} {v}  lookups with uncovered values: {w}")
    print(f"\nGate: {'PASS' if gate else 'FAIL'}. Report -> {report.relative_to(REPO_ROOT).as_posix()}")
    return 0 if gate else 1


if __name__ == "__main__":
    sys.exit(main())
