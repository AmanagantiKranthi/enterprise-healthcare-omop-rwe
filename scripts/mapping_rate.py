"""Data-level vocabulary mapping coverage of source codes (mapping-rate analysis).

Usage (repository root, Windows host .venv; PostgreSQL running with the staging and vocab schemas loaded):
    .\\.venv\\Scripts\\python.exe scripts\\mapping_rate.py --source mimic_iv_demo

Configuration: config/mappings/coverage.yaml (one entry per coded source field; each entry restates the
matching rule of its mapping spec, or, before the spec exists, the planned rule). For every source row the script
finds, exactly as the spec does:
  1. the source concept (vocabulary from a version field, a fixed value or the code's pattern; concept_code matched
     with or without dots; empty codes and configured placeholders such as NDC '0' count as missing),
  2. its standard targets ('Maps to', valid, standard_concept 'S'),
  3. where the row goes: targets in the spec's domain -> the spec's table (one row per target); targets in
     other domains -> other tables; no target -> the spec's table with concept_id 0.
Reported by vocabulary: rows and distinct codes with a source concept, with a standard target, routed to the
spec's domain or elsewhere, one-to-many codes, codes matching more than one source concept.
Gate: projected target rows with concept_id 0 against the OHDSI DataQualityDashboard thresholds. The gate decides
the exit code only for entries whose spec exists and whose gate is not marked `enforce: false` (Week 4 decision D8,
with the reason in the configuration); otherwise it is reported as information.
Content checks (config `content_checks`): source rows and persons whose standard target is a given concept or one of
its descendants (for the Type 2 diabetes use case); counts from 1 to 4 are shown as <5.

Outputs:
  docs/evidence/mapping_rate_<source>.md                    counts only (no codes, no values)
  mappings/usagi/input/<source>_<entry>_unmapped.csv       unmapped codes with frequency and title: Usagi input,
                                                           local only (git-ignored)
"""

from __future__ import annotations

import argparse
import csv
import sys
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _pg  # noqa: E402

REPO_ROOT = _pg.REPO_ROOT
CONFIG = REPO_ROOT / "config" / "mappings" / "coverage.yaml"
SPECS = REPO_ROOT / "config" / "mappings"
EVIDENCE_DIR = REPO_ROOT / "docs" / "evidence"
USAGI_DIR = REPO_ROOT / "mappings" / "usagi" / "input"
VOCAB = "vocab"
MATCH = {"ignore_dots": "REPLACE(c.concept_code, '.', '') = s.code", "exact": "c.concept_code = s.code"}


def literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


MISSING = "\\N"   # how query_script returns NULL


def code_expr(entry: dict) -> str:
    """The source code as the spec reads it: trimmed; NULL when empty or a configured placeholder (e.g. NDC '0')."""
    code = _pg.check_identifier(entry["code"])
    placeholders = ", ".join(literal(v) for v in ["", *entry.get("missing_codes", [])])
    return f"CASE WHEN TRIM({code}) IN ({placeholders}) THEN NULL ELSE TRIM({code}) END"


def vocabulary_expr(entry: dict) -> str:
    """The source vocabulary of a row: from a version field, a fixed value, or the code's pattern."""
    vocabulary = entry["vocabulary"]
    if "value" in vocabulary:
        return literal(vocabulary["value"])
    if "by_pattern" in vocabulary:
        code = code_expr(entry)
        return "CASE " + " ".join(f"WHEN {code} ~ {literal(p['pattern'])} THEN {literal(p['vocabulary'])}"
                                  for p in vocabulary["by_pattern"]) + " END"
    field = _pg.check_identifier(vocabulary["field"])
    return "CASE " + field + " " + " ".join(
        f"WHEN {literal(k)} THEN {literal(v)}" for k, v in vocabulary["values"].items()) + " END"


def vocabulary_rule(entry: dict) -> str:
    vocabulary = entry["vocabulary"]
    if "value" in vocabulary:
        return f"vocabulary {vocabulary['value']}"
    if "by_pattern" in vocabulary:
        return "vocabulary by code pattern (" + ", ".join(
            f"`{p['pattern']}` → {p['vocabulary']}" for p in vocabulary["by_pattern"]) + ")"
    return f"source concept by `{vocabulary['field']}` (" + ", ".join(
        f"{k} → {v}" for k, v in vocabulary["values"].items()) + ")"


def code_summary(schema: str, entry: dict) -> list[dict]:
    """One row per (vocabulary, code): frequency, source concepts, standard targets and their domains."""
    table = _pg.check_identifier(entry["table"])
    same = "x.vocabulary_id = s.vocabulary_id AND x.code = s.code"
    sql = f"""
WITH src AS (
  SELECT {vocabulary_expr(entry)} AS vocabulary_id, {code_expr(entry)} AS code, count(*) AS n
  FROM {schema}.{table} GROUP BY 1, 2),
sc AS (
  SELECT s.vocabulary_id, s.code, c.concept_id
  FROM src s JOIN {VOCAB}.concept c ON c.vocabulary_id = s.vocabulary_id AND {MATCH[entry['code_match']]}),
tg AS (
  SELECT DISTINCT sc.vocabulary_id, sc.code, t.concept_id, t.domain_id
  FROM sc JOIN {VOCAB}.concept_relationship r
    ON r.concept_id_1 = sc.concept_id AND r.relationship_id = 'Maps to' AND r.invalid_reason IS NULL
  JOIN {VOCAB}.concept t ON t.concept_id = r.concept_id_2 AND t.standard_concept = 'S' AND t.invalid_reason IS NULL)
SELECT coalesce(s.vocabulary_id, '(unknown)'), s.code, s.n,
  (SELECT count(*) FROM sc x WHERE {same}),
  coalesce((SELECT string_agg(x.domain_id, '|' ORDER BY x.domain_id) FROM tg x WHERE {same}), '')
FROM src s;"""
    rows = []
    for vocabulary_id, code_value, n, sources, domains in _pg.query_script(sql):
        missing = code_value == MISSING
        rows.append({"vocabulary_id": "(missing code)" if missing else vocabulary_id, "code": code_value,
                     "missing": missing, "n": int(n), "sources": int(sources),
                     "domains": Counter(domains.split("|")) if domains else Counter()})
    return rows


def aggregate(codes: list[dict], domain: str) -> dict:
    a = Counter()
    routed = Counter()
    for c in codes:
        n, targets, in_domain = c["n"], sum(c["domains"].values()), c["domains"].get(domain, 0)
        a["rows"] += n
        a["codes"] += 1
        if c["sources"]:
            a["src_rows"] += n
            a["src_codes"] += 1
        if c["sources"] > 1:
            a["ambiguous_codes"] += 1
            a["ambiguous_rows"] += n
        if targets:
            a["mapped_rows"] += n
            a["mapped_codes"] += 1
        if in_domain:
            a["domain_rows"] += n
            a["domain_codes"] += 1
        if targets and not in_domain:
            a["other_only_rows"] += n
            a["other_only_codes"] += 1
        if targets > 1:
            a["one_to_many_codes"] += 1
        # projection onto the spec's table (spec key derived.domain_routing)
        a["target_rows"] += n * in_domain if targets else n
        if not targets:
            a["target_zero_rows"] += n
        if not c["sources"]:
            a["target_source_zero_rows"] += n
        for d, k in c["domains"].items():
            routed[d] += n * k
    a["routed"] = routed
    return a


def masked(n: int) -> str:
    return "<5" if 0 < n < 5 else f"{n:,}"


def content_check(schema: str, entry: dict, concept: dict) -> tuple[str, int, int]:
    """Rows and persons of an entry's table whose standard target is the concept or one of its descendants."""
    table = _pg.check_identifier(entry["table"])
    person = _pg.check_identifier(entry.get("person", "subject_id"))
    vocabulary, code = literal(concept["vocabulary_id"]), literal(concept["concept_code"])
    found = _pg.query_script(f"SELECT concept_id, concept_name, coalesce(standard_concept, '-') FROM {VOCAB}.concept "
                             f"WHERE vocabulary_id = {vocabulary} AND concept_code = {code};")
    if len(found) != 1:
        return f"{concept['vocabulary_id']} {concept['concept_code']}: {len(found)} concepts found", 0, 0
    concept_id, name, standard = found[0]
    label = f"{concept['vocabulary_id']} {concept['concept_code']}, {concept_id}, {name} (standard {standard})"
    sql = f"""
WITH anc AS (
  SELECT descendant_concept_id AS concept_id FROM {VOCAB}.concept_ancestor
  WHERE ancestor_concept_id = {int(concept_id)}),
src AS (
  SELECT {person} AS person, {vocabulary_expr(entry)} AS vocabulary_id, {code_expr(entry)} AS code
  FROM {schema}.{table}),
sc AS (
  SELECT DISTINCT s.vocabulary_id, s.code, c.concept_id
  FROM (SELECT DISTINCT vocabulary_id, code FROM src WHERE code IS NOT NULL) s
  JOIN {VOCAB}.concept c ON c.vocabulary_id = s.vocabulary_id AND {MATCH[entry['code_match']]}),
hit AS (
  SELECT DISTINCT sc.vocabulary_id, sc.code
  FROM sc JOIN {VOCAB}.concept_relationship r
    ON r.concept_id_1 = sc.concept_id AND r.relationship_id = 'Maps to' AND r.invalid_reason IS NULL
  JOIN anc ON anc.concept_id = r.concept_id_2)
SELECT count(*), count(DISTINCT s.person)
FROM src s JOIN hit h ON h.vocabulary_id = s.vocabulary_id AND h.code = s.code;"""
    rows, persons = _pg.query_script(sql)[0]
    return label, int(rows), int(persons)


def pct(part: int, whole: int) -> str:
    return f"{100 * part / whole:.1f}%" if whole else "-"


def write_usagi_input(source: str, schema: str, entry: dict, codes: list[dict]) -> tuple[Path, int]:
    """Unmapped codes, most frequent first, with their source titles: input for Usagi. Local only."""
    unmapped = sorted((c for c in codes if not c["domains"] and not c["missing"]),
                      key=lambda c: (-c["n"], c["vocabulary_id"], c["code"]))
    names = {}
    spec = entry.get("source_name")
    if spec and unmapped:
        version_of = {v: k for k, v in entry["vocabulary"].get("values", {}).items()}
        t, c, title = (_pg.check_identifier(spec[k]) for k in ("table", "code", "title"))
        v = _pg.check_identifier(spec["version"]) if spec.get("version") else "''"
        sql = (f"SELECT TRIM({c}), {v}, min(translate({title}, E'\\t\\r\\n', '   ')) FROM {schema}.{t} "
               "GROUP BY 1, 2;")
        for code_value, version, text in _pg.query_script(sql):
            names[(version, code_value)] = text
        for u in unmapped:
            u["name"] = names.get((version_of.get(u["vocabulary_id"], ""), u["code"]), "")
    USAGI_DIR.mkdir(parents=True, exist_ok=True)
    path = USAGI_DIR / f"{source}_{entry['name']}_unmapped.csv"
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(["source_code", "source_name", "source_frequency", "source_vocabulary_id", "reason"])
        for u in unmapped:
            writer.writerow([u["code"], u.get("name", ""), u["n"], u["vocabulary_id"],
                             "no source concept" if not u["sources"] else "no standard 'Maps to'"])
    return path, len(unmapped)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Data-level vocabulary mapping coverage of source codes.")
    parser.add_argument("--source", required=True)
    args = parser.parse_args(argv)
    config = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))["sources"].get(args.source)
    if not config:
        print(f"No coverage entries for {args.source!r} in {CONFIG.relative_to(REPO_ROOT).as_posix()}", file=sys.stderr)
        return 2
    schema = _pg.check_identifier(config["schema"])
    started = datetime.now(UTC).isoformat(timespec="seconds")
    release = _pg.query(f"SELECT vocabulary_version FROM {VOCAB}.vocabulary WHERE vocabulary_id = 'None'")
    md = [f"# Vocabulary mapping coverage: `{args.source}`", "",
          f"Generated by `scripts/mapping_rate.py` at {started} (UTC), overwritten on every run. Staging schema "
          f"`{schema}`, vocabulary schema `{VOCAB}` (release `{release[0][0] if release else 'unknown'}`). "
          "Counts only: source codes and their frequencies stay in the local Usagi input file.", ""]
    failed = False
    for entry in config["entries"]:
        spec_file = SPECS / args.source / f"{entry['spec']}.yaml" if entry.get("spec") else None
        spec = yaml.safe_load(spec_file.read_text(encoding="utf-8")) if spec_file else None
        codes = code_summary(schema, entry)
        domain, gate = entry["target_domain"], entry["gate"]
        by_vocab = {v: aggregate([c for c in codes if c["vocabulary_id"] == v], domain)
                    for v in sorted({c["vocabulary_id"] for c in codes})}
        total = aggregate(codes, domain)
        zero_std = 100 * total["target_zero_rows"] / total["target_rows"] if total["target_rows"] else 100.0
        zero_src = 100 * total["target_source_zero_rows"] / total["target_rows"] if total["target_rows"] else 100.0
        ok = zero_std <= gate["standard_max_percent_zero"] and zero_src <= gate["source_max_percent_zero"]
        enforced = spec is not None and gate.get("enforce", True)
        failed |= enforced and not ok
        reason = "no spec yet" if spec is None else "not enforced, see below"
        verdict = ("PASS" if ok else "FAIL") if enforced else ("pass" if ok else "fail") + f" (information: {reason})"
        usagi, unmapped = write_usagi_input(args.source, schema, entry, codes)
        target = spec["target"]["table"] if spec else entry["target_table"]
        missing = sum(c["n"] for c in codes if c["missing"])
        rule = (f"Rule from `config/mappings/{args.source}/{entry['spec']}.yaml` v{spec['version']} ({spec['status']})"
                if spec else "Planned rule (no spec yet)")
        md += [
            f"## {entry['name']}: `{schema}.{entry['table']}.{entry['code']}` → `{target}`", "",
            f"{rule}: {vocabulary_rule(entry)}, code match `{entry['code_match']}`; standard targets by valid "
            f"'Maps to'; targets in domain {domain} go to `{target}`, others are routed to their own tables; no "
            f"target → `{target}` with concept_id 0." + (f" {entry['note'].strip()}" if entry.get("note") else ""), "",
            f"- Gate: **{verdict}** (OHDSI DataQualityDashboard v2.9.1 thresholds on the projected `{target}` rows)",
            f"  - `{gate['standard_concept_field']}` = 0: {total['target_zero_rows']:,} of {total['target_rows']:,} "
            f"rows, {zero_std:.2f}% (threshold {gate['standard_max_percent_zero']}%)",
            f"  - `{gate['source_concept_field']}` = 0: {total['target_source_zero_rows']:,} of "
            f"{total['target_rows']:,} rows, {zero_src:.2f}% (threshold {gate['source_max_percent_zero']}%)",
            *([f"  - Not enforced: {' '.join(gate['why'].split())}"] if spec is not None and not enforced else []),
            f"- Codes matching more than one source concept: {total['ambiguous_codes']} "
            f"({total['ambiguous_rows']:,} rows)"
            + (" (WARN: the join would duplicate these rows)" if total["ambiguous_codes"] else ""),
            f"- Rows without a code (empty or a placeholder: {entry.get('missing_codes', [])}): {missing:,}",
            f"- Unmapped codes written to the local Usagi input: {unmapped} "
            f"(`{usagi.relative_to(REPO_ROOT).as_posix()}`, git-ignored)", "",
            "| Vocabulary | Rows | Codes | Source concept found (rows / codes) | Standard target (rows / codes) | "
            f"Target in {domain} (rows / codes) | Only other domains (rows / codes) | One-to-many codes | "
            f"Projected `{target}` rows | of which concept_id 0 |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
        for name, a in [*by_vocab.items(), ("**Total**", total)]:
            md.append(
                f"| {name} | {a['rows']:,} | {a['codes']:,} "
                f"| {pct(a['src_rows'], a['rows'])} / {pct(a['src_codes'], a['codes'])} "
                f"| {pct(a['mapped_rows'], a['rows'])} / {pct(a['mapped_codes'], a['codes'])} "
                f"| {pct(a['domain_rows'], a['rows'])} / {pct(a['domain_codes'], a['codes'])} "
                f"| {a['other_only_rows']:,} / {a['other_only_codes']:,} | {a['one_to_many_codes']:,} "
                f"| {a['target_rows']:,} | {a['target_zero_rows']:,} |")
        md += ["", f"Standard targets by domain (source rows × targets; rows outside {domain} are routed by their "
               "own specs):", "", "| Domain | Rows |", "| --- | ---: |"]
        md += [f"| {d} | {n:,} |" for d, n in sorted(total["routed"].items(), key=lambda x: -x[1])]
        md.append("")
        print(f"{verdict.split()[0]:<4}  {entry['name']:<14} rows {total['rows']:,}  codes {total['codes']:,}  "
              f"standard target {pct(total['mapped_rows'], total['rows'])} of rows  projected {target} "
              f"{total['target_rows']:,} rows: concept_id 0 {zero_std:.2f}% "
              f"(max {gate['standard_max_percent_zero']}%), source_concept_id 0 {zero_src:.2f}% "
              f"(max {gate['source_max_percent_zero']}%)  unmapped codes {unmapped}")
    checks = config.get("content_checks", [])
    if checks:
        md += ["## Analysis-relevant content", "",
               "Source rows and persons whose standard target ('Maps to', as in the projection above) is the concept "
               "or one of its descendants (`concept_ancestor`). Counts from 1 to 4 are shown as <5.", "",
               "| Content | Entry | Concept (vocabulary, code, id, name) | Rows | Persons |",
               "| --- | --- | --- | ---: | ---: |"]
        entries = {e["name"]: e for e in config["entries"]}
        for check in checks:
            found, rows, persons = content_check(schema, entries[check["entry"]], check["concept"])
            md.append(f"| {check['name']} | {check['entry']} | {found} | {masked(rows)} | {masked(persons)} |")
            print(f"INFO  {check['name']:<40} rows {masked(rows):>6}  persons {masked(persons):>4}  ({found})")
        md.append("")
    evidence = EVIDENCE_DIR / f"mapping_rate_{args.source}.md"
    evidence.parent.mkdir(parents=True, exist_ok=True)
    with evidence.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(md) + "\n")
    print(f"\nGate: {'FAIL' if failed else 'PASS'}. Evidence -> {evidence.relative_to(REPO_ROOT).as_posix()}")
    print(f"Usagi input (local only) -> {USAGI_DIR.relative_to(REPO_ROOT).as_posix()}/")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
