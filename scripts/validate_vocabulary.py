"""Validate the OHDSI Standardized Vocabularies loaded into the `vocab` schema.

Usage (repository root, Windows host .venv):
    .\\.venv\\Scripts\\python.exe scripts\\validate_vocabulary.py --release athena_v20260829

Two stages, because the vocabulary tables are large (about 133 million rows):
  --stage pre-keys   right after the load, before any index exists: fast checks only (1-6 primary keys, 9)
  --stage post-keys  after primary keys, indices and foreign keys: every check. Foreign keys that
                     PostgreSQL has validated are not scanned again (validation already proved 0 orphans).

Checks                                                                         Gate
  1. Release            vocabulary 'None' version; bundle SHA-256 in registry = bundle evidence   yes
  2. Row counts         database rows = data lines of each CSV (counted again, independently)    yes
  3. Columns and types  database columns = official OMOP CDM 5.4 DDL                             yes
  4. Vocabularies       every vocabulary with version and concept count; required ones present   yes
  5. UCUM               UCUM present with standard unit concepts                                 yes
  6. Keys               PK uniqueness; duplicate natural keys in relationship/ancestor/strength  yes
  7. Standard concepts  distribution by domain; standard concepts that are invalid               no (WARN)
  8. Relationships      valid 'Maps to' targets are standard and valid; 'Maps to' = 'Mapped from';
                        'Maps to' coverage of source vocabularies                                 no (WARN)
  9. Reserved concepts  concept_id 0; CDM version concept 756265 used by cdm_source              yes
 10. Referential integrity  orphans for every FK in the rendered DDL; constraint status          yes
Report: docs/evidence/vocabulary_validation.md (overwritten). IDs, counts and versions only: no concept
names or other licensed vocabulary content.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _pg  # noqa: E402
from load_vocabulary import data_lines  # noqa: E402
from validate_reference_cdm import (  # noqa: E402
    COLUMN_DEF,
    FK_DEF,
    INDEX_DEF,
    PK_DEF,
    TABLE_BLOCK,
    ddl_type,
    q,
    status,
)

REPO_ROOT = _pg.REPO_ROOT
CONFIG = REPO_ROOT / "config" / "cdm" / "schemas.yaml"
REGISTRY = REPO_ROOT / "config" / "sources" / "source_registry.yaml"
BUNDLE_EVIDENCE = REPO_ROOT / "docs" / "evidence" / "vocab_bundle_verification.md"
REPORTS = {"pre-keys": REPO_ROOT / "docs" / "evidence" / "vocabulary_validation_pre_keys.md",
           "post-keys": REPO_ROOT / "docs" / "evidence" / "vocabulary_validation.md"}
RENDERED = REPO_ROOT / "sql" / "ddl" / "postgresql" / "rendered"
CDM54_VERSION_CONCEPT = 756265
SESSION = "SET work_mem = '256MB';\n"  # large hash joins/aggregates; needs shm_size on the container
NATURAL_KEYS = {
    "concept_relationship": ["concept_id_1", "concept_id_2", "relationship_id"],
    "concept_ancestor": ["ancestor_concept_id", "descendant_concept_id"],
    "drug_strength": ["drug_concept_id", "ingredient_concept_id"],
}


def rows(sql: str) -> list[list[str]]:
    return _pg.query_script(SESSION + sql)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate the loaded OHDSI vocabulary.")
    parser.add_argument("--release", required=True)
    parser.add_argument("--schema", default="vocab")
    parser.add_argument("--stage", required=True, choices=sorted(REPORTS))
    args = parser.parse_args(argv)
    pre = args.stage == "pre-keys"
    report = REPORTS[args.stage]

    s = _pg.check_identifier(args.schema)
    config = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))
    spec = config["schemas"][s]
    vocab_tables = config["vocabulary_tables"]
    host_dir = REPO_ROOT / "vocab" / args.release
    ddl_dir = RENDERED / s
    summary: list[tuple[str, str, str, bool]] = []
    out: list[str] = []

    # 1. Release ------------------------------------------------------------
    registry = yaml.safe_load(REGISTRY.read_text(encoding="utf-8"))
    entry = next(v for k, v in registry["sources"].items() if k == "athena_vocabulary")
    zip_sha = entry["retrieval"]["zip_sha256"]
    evidence = BUNDLE_EVIDENCE.read_text(encoding="utf-8") if BUNDLE_EVIDENCE.exists() else ""
    bundle_ok = (zip_sha in evidence and "**Result: PASS**" in evidence
                 and f"Extracted folder: `vocab/{args.release}`" in evidence)
    none_row = rows(f"SELECT vocabulary_version FROM {s}.vocabulary WHERE vocabulary_id = 'None';")
    release = none_row[0][0] if none_row else None
    ok1 = bundle_ok and bool(release) and entry["retrieval"]["extracted_to"] == f"vocab/{args.release}"
    summary.append(("1. Release", status(ok1), f"release {release}; bundle {entry['version']}, zip SHA-256 "
                    f"{zip_sha[:12]}... {'verified against the extracted files' if bundle_ok else 'NOT VERIFIED'}",
                    True))
    out += ["## 1. Release and provenance", "",
            "| Item | Value |", "| --- | --- |",
            f"| Vocabulary release (`vocabulary_id = 'None'`) | {release} |",
            f"| Athena bundle | {entry['title']} ({entry['version']}) |",
            f"| Zip SHA-256 (registry) | `{zip_sha}` |",
            f"| Zip verified against extracted files | {'PASS' if bundle_ok else 'FAIL'} "
            f"(`{BUNDLE_EVIDENCE.relative_to(REPO_ROOT).as_posix()}`) |",
            f"| Folder | `{entry['retrieval']['extracted_to']}` |", ""]

    # 2. Row counts --------------------------------------------------------------
    files = {p.stem.lower(): p for p in sorted(host_dir.glob("*.csv"))}
    db_counts = {r[0]: int(r[1]) for r in rows("\nUNION ALL\n".join(
        f"SELECT '{t}', count(*)::text FROM {s}.{t}" for t in vocab_tables) + ";")}
    out += ["## 2. Row counts", "", "| Table | CSV data lines | Database rows | Result |",
            "| --- | ---: | ---: | --- |"]
    fail2 = 0
    for t in vocab_tables:
        lines = data_lines(files[t]) if t in files else 0
        ok = lines == db_counts[t]
        fail2 += not ok
        out.append(f"| {t} | {lines:,}{'' if t in files else ' (no file)'} | {db_counts[t]:,} | {status(ok)} |")
    extra = sorted(set(files) - set(vocab_tables))
    out += ["", f"Files with no OMOP CDM 5.4 table (not loaded): {', '.join(extra) if extra else 'none'}.", ""]
    total = sum(db_counts.values())
    summary.append(("2. Row counts", status(fail2 == 0),
                    f"{len(vocab_tables) - fail2}/{len(vocab_tables)} tables match; {total:,} rows", True))

    # 3. Columns and types ------------------------------------------------------
    ddl = {t.lower(): [(c.lower(), ddl_type(ty), nn == "NOT NULL") for c, ty, nn in COLUMN_DEF.findall(body)]
           for t, body in TABLE_BLOCK.findall((ddl_dir / "01_tables.sql").read_text(encoding="utf-8"))}
    cat: dict[str, list] = {}
    for t, c, dt, ml, nl in rows(
            "SELECT table_name, column_name, data_type, coalesce(character_maximum_length::text, ''), "
            f"is_nullable FROM information_schema.columns WHERE table_schema = '{s}' "
            "ORDER BY table_name, ordinal_position;"):
        cat.setdefault(t, []).append((c, (dt, int(ml) if ml else None), nl == "NO"))
    bad3 = [t for t in vocab_tables if cat.get(t) != ddl.get(t)]
    n_cols = sum(len(v) for v in cat.values())
    summary.append(("3. Columns and types", status(not bad3),
                    f"{n_cols} columns match the official DDL" if not bad3 else f"differ: {bad3}", True))
    out += ["## 3. Columns and data types", "",
            f"{n_cols} columns in {len(cat)} tables compared with the official OMOP CDM 5.4 DDL (name, order, "
            f"type, length, NOT NULL): **{status(not bad3)}**" + (f" - differ: {bad3}" if bad3 else ""), ""]

    # 4. Vocabularies --------------------------------------------------------------
    vocab_rows = rows(
        f"SELECT v.vocabulary_id, coalesce(v.vocabulary_version, ''), count(c.concept_id)::text, "
        f"(count(c.concept_id) FILTER (WHERE c.standard_concept = 'S'))::text "
        f"FROM {s}.vocabulary v LEFT JOIN {s}.concept c ON c.vocabulary_id = v.vocabulary_id "
        "GROUP BY 1, 2 ORDER BY 1;")
    present = {r[0]: int(r[2]) for r in vocab_rows}
    required = spec.get("required_vocabularies", [])
    missing = [v for v in required if v != "None" and present.get(v, 0) == 0] + \
              (["None"] if "None" in required and "None" not in present else [])
    cpt4 = present.get("CPT4", 0)
    summary.append(("4. Vocabularies", status(not missing),
                    f"{len(vocab_rows)} vocabularies; {len(required) - len(missing)}/{len(required)} required "
                    f"present; CPT4 concepts {cpt4}", True))
    out += ["## 4. Vocabularies", "",
            f"Required (config/cdm/schemas.yaml): {len(required) - len(missing)}/{len(required)} present"
            + (f"; missing: {', '.join(missing)}" if missing else "") + ".",
            f"CPT4: {cpt4} concepts (not requested; needs a UMLS licence).", "",
            "| Vocabulary | Version | Concepts | Standard | Required |", "| --- | --- | ---: | ---: | --- |"]
    out += [f"| {v} | {ver} | {int(n):,} | {int(st):,} | {'yes' if v in required else ''} |"
            for v, ver, n, st in vocab_rows] + [""]

    # 5. UCUM -------------------------------------------------------------------------
    ucum = rows(f"SELECT count(*)::text, (count(*) FILTER (WHERE standard_concept = 'S'))::text, "
                f"(count(*) FILTER (WHERE domain_id = 'Unit'))::text FROM {s}.concept WHERE vocabulary_id = 'UCUM';")[0]
    ucum_version = next((ver for v, ver, *_ in vocab_rows if v == "UCUM"), None)
    ok5 = int(ucum[1]) > 0
    summary.append(("5. UCUM", status(ok5), f"version {ucum_version}; {int(ucum[0]):,} concepts, "
                    f"{int(ucum[1]):,} standard, {int(ucum[2]):,} in domain Unit", True))
    out += ["## 5. UCUM units", "",
            f"UCUM version `{ucum_version}`: {int(ucum[0]):,} concepts, {int(ucum[1]):,} standard, "
            f"{int(ucum[2]):,} in domain `Unit`. Result: **{status(ok5)}**", ""]

    # 6. Keys --------------------------------------------------------------------------
    pks = [(t.lower(), n.lower(), [c.strip().lower() for c in cols.split(",")])
           for t, n, cols in PK_DEF.findall((ddl_dir / "02_primary_keys.sql").read_text(encoding="utf-8"))]
    keys = [(t, n, cols, "primary key") for t, n, cols in pks] + ([] if pre else
           [(t, f"natural_{t}", cols, "natural key") for t, cols in NATURAL_KEYS.items()])
    key_sql = "\nUNION ALL\n".join(
        f"SELECT '{n}', (SELECT count(*) FROM (SELECT 1 FROM {s}.{t} GROUP BY {', '.join(cols)} "
        f"HAVING count(*) > 1) d)::text, (SELECT count(*) FROM {s}.{t} WHERE "
        f"{' OR '.join(c + ' IS NULL' for c in cols)})::text" for t, n, cols, _ in keys) + ";"
    key_res = {r[0]: (int(r[1]), int(r[2])) for r in rows(key_sql)}
    out += ["## 6. Keys: duplicates and NULLs", "",
            "| Table | Key | Kind | Duplicate key values | NULL keys | Result |",
            "| --- | --- | --- | ---: | ---: | --- |"]
    fail6 = 0
    for t, n, cols, kind in keys:
        dup, nul = key_res[n]
        ok = dup == 0 and nul == 0
        fail6 += not ok
        out.append(f"| {t} | {', '.join(cols)} | {kind} | {dup:,} | {nul:,} | {status(ok)} |")
    out.append("")
    summary.append(("6. Keys", status(fail6 == 0), f"{len(keys) - fail6}/{len(keys)} keys without duplicates "
                    f"or NULLs ({len(pks)} primary, {0 if pre else len(NATURAL_KEYS)} natural)", True))

    if pre:
        summary.append(("7-8. Content checks", "INFO", "deferred to --stage post-keys (need indexes)", False))
    else:
        # 7. Standard concepts ------------------------------------------------------------
        dist = rows(f"SELECT domain_id, (count(*) FILTER (WHERE standard_concept = 'S'))::text, "
                    f"(count(*) FILTER (WHERE standard_concept = 'C'))::text, "
                    f"(count(*) FILTER (WHERE standard_concept IS NULL))::text, count(*)::text "
                    f"FROM {s}.concept GROUP BY domain_id ORDER BY count(*) DESC;")
        bad_std = int(rows(f"SELECT count(*) FROM {s}.concept WHERE standard_concept = 'S' "
                           "AND invalid_reason IS NOT NULL;")[0][0])
        tot = [sum(int(r[i]) for r in dist) for i in (1, 2, 3, 4)]
        summary.append(("7. Standard concepts", "PASS" if bad_std == 0 else "WARN",
                        f"{tot[0]:,} standard, {tot[1]:,} classification, {tot[2]:,} non-standard; "
                        f"{bad_std} standard-but-invalid", False))
        out += ["## 7. Standard concepts", "",
                f"Totals: {tot[0]:,} standard (S), {tot[1]:,} classification (C), {tot[2]:,} non-standard, "
                f"{tot[3]:,} concepts. Standard concepts with an `invalid_reason`: {bad_std:,}.", "",
                "| Domain | Standard | Classification | Non-standard | Total |", "| --- | ---: | ---: | ---: | ---: |"]
        out += [f"| {d} | {int(a):,} | {int(b):,} | {int(c):,} | {int(t):,} |" for d, a, b, c, t in dist] + [""]

        # 8. Relationships -----------------------------------------------------------------
        maps = rows(
            f"SELECT (SELECT count(*) FROM {s}.concept_relationship WHERE relationship_id = 'Maps to' "
            f"AND invalid_reason IS NULL)::text, "
            f"(SELECT count(*) FROM {s}.concept_relationship WHERE relationship_id = 'Mapped from' "
            f"AND invalid_reason IS NULL)::text, "
            f"(SELECT count(*) FROM {s}.concept_relationship r JOIN {s}.concept c ON c.concept_id = r.concept_id_2 "
            f"WHERE r.relationship_id = 'Maps to' AND r.invalid_reason IS NULL "
            f"AND (c.standard_concept IS DISTINCT FROM 'S' OR c.invalid_reason IS NOT NULL))::text;")[0]
        maps_to, mapped_from, bad_target = (int(x) for x in maps)
        cov_vocabs = spec.get("mapping_coverage_vocabularies", [])
        cov = rows("\nUNION ALL\n".join(
            f"SELECT '{v}', count(*)::text, count(*) FILTER (WHERE EXISTS (SELECT 1 FROM {s}.concept_relationship r "
            "WHERE r.concept_id_1 = c.concept_id AND r.relationship_id = 'Maps to' "
            "AND r.invalid_reason IS NULL))::text "
            f"FROM {s}.concept c WHERE c.vocabulary_id = '{v}' AND c.invalid_reason IS NULL "
            f"AND c.standard_concept IS NULL" for v in cov_vocabs) + ";") if cov_vocabs else []
        ok8 = bad_target == 0 and maps_to == mapped_from
        summary.append(("8. Relationships", "PASS" if ok8 else "WARN",
                        f"'Maps to' {maps_to:,} / 'Mapped from' {mapped_from:,}; non-standard or invalid targets "
                        f"{bad_target:,}", False))
        out += ["## 8. Concept relationships", "",
                f"- Valid 'Maps to': {maps_to:,}; valid 'Mapped from': {mapped_from:,} "
                f"({'equal' if maps_to == mapped_from else 'NOT equal'})",
                f"- Valid 'Maps to' rows whose target is not a valid standard concept: {bad_target:,}", "",
                "'Maps to' coverage of valid non-standard source concepts (input for source-to-target mapping):", "",
                "| Vocabulary | Valid non-standard concepts | With a valid 'Maps to' | Coverage |",
                "| --- | ---: | ---: | ---: |"]
        for v, n, m in cov:
            n, m = int(n), int(m)
            out.append(f"| {v} | {n:,} | {m:,} | {100 * m / n:.1f}% |" if n else f"| {v} | 0 | 0 | - |")
        out.append("")

    # 9. Reserved concepts ---------------------------------------------------------------
    res = {r[0]: r[1:] for r in rows(
        f"SELECT concept_id::text, vocabulary_id, domain_id, concept_class_id, coalesce(standard_concept, ''), "
        f"coalesce(invalid_reason, '') FROM {s}.concept WHERE concept_id IN (0, {CDM54_VERSION_CONCEPT});")}
    ok9 = "0" in res and str(CDM54_VERSION_CONCEPT) in res
    version_row = res.get(str(CDM54_VERSION_CONCEPT))
    version_text = f"present ({'/'.join(version_row[:3])})" if version_row else "MISSING"
    summary.append(("9. Reserved concepts", status(ok9),
                    f"concept 0 {'present' if '0' in res else 'MISSING'}; {CDM54_VERSION_CONCEPT} {version_text}",
                    True))
    out += ["## 9. Reserved concepts", "", "| concept_id | Vocabulary | Domain | Class | Standard | Invalid |",
            "| --- | --- | --- | --- | --- | --- |"]
    out += [f"| {cid} | " + " | ".join(v or "-" for v in vals) + " |" for cid, vals in sorted(res.items())]
    out += ["", f"`{CDM54_VERSION_CONCEPT}` is the `cdm_version_concept_id` written by the Synthea27Nj "
            "reference (`ref_synthea27nj.cdm_source`) and used for this project's CDM 5.4 schemas.", ""]

    # 10. Referential integrity ------------------------------------------------------------
    fks = [(t.lower(), n.lower(), c.lower(), ps.lower(), pt.lower(), pc.lower())
           for t, n, c, ps, pt, pc in FK_DEF.findall((ddl_dir / "04_foreign_keys.sql").read_text(encoding="utf-8"))]
    cons = {r[0]: (r[1], r[2]) for r in rows(
        "SELECT k.conname, k.contype, k.convalidated::text FROM pg_constraint k "
        f"JOIN pg_namespace n ON n.oid = k.connamespace WHERE n.nspname = '{s}' AND k.contype IN ('p', 'f');")}
    # A validated FK has 0 orphans by definition; scan only FKs that are missing or NOT VALID (post-keys).
    to_scan = [] if pre else [fk for fk in fks if cons.get(fk[1], ("", "false"))[1] != "true"]
    orphans = {n: 0 for _, n, *_ in fks if cons.get(n, ("", "false"))[1] == "true"}
    if to_scan:
        orphans.update({r[0]: int(r[1]) for r in rows("\nUNION ALL\n".join(
            f"SELECT '{n}', count(*)::text FROM {s}.{t} x WHERE x.{q(c)} IS NOT NULL AND NOT EXISTS "
            f"(SELECT 1 FROM {ps}.{pt} p WHERE p.{q(pc)} = x.{q(c)})" for t, n, c, ps, pt, pc in to_scan) + ";")})
    failing = [(t, n, c, pt, orphans[n]) for t, n, c, _, pt, _ in fks if orphans.get(n)]
    fk_present = sum(1 for _, n, *_ in fks if n in cons)
    fk_valid = sum(1 for _, n, *_ in fks if cons.get(n, ("", "false"))[1] == "true")
    n_idx = int(rows(f"SELECT count(*) FROM pg_indexes WHERE schemaname = '{s}' AND indexname NOT LIKE 'xpk%';")[0][0])
    n_idx_expected = len(INDEX_DEF.findall((ddl_dir / "03_indices.sql").read_text(encoding="utf-8")))
    n_pk = sum(1 for _, n, _ in pks if n in cons)
    if pre:
        summary.append(("10. Referential integrity", "INFO", "deferred: PostgreSQL validates every FK in "
                        "--step foreign_keys; --stage post-keys reports the result", False))
    else:
        summary.append(("10. Referential integrity", status(not failing and len(orphans) == len(fks)),
                        f"{len(fks) - len(failing)}/{len(fks)} FKs without orphans ({fk_valid} proven by "
                        f"PostgreSQL VALIDATE, {len(to_scan)} scanned); constraints {fk_present} present / "
                        f"{fk_valid} validated", True))
    summary.append(("Constraint status", "INFO", f"PKs {n_pk}/{len(pks)}, indexes {n_idx}/{n_idx_expected}, "
                    f"FKs {fk_present}/{len(fks)} ({fk_valid} validated)", False))
    out += ["## 10. Referential integrity", "",
            f"{len(fks)} foreign keys from the official DDL; orphan = non-NULL child value with no parent row.", "",
            "| Foreign key | Child | Parent | Orphan rows | Constraint |", "| --- | --- | --- | ---: | --- |"]
    for t, n, c, _ps, pt, pc in fks:
        state = "-" if n not in cons else ("validated" if cons[n][1] == "true" else "NOT VALID")
        count = "not checked yet" if n not in orphans else f"{orphans[n]:,}"
        out.append(f"| {n} | {t}.{c} | {pt}.{pc} | {count} | {state} |")
    out.append("")

    # Report ----------------------------------------------------------------------------
    gate = all(r.startswith("PASS") for _, r, _, g in summary if g)
    stamp = datetime.now(UTC).isoformat(timespec="seconds")
    head = [f"# Vocabulary validation: `{s}` (`vocab/{args.release}`)", "",
            f"Generated by `scripts/validate_vocabulary.py` at {stamp} UTC (overwritten on every run). "
            "IDs, counts and versions only; no concept names or other licensed content.", "",
            f"- Stage: `{args.stage}`",
            f"- Overall gate ({'checks 1-6, 9' if pre else 'checks 1-6, 9, 10'}): **{status(gate)}**", "",
            "| Check | Result | Detail |", "| --- | --- | --- |"]
    head += [f"| {c} | {r} | {d} |" for c, r, d, _ in summary] + [""]
    report.write_text("\n".join(head + out) + "\n", encoding="utf-8", newline="\n")
    for c, r, d, _ in summary:
        print(f"{r:<6} {c:<26} {d}")
    print(f"\nGate: {status(gate)}. Report -> {report.relative_to(REPO_ROOT).as_posix()}")
    return 0 if gate else 1


if __name__ == "__main__":
    sys.exit(main())
