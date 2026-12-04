"""Apply the rendered OMOP CDM DDL to the project PostgreSQL, one step at a time.

Steps follow the approved bulk-load order (docs/runbooks/cdm_ddl_execution_order.md):
    schemas -> tables -> (load data) -> [check PK uniqueness] -> primary_keys -> indices
            -> foreign_keys -> [referential integrity validation]

Every step is idempotent:
  - all objects of the step already exist  -> skipped
  - none exist                              -> the step's SQL runs in ONE transaction
  - some exist                              -> stop with an error (unknown partial state)

Foreign keys follow the schema's `foreign_key_policy` in config/cdm/schemas.yaml:
  - strict (default)          -> the official FK script runs as-is; any orphan row fails the whole step
  - not_valid_then_validate   -> every FK is created NOT VALID (enforced for new writes, existing rows
                                 not checked), then each FK is VALIDATEd on its own; FKs with orphans
                                 stay NOT VALID. Used only for third-party reference datasets.

--drop removes the step's objects that the rendered file names (primary_keys, indices, foreign_keys), in ONE
transaction per schema; the drop of nothing is skipped. It exists for a vocabulary refresh
(docs/runbooks/cdm_ddl_execution_order.md, "Vocabulary refresh"): the CDM schemas' foreign keys to `vocab` and the
vocabulary's own constraints come off, the new release is loaded and validated, and the normal steps put every
constraint back (strict, so every concept ID in the CDM must exist in the new release).

Each run appends to docs/evidence/cdm_ddl_execution_log.md.

Usage (repository root):
    .\\.venv\\Scripts\\python.exe scripts\\apply_cdm_ddl.py --step schemas
    .\\.venv\\Scripts\\python.exe scripts\\apply_cdm_ddl.py --step tables
    .\\.venv\\Scripts\\python.exe scripts\\apply_cdm_ddl.py --step tables --schema ref_synthea27nj
    .\\.venv\\Scripts\\python.exe scripts\\apply_cdm_ddl.py --step foreign_keys --schema cdm_mimic --drop
"""

from __future__ import annotations

import argparse
import re
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _pg  # noqa: E402

REPO_ROOT = _pg.REPO_ROOT
CONFIG = REPO_ROOT / "config" / "cdm" / "schemas.yaml"
RENDERED = REPO_ROOT / "sql" / "ddl" / "postgresql" / "rendered"
LOG = REPO_ROOT / "docs" / "evidence" / "cdm_ddl_execution_log.md"

STEP_FILES = {
    "tables": "01_tables.sql",
    "primary_keys": "02_primary_keys.sql",
    "indices": "03_indices.sql",
    "foreign_keys": "04_foreign_keys.sql",
}
NAME_PATTERNS = {
    "tables": re.compile(r"^CREATE TABLE \w+\.(\w+)", re.M),
    "primary_keys": re.compile(r"ADD CONSTRAINT (\w+) PRIMARY KEY", re.M),
    "indices": re.compile(r"^CREATE INDEX (\w+)", re.M),
    "foreign_keys": re.compile(r"ADD CONSTRAINT (\w+) FOREIGN KEY", re.M),
}


def existing_names(step: str, schema: str) -> set[str]:
    s = _pg.check_identifier(schema)
    sql = {
        "tables": f"SELECT table_name FROM information_schema.tables WHERE table_schema = '{s}'",
        "primary_keys": (
            "SELECT k.conname FROM pg_constraint k JOIN pg_namespace n ON n.oid = k.connamespace "
            f"WHERE n.nspname = '{s}' AND k.contype = 'p'"
        ),
        "indices": f"SELECT indexname FROM pg_indexes WHERE schemaname = '{s}'",
        "foreign_keys": (
            "SELECT k.conname FROM pg_constraint k JOIN pg_namespace n ON n.oid = k.connamespace "
            f"WHERE n.nspname = '{s}' AND k.contype = 'f'"
        ),
    }[step]
    return {row[0].lower() for row in _pg.query(sql)}


def log(step: str, schema: str, action: str, statements: int, seconds: float, detail: str) -> None:
    LOG.parent.mkdir(parents=True, exist_ok=True)
    if not LOG.exists():
        LOG.write_text(
            "# OMOP CDM DDL execution log\n\nAppended by `scripts/apply_cdm_ddl.py`. Times are UTC.\n\n"
            "| Time (UTC) | Step | Schema | Action | Statements | Seconds | Detail |\n"
            "| --- | --- | --- | --- | --- | --- | --- |\n",
            encoding="utf-8",
            newline="\n",
        )
    stamp = datetime.now(UTC).isoformat(timespec="seconds")
    detail = detail.replace("|", "/").replace("\n", " ")[:300]
    with LOG.open("a", encoding="utf-8", newline="\n") as handle:
        handle.write(f"| {stamp} | {step} | {schema} | {action} | {statements} | {seconds:.2f} | {detail} |\n")


NOT_VALID = "not_valid_then_validate"
FK_END = re.compile(r"(REFERENCES \w+\.\w+ \(\w+\));")


def validate_foreign_keys(schema: str) -> tuple[int, int]:
    """VALIDATE every NOT VALID FK of the schema, each on its own; return (validated, total) after."""
    s = _pg.check_identifier(schema)
    _pg.query_script(f"""
DO $$
DECLARE r record;
BEGIN
  FOR r IN SELECT k.conname, k.conrelid::regclass::text AS tbl
           FROM pg_constraint k JOIN pg_namespace n ON n.oid = k.connamespace
           WHERE n.nspname = '{s}' AND k.contype = 'f' AND NOT k.convalidated ORDER BY k.conname LOOP
    BEGIN
      EXECUTE format('ALTER TABLE %s VALIDATE CONSTRAINT %I', r.tbl, r.conname);
    EXCEPTION WHEN foreign_key_violation THEN
      NULL;  -- orphans in the data: this FK stays NOT VALID
    END;
  END LOOP;
END $$;""")
    total, validated = _pg.query(
        "SELECT count(*), count(*) FILTER (WHERE k.convalidated) FROM pg_constraint k "
        f"JOIN pg_namespace n ON n.oid = k.connamespace WHERE n.nspname = '{s}' AND k.contype = 'f'")[0]
    return int(validated), int(total)


def run_step(step: str, schema: str, fk_policy: str = "strict") -> bool:
    path = RENDERED / schema / STEP_FILES[step]
    text = path.read_text(encoding="utf-8")
    not_valid = step == "foreign_keys" and fk_policy == NOT_VALID
    expected = {n.lower() for n in NAME_PATTERNS[step].findall(text)}
    statements = len(re.findall(r";\s*$", text, re.M))

    have = existing_names(step, schema) & expected if step != "tables" else existing_names(step, schema)
    if step == "tables" and have and have != expected:
        extra = sorted(have - expected)[:5]
        missing = sorted(expected - have)[:5]
        msg = f"partial state: missing={missing} unexpected={extra}"
        print(f"FAIL     {step:<13} {schema:<16} {msg}")
        log(step, schema, "FAILED", statements, 0, msg)
        return False
    if have == expected:
        print(f"SKIPPED  {step:<13} {schema:<16} all {len(expected)} objects already exist")
        log(step, schema, "skipped", statements, 0, f"all {len(expected)} objects exist")
        if not_valid:
            report_validation(schema)
        return True
    if have:
        msg = f"partial state: {len(have)} of {len(expected)} objects exist"
        print(f"FAIL     {step:<13} {schema:<16} {msg}")
        log(step, schema, "FAILED", statements, 0, msg)
        return False

    start = time.perf_counter()
    if not_valid:
        sql, count = FK_END.subn(r"\1 NOT VALID;", text)
        if count != len(expected):
            print(f"FAIL     {step:<13} {schema:<16} NOT VALID rewrite matched {count} of {len(expected)}")
            return False
        result = _pg.run_sql(sql)
    else:
        result = _pg.run_file(path)
    seconds = time.perf_counter() - start
    if result.returncode != 0:
        error = (result.stderr or result.stdout).strip().splitlines()[-1:] or ["unknown error"]
        # PostgreSQL DETAIL lines carry key values, e.g. Key (person_id)=(123); keep them out of logs
        error = [re.sub(r"=\([^)]*\)", "=(value not logged)", error[0])]
        print(f"FAIL     {step:<13} {schema:<16} {error[0]}")
        log(step, schema, "FAILED (rolled back)", statements, seconds, error[0])
        return False
    after = existing_names(step, schema) & expected
    ok = after == expected
    status = "OK" if ok else "FAIL"
    print(f"{status:<8} {step:<13} {schema:<16} {len(after)}/{len(expected)} objects, "
          f"{statements} statements, {seconds:.2f}s")
    log(step, schema, "ran" if ok else "FAILED (verification)", statements, seconds,
        f"{len(after)}/{len(expected)} objects present" + (" (created NOT VALID)" if not_valid else ""))
    if ok and not_valid:
        report_validation(schema)
    return ok


def drop_step(step: str, schema: str) -> bool:
    """Drop the step's objects named in the rendered file that exist, in one transaction (vocabulary refresh)."""
    s = _pg.check_identifier(schema)
    text = (RENDERED / schema / STEP_FILES[step]).read_text(encoding="utf-8")
    expected = {n.lower() for n in NAME_PATTERNS[step].findall(text)}
    present = sorted(existing_names(step, schema) & expected)
    if not present:
        print(f"SKIPPED  drop {step:<8} {schema:<16} none of {len(expected)} objects exist")
        log(f"drop_{step}", schema, "skipped", 0, 0, f"none of {len(expected)} objects exist")
        return True
    if step == "indices":
        statements = [f"DROP INDEX {s}.{name};" for name in present]
    else:
        kind = "p" if step == "primary_keys" else "f"
        names = ", ".join(f"'{_pg.check_identifier(n)}'" for n in present)
        owners = _pg.query(
            "SELECT k.conname, k.conrelid::regclass::text FROM pg_constraint k "
            f"JOIN pg_namespace n ON n.oid = k.connamespace WHERE n.nspname = '{s}' AND k.contype = '{kind}' "
            f"AND lower(k.conname) IN ({names}) ORDER BY k.conname")
        statements = [f"ALTER TABLE {table} DROP CONSTRAINT {name};" for name, table in owners]
    start = time.perf_counter()
    result = _pg.run_sql("\n".join(statements) + "\n")
    seconds = time.perf_counter() - start
    left = existing_names(step, schema) & expected
    ok = result.returncode == 0 and not left
    detail = (f"{len(statements)} dropped" if ok
              else f"{len(left)} of {len(expected)} still present; " + (result.stderr or "").strip()[-200:])
    print(f"{'OK' if ok else 'FAIL':<8} drop {step:<8} {schema:<16} {detail}, {seconds:.2f}s")
    log(f"drop_{step}", schema, "ran" if ok else "FAILED (rolled back)", len(statements), seconds, detail)
    return ok


def report_validation(schema: str) -> None:
    start = time.perf_counter()
    validated, total = validate_foreign_keys(schema)
    seconds = time.perf_counter() - start
    detail = f"{validated}/{total} validated; {total - validated} left NOT VALID (orphans in source data)"
    print(f"{'INFO':<8} {'validate_fks':<13} {schema:<16} {detail}, {seconds:.2f}s")
    log("validate_fks", schema, "ran", total, seconds, detail)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Apply rendered OMOP CDM DDL.")
    parser.add_argument("--step", required=True, choices=["schemas", *STEP_FILES])
    parser.add_argument("--schema", nargs="+", help="limit to these schemas (default: all with tables)")
    parser.add_argument("--drop", action="store_true",
                        help="drop the step's objects (primary_keys, indices, foreign_keys) for a vocabulary refresh")
    args = parser.parse_args(argv)
    if args.drop and args.step not in ("primary_keys", "indices", "foreign_keys"):
        print("--drop applies to primary_keys, indices and foreign_keys only", file=sys.stderr)
        return 2

    config = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))["schemas"]

    if args.step == "schemas":
        start = time.perf_counter()
        result = _pg.run_file(RENDERED / "000_create_schemas.sql")
        seconds = time.perf_counter() - start
        present = {r[0] for r in _pg.query("SELECT nspname FROM pg_namespace")}
        missing = sorted(set(config) - present)
        ok = result.returncode == 0 and not missing
        print(f"{'OK' if ok else 'FAIL':<8} schemas       {len(config) - len(missing)}/{len(config)} schemas present, "
              f"{seconds:.2f}s")
        if result.returncode != 0:
            print(result.stderr.strip())
        log("schemas", "all", "ran" if ok else "FAILED", len(config) * 2, seconds,
            f"missing={missing}" if missing else f"{len(config)} schemas present")
        return 0 if ok else 1

    targets = args.schema or [name for name, spec in config.items() if spec["table_set"] != "none"]
    unknown = [t for t in targets if t not in config or config[t]["table_set"] == "none"]
    if unknown:
        print(f"No DDL for schema(s): {', '.join(unknown)}", file=sys.stderr)
        return 2
    if args.drop and not args.schema:
        print("--drop needs --schema (name the schemas explicitly)", file=sys.stderr)
        return 2
    results = [drop_step(args.step, schema) if args.drop else
               run_step(args.step, schema, config[schema].get("foreign_key_policy", "strict")) for schema in targets]
    print(f"\nDone: {sum(results)} ok, {len(results) - sum(results)} failed. Log -> {LOG.relative_to(REPO_ROOT)}")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
