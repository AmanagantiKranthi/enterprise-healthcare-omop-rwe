"""Apply the rendered OMOP CDM DDL to the project PostgreSQL, one step at a time.

Steps follow the approved bulk-load order (docs/runbooks/cdm_ddl_execution_order.md):
    schemas -> tables -> (load data) -> [check PK uniqueness] -> primary_keys -> indices
            -> foreign_keys -> [referential integrity validation]

Every step is idempotent:
  - all objects of the step already exist  -> skipped
  - none exist                              -> the step's SQL runs in ONE transaction
  - some exist                              -> stop with an error (unknown partial state)

Each run appends to docs/evidence/cdm_ddl_execution_log.md.

Usage (repository root):
    .\\.venv\\Scripts\\python.exe scripts\\apply_cdm_ddl.py --step schemas
    .\\.venv\\Scripts\\python.exe scripts\\apply_cdm_ddl.py --step tables
    .\\.venv\\Scripts\\python.exe scripts\\apply_cdm_ddl.py --step tables --schema ref_synthea27nj
"""

from __future__ import annotations

import argparse
import re
import sys
import time
from datetime import datetime, timezone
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
        )
    stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    detail = detail.replace("|", "/").replace("\n", " ")[:300]
    with LOG.open("a", encoding="utf-8") as handle:
        handle.write(f"| {stamp} | {step} | {schema} | {action} | {statements} | {seconds:.2f} | {detail} |\n")


def run_step(step: str, schema: str) -> bool:
    path = RENDERED / schema / STEP_FILES[step]
    text = path.read_text(encoding="utf-8")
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
        return True
    if have:
        msg = f"partial state: {len(have)} of {len(expected)} objects exist"
        print(f"FAIL     {step:<13} {schema:<16} {msg}")
        log(step, schema, "FAILED", statements, 0, msg)
        return False

    start = time.perf_counter()
    result = _pg.run_file(path)
    seconds = time.perf_counter() - start
    if result.returncode != 0:
        error = (result.stderr or result.stdout).strip().splitlines()[-1:] or ["unknown error"]
        print(f"FAIL     {step:<13} {schema:<16} {error[0]}")
        log(step, schema, "FAILED (rolled back)", statements, seconds, error[0])
        return False
    after = existing_names(step, schema) & expected
    ok = after == expected
    status = "OK" if ok else "FAIL"
    print(f"{status:<8} {step:<13} {schema:<16} {len(after)}/{len(expected)} objects, {statements} statements, {seconds:.2f}s")
    log(step, schema, "ran" if ok else "FAILED (verification)", statements, seconds,
        f"{len(after)}/{len(expected)} objects present")
    return ok


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Apply rendered OMOP CDM DDL.")
    parser.add_argument("--step", required=True, choices=["schemas", *STEP_FILES])
    parser.add_argument("--schema", nargs="+", help="limit to these schemas (default: all with tables)")
    args = parser.parse_args(argv)

    config = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))["schemas"]

    if args.step == "schemas":
        start = time.perf_counter()
        result = _pg.run_file(RENDERED / "000_create_schemas.sql")
        seconds = time.perf_counter() - start
        present = {r[0] for r in _pg.query("SELECT nspname FROM pg_namespace")}
        missing = sorted(set(config) - present)
        ok = result.returncode == 0 and not missing
        print(f"{'OK' if ok else 'FAIL':<8} schemas       {len(config) - len(missing)}/{len(config)} schemas present, {seconds:.2f}s")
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
    results = [run_step(args.step, schema) for schema in targets]
    print(f"\nDone: {sum(results)} ok, {len(results) - sum(results)} failed. Log -> {LOG.relative_to(REPO_ROOT)}")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
