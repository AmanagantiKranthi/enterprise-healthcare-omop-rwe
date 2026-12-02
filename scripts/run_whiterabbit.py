"""Run an OHDSI WhiteRabbit scan of a staging schema and write a values-free summary to Git evidence.

Usage (repository root, Windows host .venv; Java 8+ on PATH or JAVA_HOME):
    .\\.venv\\Scripts\\python.exe scripts\\run_whiterabbit.py --schema src_mimic

What happens
  1. A WhiteRabbit .ini is written to a temporary folder outside the repository with the database
     credentials from .env, used for the scan, and deleted afterwards (also on failure).
  2. WhiteRabbit (tools/WhiteRabbit_v1.0.0, see config/tools/tools.yaml) scans every table of the schema over
     JDBC: field values on, MIN_CELL_COUNT 5 (values seen fewer than 5 times are not reported), at most
     1,000 distinct values per field, numeric statistics off.
  3. The scan report stays local: mappings/whiterabbit/<schema>/ScanReport.xlsx (git-ignored, because it
     holds data values). Rabbit-in-a-Hat opens this file.
  4. docs/evidence/whiterabbit_<schema>.md gets the run settings and the 'Table Overview' and
     'Field Overview' sheets: names, types, counts and fractions only, never values.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _pg  # noqa: E402

REPO_ROOT = _pg.REPO_ROOT
TOOLS = REPO_ROOT / "config" / "tools" / "tools.yaml"
EVIDENCE_DIR = REPO_ROOT / "docs" / "evidence"


def java_command() -> str:
    home = os.environ.get("JAVA_HOME")
    if home:
        for name in ("java.exe", "java"):
            candidate = Path(home) / "bin" / name
            if candidate.exists():
                return str(candidate)
    found = shutil.which("java")
    if not found:
        raise SystemExit("Java not found: set JAVA_HOME or put java on PATH")
    return found


def summarize(report: Path) -> tuple[list[tuple], list[tuple]]:
    import warnings

    import openpyxl

    warnings.filterwarnings("ignore", message="Workbook contains no default style")
    workbook = openpyxl.load_workbook(report, read_only=True)
    tables = [r for r in workbook["Table Overview"].iter_rows(min_row=2, values_only=True) if r and r[0]]
    fields = [r for r in workbook["Field Overview"].iter_rows(min_row=2, values_only=True) if r and r[0]]
    workbook.close()
    return tables, fields


def as_int(value) -> int:
    return int(float(value or 0))


def num(value, pattern: str = ",.0f") -> str:
    """Format a number; keep WhiteRabbit's text markers as they are (e.g. '<= 109334' when a field has more
    distinct values than MAX_DISTINCT_VALUES, so the exact count is unknown)."""
    try:
        return format(float(value or 0), pattern)
    except (TypeError, ValueError):
        return str(value)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="WhiteRabbit scan of a staging schema.")
    parser.add_argument("--schema", required=True)
    parser.add_argument("--min-cell-count", type=int, default=5)
    parser.add_argument("--max-distinct-values", type=int, default=1000)
    parser.add_argument("--rows-per-table", type=int, default=-1,
                        help="rows sampled per table for value frequencies; -1 = all rows (default, small demo data)")
    parser.add_argument("--summary-only", action="store_true",
                        help="do not scan again; rebuild the evidence summary from the existing scan report")
    args = parser.parse_args(argv)
    schema = _pg.check_identifier(args.schema)
    if args.min_cell_count < 5:
        print("MIN_CELL_COUNT below 5 is not allowed in this project (privacy).", file=sys.stderr)
        return 2

    tool = yaml.safe_load(TOOLS.read_text(encoding="utf-8"))["tools"]["whiterabbit"]
    home = REPO_ROOT / tool["extract_to"]
    if not (home / "repo").is_dir():
        print(f"WhiteRabbit not found in {home} (run scripts/fetch_tools.py --tool whiterabbit)", file=sys.stderr)
        return 2
    env = _pg.read_env()
    missing = [k for k in ("POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB") if not env.get(k)]
    if missing:
        print(f"Missing in .env: {', '.join(missing)}", file=sys.stderr)
        return 2
    host = env.get("POSTGRES_HOST", "localhost")
    port = env.get("POSTGRES_PORT", "5435")

    out_dir = REPO_ROOT / "mappings" / "whiterabbit" / schema
    out_dir.mkdir(parents=True, exist_ok=True)
    report = out_dir / "ScanReport.xlsx"
    if args.summary_only and not report.exists():
        print(f"No scan report at {report}", file=sys.stderr)
        return 2
    if report.exists() and not args.summary_only:
        report.unlink()

    java = java_command()
    java_version = subprocess.run([java, "-version"], capture_output=True, text=True).stderr.splitlines()[0]
    settings = {
        "SCAN_FIELD_VALUES": "yes",
        "MIN_CELL_COUNT": args.min_cell_count,
        "MAX_DISTINCT_VALUES": args.max_distinct_values,
        "ROWS_PER_TABLE": args.rows_per_table,
        "CALCULATE_NUMERIC_STATS": "no",
        "NUMERIC_STATS_SAMPLER_SIZE": 500,
    }
    started = datetime.now(UTC).isoformat(timespec="seconds")
    t0 = time.perf_counter()
    if args.summary_only:
        started = datetime.fromtimestamp(report.stat().st_mtime, UTC).isoformat(timespec="seconds") + " (report)"
    with tempfile.TemporaryDirectory(prefix="whiterabbit_") as tmp:
        if args.summary_only:
            result = subprocess.CompletedProcess([], 0, "", "")
        else:
            result = scan(tmp, schema, out_dir, env, host, port, settings, java, home)
    seconds = time.perf_counter() - t0
    log = (result.stdout + result.stderr).replace(env["POSTGRES_PASSWORD"], "***")
    if result.returncode != 0 or not report.exists():
        print(log[-3000:])
        print(f"FAIL: WhiteRabbit exited with {result.returncode}; no scan report written", file=sys.stderr)
        return 1
    return write_summary(report, schema, env, tool, java_version, settings, started, seconds, args.summary_only)


def scan(tmp, schema, out_dir, env, host, port, settings, java, home) -> subprocess.CompletedProcess:
    """Write the .ini (with the password) into the temporary folder, run WhiteRabbit; the caller deletes the
    folder afterwards."""
    ini = Path(tmp) / f"{schema}.ini"
    lines = [
        f"WORKING_FOLDER = {out_dir}",
        "DATA_TYPE = PostgreSQL",
        f"SERVER_LOCATION = {host}:{port}/{env['POSTGRES_DB']}",
        f"USER_NAME = {env['POSTGRES_USER']}",
        f"PASSWORD = {env['POSTGRES_PASSWORD']}",
        f"DATABASE_NAME = {schema}",
        "DELIMITER = ,",
        "TABLES_TO_SCAN = *",
    ] + [f"{k} = {v}" for k, v in settings.items()]
    ini.write_text("\n".join(lines) + "\n", encoding="utf-8")
    # -Duser.timezone=UTC: pgJDBC sends the JVM time zone to PostgreSQL at connect time. On the project
    # machine Java reports the legacy name "Asia/Calcutta", which the postgres:16 server rejects
    # (FATAL: invalid value for parameter "TimeZone", 2026-12-03). UTC matches the rest of the pipeline.
    command = [java, "-Xmx2g", "-Duser.timezone=UTC", "-classpath", str(home / "repo" / "*"),
               "org.ohdsi.whiterabbit.WhiteRabbitMain", "-ini", str(ini)]
    return subprocess.run(command, capture_output=True, text=True, encoding="utf-8", errors="replace")


def write_summary(report, schema, env, tool, java_version, settings, started, seconds, summary_only) -> int:
    tables, fields = summarize(report)
    rows_total = sum(as_int(t[2]) for t in tables)
    empty_fields = sum(1 for f in fields if float(f[7] or 0) >= 1.0)
    md = [
        f"# WhiteRabbit scan: `{schema}`", "",
        "Generated by `scripts/run_whiterabbit.py` (overwritten on every run). Times are UTC. Structure and "
        "aggregate statistics only. The full scan report holds data values and stays local "
        f"(`mappings/whiterabbit/{schema}/ScanReport.xlsx`, git-ignored).", "",
        "| Item | Value |", "| --- | --- |",
        f"| Started | {started} |",
        f"| Duration | {'(summary rebuilt from the existing report)' if summary_only else f'{seconds:.1f} s'} |",
        f"| Tool | OHDSI WhiteRabbit {tool['version']} (zip sha256 `{tool['sha256'][:16]}...`) |",
        f"| Java | {java_version} |",
        f"| Source | PostgreSQL `{env['POSTGRES_DB']}`, schema `{schema}`, all tables |",
        "| Settings | " + "; ".join(f"{k} {v}" for k, v in settings.items()) + " |",
        f"| Result | {len(tables)} tables, {len(fields)} fields, {rows_total:,} rows; "
        f"{empty_fields} fields completely empty |", "",
        "## Tables", "",
        "| Table | Rows | Rows checked | Fields | Empty fields |", "| --- | ---: | ---: | ---: | ---: |"]
    md += [f"| {t[0]} | {as_int(t[2]):,} | {as_int(t[3]):,} | {as_int(t[4])} | {as_int(t[5])} |" for t in tables]
    md += ["", "## Fields", "",
           "| Table | Field | Type | Max length | Fraction empty | Distinct values | Fraction unique |",
           "| --- | --- | --- | ---: | ---: | ---: | ---: |"]
    md += [f"| {f[0]} | {f[1]} | {f[3]} | {num(f[4])} | {num(f[7], '.3f')} | {num(f[8])} | {num(f[9], '.3f')} |"
           for f in fields]
    md += ["", "`<= N` in Distinct values: the field has more distinct values than MAX_DISTINCT_VALUES, so "
           "WhiteRabbit reports only an upper bound."]
    evidence = EVIDENCE_DIR / f"whiterabbit_{schema}.md"
    evidence.write_text("\n".join(md) + "\n", encoding="utf-8", newline="\n")
    print(f"PASS: {len(tables)} tables, {len(fields)} fields, {rows_total:,} rows "
          + ("(summary rebuilt)" if summary_only else f"scanned in {seconds:.1f}s ({java_version})."))
    print(f"Scan report (local only) -> {report.relative_to(REPO_ROOT).as_posix()}")
    print(f"Summary -> {evidence.relative_to(REPO_ROOT).as_posix()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
