"""Load an Athena (OHDSI Standardized Vocabularies) download into the `vocab` schema with server-side COPY.

Usage (repository root, Windows host .venv):
    .\\.venv\\Scripts\\python.exe scripts\\load_vocabulary.py --release athena_v20260829

The bundle is licensed content: it lives in vocab/<release>/ (git-ignored) and is mounted read-only into
the PostgreSQL container at /vocab/<release>/. This script only writes counts and metadata to Git.

Order (docs/runbooks/cdm_ddl_execution_order.md): tables exist -> THIS LOAD -> validate_vocabulary.py ->
primary keys -> indices -> foreign keys -> validate_vocabulary.py again. The load refuses to run while the
schema has foreign keys.

Behaviour
  - Each CSV maps to the OMOP CDM 5.4 table of the same name (config/cdm/schemas.yaml `vocabulary_tables`).
    Files with no 5.4 table (e.g. CDM 5.5 CONCEPT_METADATA) are listed and not loaded.
  - Pre-flight: header columns = table columns; the server sees each file with the same size as the host.
  - Per table, in one transaction: TRUNCATE, COPY (tab-delimited, header, quoting off), ANALYZE.
    Re-running gives the same result.
  - Athena format: tab-delimited, no quoting, dates YYYYMMDD, empty field = NULL. COPY uses FORMAT csv with
    QUOTE E'\\b' (a byte that never occurs) so double quotes inside names are kept as data.
  - Row check: database rows = data lines in the file (counted on the host).
  - Evidence: docs/evidence/vocabulary_load.md (overwritten on every run).
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _pg  # noqa: E402

REPO_ROOT = _pg.REPO_ROOT
CONFIG = REPO_ROOT / "config" / "cdm" / "schemas.yaml"
EVIDENCE = REPO_ROOT / "docs" / "evidence" / "vocabulary_load.md"
SERVER_ROOT = os.environ.get("OMOP_VOCAB_SERVER_DIR", "/vocab")  # mount point inside the container


def data_lines(path: Path) -> int:
    """Number of data rows: newline count minus the header (plus one if the last line has no newline)."""
    count, last = 0, b"\n"
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(8 << 20), b""):
            count += block.count(b"\n")
            last = block[-1:]
    if last != b"\n":
        count += 1
    return count - 1


def table_columns(schema: str) -> dict[str, list[str]]:
    rows = _pg.query_script(
        "SELECT table_name, column_name FROM information_schema.columns "
        f"WHERE table_schema = '{schema}' ORDER BY table_name, ordinal_position;")
    out: dict[str, list[str]] = {}
    for table, column in rows:
        out.setdefault(table, []).append(column)
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load an Athena vocabulary download into PostgreSQL.")
    parser.add_argument("--release", required=True, help="folder name under vocab/, e.g. athena_v20260829")
    parser.add_argument("--schema", default="vocab")
    args = parser.parse_args(argv)

    schema = _pg.check_identifier(args.schema)
    release = args.release
    if not release.replace("_", "").isalnum():
        print(f"Unsafe release folder name: {release!r}", file=sys.stderr)
        return 2
    host_dir = REPO_ROOT / "vocab" / release
    server_dir = f"{SERVER_ROOT}/{release}"
    config = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))
    vocab_tables = config["vocabulary_tables"]
    files = {p.stem.lower(): p for p in sorted(host_dir.glob("*.csv"))}
    if not files:
        print(f"No CSV files in {host_dir}", file=sys.stderr)
        return 2

    started = datetime.now(UTC).isoformat(timespec="seconds")
    t0 = time.perf_counter()
    columns = table_columns(schema)
    problems = []

    # Pre-flight -----------------------------------------------------------
    fk_count = int(_pg.query(
        "SELECT count(*) FROM pg_constraint k JOIN pg_namespace n ON n.oid = k.connamespace "
        f"WHERE n.nspname = '{schema}' AND k.contype = 'f'")[0][0])
    if fk_count:
        problems.append(f"{schema} already has {fk_count} foreign keys (loading is a pre-constraint step)")
    load, not_loaded = [], []
    for stem, path in files.items():
        if stem not in vocab_tables:
            not_loaded.append((path.name, path.stat().st_size, "no OMOP CDM 5.4 table"))
            continue
        if stem not in columns:
            problems.append(f"table {schema}.{stem} does not exist (run apply_cdm_ddl.py --step tables)")
            continue
        with path.open("r", encoding="utf-8", newline="") as handle:
            header = handle.readline().rstrip("\r\n").split("\t")
        header = [_pg.check_identifier(h.strip().lower()) for h in header]
        if set(header) != set(columns[stem]):
            problems.append(f"{path.name}: header {header} != table columns {columns[stem]}")
            continue
        load.append((stem, path, header))
    empty_tables = sorted(set(vocab_tables) - set(files))

    sizes = {}
    if load:
        sql = "\nUNION ALL\n".join(
            f"SELECT '{stem}', (pg_stat_file('{server_dir}/{path.name}', true)).size::text"
            for stem, path, _ in load) + ";"
        sizes = {r[0]: r[1] for r in _pg.query_script(sql)}
    for stem, path, _ in load:
        host_size = path.stat().st_size
        if sizes.get(stem) in (None, "", "\\N"):  # query_script returns NULL as \N
            problems.append(f"{path.name}: not visible to the server at {server_dir} (is vocab/ mounted?)")
        elif int(sizes[stem]) != host_size:
            problems.append(f"{path.name}: server sees {sizes[stem]} bytes, host has {host_size}")

    if problems:
        for p in problems:
            print(f"PRE-FLIGHT FAIL  {p}")
        return 1
    print(f"Pre-flight: PASS ({len(load)} files to load, {len(not_loaded)} not loaded, "
          f"{len(empty_tables)} table(s) with no file)")
    settings = _pg.query("SELECT current_setting('shared_buffers'), current_setting('maintenance_work_mem'), "
                         "current_setting('max_wal_size')")[0]
    print(f"Server: shared_buffers {settings[0]}, maintenance_work_mem {settings[1]}, max_wal_size {settings[2]}")

    # Load, smallest file first ------------------------------------------
    results = []
    for stem, path, header in sorted(load, key=lambda item: item[1].stat().st_size):
        expected = data_lines(path)
        t_table = time.perf_counter()
        sql = (
            f"TRUNCATE TABLE {schema}.{stem};\n"
            f"COPY {schema}.{stem} ({', '.join(header)}) FROM '{server_dir}/{path.name}' "
            "WITH (FORMAT csv, DELIMITER E'\\t', HEADER true, QUOTE E'\\b', NULL '', ENCODING 'UTF8');\n"
            f"ANALYZE {schema}.{stem};\n")
        result = _pg.run_sql(sql)
        if result.returncode != 0:
            error = (result.stderr or result.stdout).strip().splitlines()
            print(f"FAIL  {stem:<22} " + " | ".join(error[-3:]))
            results.append({"table": stem, "file": path.name, "bytes": path.stat().st_size,
                            "lines": expected, "rows": None, "seconds": time.perf_counter() - t_table})
            break
        rows = int(_pg.query(f"SELECT count(*) FROM {schema}.{stem}")[0][0])
        seconds = time.perf_counter() - t_table
        status = "PASS" if rows == expected else "FAIL"
        print(f"{status}  {stem:<22} file lines {expected:>12,}  database {rows:>12,}  {seconds:8.1f}s")
        results.append({"table": stem, "file": path.name, "bytes": path.stat().st_size,
                        "lines": expected, "rows": rows, "seconds": seconds})

    seconds = time.perf_counter() - t0
    ok = len(results) == len(load) and all(r["rows"] == r["lines"] for r in results)
    release_row = _pg.query(f"SELECT vocabulary_version FROM {schema}.vocabulary WHERE vocabulary_id = 'None'")
    release_version = release_row[0][0] if release_row else "-"

    lines = [
        f"# Vocabulary load: `{schema}` from `vocab/{release}`",
        "",
        "Generated by `scripts/load_vocabulary.py` (overwritten on every run). Times are UTC. Counts only; "
        "the vocabulary files are licensed and never committed.",
        "",
        "| Item | Value |",
        "| --- | --- |",
        f"| Status | **{'PASS' if ok else 'FAIL'}** |",
        f"| Started | {started} |",
        f"| Duration | {seconds / 60:.1f} min |",
        f"| Release (vocabulary `None`) | {release_version} |",
        f"| Server path | `{server_dir}` (read-only bind mount) |",
        "| Method | per table, one transaction: TRUNCATE, COPY (FORMAT csv, tab, HEADER, QUOTE E'\\b', "
        "NULL '', UTF8), ANALYZE |",
        "",
        "| Table | File | Bytes | Data lines | Database rows | Match | Seconds |",
        "| --- | --- | ---: | ---: | ---: | --- | ---: |",
    ]
    for r in results:
        rows = "-" if r["rows"] is None else f"{r['rows']:,}"
        lines.append(f"| {r['table']} | {r['file']} | {r['bytes']:,} | {r['lines']:,} | {rows} | "
                     f"{'PASS' if r['rows'] == r['lines'] else 'FAIL'} | {r['seconds']:.1f} |")
    lines += ["", "Not loaded:", ""]
    lines += [f"- `{name}` ({size:,} bytes): {why}" for name, size, why in not_loaded]
    lines += [f"- table `{t}`: no file in the bundle; stays empty" for t in empty_tables]
    EVIDENCE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")

    total = sum(r["rows"] or 0 for r in results)
    print(f"\n{'PASS' if ok else 'FAIL'}: {len(results)}/{len(load)} tables, {total:,} rows in "
          f"{seconds / 60:.1f} min. Release {release_version}. Evidence -> "
          f"{EVIDENCE.relative_to(REPO_ROOT).as_posix()}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
