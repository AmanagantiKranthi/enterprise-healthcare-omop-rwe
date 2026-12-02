"""Validate and reconcile a loaded OMOP CDM reference schema against its source files and Week 1 evidence.

Usage (repository root, Windows host .venv - needs only PyYAML, DuckDB and Docker):
    .\\.venv\\Scripts\\python.exe scripts\\validate_reference_cdm.py --schema ref_synthea27nj

Checks
  1. Provenance        source archive SHA-256 still equals the Week 1 manifest; Parquet file count
  2. Row counts        database = Parquet now = Week 1 Parquet count (Week 1 CSV count shown alongside)
  3. Columns and types database columns = official DDL (name, type, NOT NULL) = Parquet columns
  4. Column profiles   per column, database vs Parquet: non-null count; sum/min/max for numbers;
                       epoch sum/min/max for dates and timestamps; bytes, distinct count and an MD5 sum for text.
                       This is a value-level reconciliation and also yields every column's NULL count.
  5. Primary keys      uniqueness and NULLs for every PK in the rendered DDL (works before PKs exist)
  6. Referential integrity  orphan rows for every FK in the rendered DDL (works before FKs exist)
  7. CDM metadata      cdm_source has one row; cdm_version; cdm_version_concept_id; vocabulary_version
  +  Constraint status PKs, indexes and FKs present in the database (FKs: validated or NOT VALID)

Gate: exit code 1 if check 1, 2, 3, 4, 5 or 7 fails. Check 6 is reported but only gates with --strict-ri,
because a third-party reference dataset is documented as it is, not repaired.
Report: docs/evidence/<schema>_validation.md (overwritten on every run). Only aggregates are written.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _pg  # noqa: E402

REPO_ROOT = _pg.REPO_ROOT
CONFIG = REPO_ROOT / "config" / "cdm" / "schemas.yaml"
RENDERED = REPO_ROOT / "sql" / "ddl" / "postgresql" / "rendered"
EVIDENCE = REPO_ROOT / "docs" / "evidence"

TABLE_BLOCK = re.compile(r"CREATE TABLE \w+\.(\w+) \((.*?)\);", re.S)
COLUMN_DEF = re.compile(r'^\s*"?(\w+)"?\s+([A-Za-z]+(?:\(\d+\))?)\s+(NOT NULL|NULL)\s*,?\s*$', re.M)
PK_DEF = re.compile(r"ALTER TABLE \w+\.(\w+)\s+ADD CONSTRAINT (\w+) PRIMARY KEY \(([^)]*)\);")
FK_DEF = re.compile(
    r"ALTER TABLE \w+\.(\w+)\s+ADD CONSTRAINT (\w+) FOREIGN KEY \((\w+)\) REFERENCES (\w+)\.(\w+) \((\w+)\);")
INDEX_DEF = re.compile(r"^CREATE INDEX (\w+)", re.M)

NUMERIC = {"integer", "bigint", "smallint", "numeric", "double precision", "real"}
TEXT = {"character varying", "text", "character"}
NULL = "\\N"


# ---------------------------------------------------------------- helpers

def q(name: str) -> str:
    """Quote an identifier that passed the safety check (needed for columns such as "offset")."""
    return '"' + _pg.check_identifier(name) + '"'


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def ddl_type(text: str) -> tuple[str, int | None]:
    """Official DDL type -> (information_schema data_type, character_maximum_length)."""
    t = text.lower()
    m = re.fullmatch(r"varchar\((\d+)\)", t)
    if m:
        return "character varying", int(m.group(1))
    return {"timestamp": "timestamp without time zone", "float": "double precision"}.get(t, t), None


def same(kind: str, a, b) -> bool:
    a = None if a in (None, NULL) else a
    b = None if b in (None, NULL) else b
    if a is None or b is None:
        return a is None and b is None
    if kind == "num":
        return Decimal(str(a)) == Decimal(str(b))
    return str(a) == str(b)


def status(ok: bool) -> str:
    return "PASS" if ok else "FAIL"


# ---------------------------------------------------------------- database side

def db_catalogue(schema: str) -> dict[str, list[dict]]:
    rows = _pg.query_script(
        "SELECT table_name, column_name, data_type, coalesce(character_maximum_length::text, ''), is_nullable "
        f"FROM information_schema.columns WHERE table_schema = '{schema}' ORDER BY table_name, ordinal_position;")
    tables: dict[str, list[dict]] = {}
    for table, column, data_type, max_len, nullable in rows:
        tables.setdefault(table, []).append({"column": column, "data_type": data_type,
                                             "max_len": int(max_len) if max_len else None,
                                             "not_null": nullable == "NO"})
    return tables


def kind_of(data_type: str) -> str:
    if data_type in NUMERIC:
        return "num"
    if data_type == "date":
        return "date"
    if data_type.startswith("timestamp"):
        return "ts"
    if data_type in TEXT:
        return "text"
    return "other"


def db_profiles(schema: str, catalogue: dict[str, list[dict]]) -> dict[tuple[str, str], list[str]]:
    parts = []
    for table, columns in catalogue.items():
        src = f"{schema}.{q(table)}"
        for col in columns:
            c, k = q(col["column"]), kind_of(col["data_type"])
            label = f"'{table}', '{col['column']}'"
            if k == "num":
                expr = f"count({c})::text, sum({c})::text, min({c})::text, max({c})::text"
            elif k == "date":
                expr = (f"count({c})::text, sum({c} - DATE '1970-01-01')::text, "
                        f"min({c})::text, max({c})::text")
            elif k == "ts":
                expr = (f"count({c})::text, sum((extract(epoch FROM {c}) * 1000000)::bigint)::text, "
                        f"to_char(min({c}), 'YYYY-MM-DD HH24:MI:SS.US'), to_char(max({c}), 'YYYY-MM-DD HH24:MI:SS.US')")
            elif k == "text":
                expr = (f"count({c})::text, sum(octet_length({c}))::text, count(DISTINCT {c})::text, "
                        f"sum(('x' || substr(md5({c}), 1, 15))::bit(60)::bigint)::text")
            else:
                expr = f"count({c})::text, NULL, NULL, NULL"
            parts.append(f"SELECT {label}, {expr} FROM {src}")
    rows = _pg.query_script("\nUNION ALL\n".join(parts) + ";")
    return {(r[0], r[1]): r[2:] for r in rows}


def db_row_counts(schema: str, tables: list[str]) -> dict[str, int]:
    sql = "\nUNION ALL\n".join(f"SELECT '{t}', count(*)::text FROM {schema}.{q(t)}" for t in tables) + ";"
    return {r[0]: int(r[1]) for r in _pg.query_script(sql)}


# ---------------------------------------------------------------- Parquet side

def parquet_columns(con, path: Path) -> list[tuple[str, str]]:
    return [(r[0], r[1]) for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{path.as_posix()}')").fetchall()]


def parquet_profile(con, path: Path, columns: list[dict]) -> tuple[int, dict[str, list]]:
    exprs = ["count(*)"]
    for col in columns:
        c, k = q(col["column"]), kind_of(col["data_type"])
        if k == "num":
            exprs += [f"count({c})", f"sum({c})", f"min({c})", f"max({c})"]
        elif k == "date":
            exprs += [f"count({c})", f"sum(date_diff('day', DATE '1970-01-01', {c}))", f"min({c})", f"max({c})"]
        elif k == "ts":
            exprs += [f"count({c})", f"sum(epoch_us({c}))", f"strftime(min({c}), '%Y-%m-%d %H:%M:%S.%f')",
                      f"strftime(max({c}), '%Y-%m-%d %H:%M:%S.%f')"]
        elif k == "text":
            exprs += [f"count({c})", f"sum(strlen({c}))", f"count(DISTINCT {c})",
                      f"sum(('0x' || substr(md5({c}), 1, 15))::BIGINT)"]
        else:
            exprs += [f"count({c})", "NULL", "NULL", "NULL"]
    row = con.execute(f"SELECT {', '.join(exprs)} FROM read_parquet('{path.as_posix()}')").fetchone()
    profile = {}
    for i, col in enumerate(columns):
        values = row[1 + 4 * i: 5 + 4 * i]
        profile[col["column"]] = [None if v is None else str(v) for v in values]
    return row[0], profile


# ---------------------------------------------------------------- checks

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate a loaded OMOP CDM reference schema.")
    parser.add_argument("--schema", required=True)
    parser.add_argument("--strict-ri", action="store_true", help="fail the run on referential-integrity orphans")
    args = parser.parse_args(argv)

    schema = _pg.check_identifier(args.schema)
    spec = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))["schemas"].get(schema)
    if not spec or "load_from" not in spec:
        print(f"No `load_from` entry for {schema} in config/cdm/schemas.yaml", file=sys.stderr)
        return 2
    lf = spec["load_from"]
    source_dir = REPO_ROOT / lf["path"]
    parquet = {p.stem.lower(): p for p in sorted(source_dir.glob("*.parquet"))}
    ddl_dir = RENDERED / schema
    summary: list[tuple[str, str, str, bool]] = []  # (check, result, detail, gating)
    sections: list[str] = []

    # 1. Provenance -------------------------------------------------------
    manifest = json.loads((REPO_ROOT / lf["week1_manifest"]).read_text(encoding="utf-8"))
    archive = REPO_ROOT / lf["archive"]
    expected = next(f["sha256"] for f in manifest["files"] if f["path"] == archive.name)
    actual = sha256_of(archive)
    rowcounts = json.loads((REPO_ROOT / lf["week1_rowcounts"]).read_text(encoding="utf-8"))
    extracted = rowcounts["unzip"][lf["parquet_container"]]["extracted"]
    ok1 = actual == expected and len(parquet) == extracted
    summary.append(("1. Provenance", status(ok1),
                    f"archive SHA-256 {'matches' if actual == expected else 'DIFFERS FROM'} Week 1 manifest; "
                    f"{len(parquet)} Parquet files (Week 1 extracted {extracted})", True))
    sections += ["## 1. Provenance", "",
                 "| Item | Value |", "| --- | --- |",
                 f"| Archive | `{archive.relative_to(REPO_ROOT).as_posix()}` |",
                 f"| SHA-256 now | `{actual}` |",
                 f"| SHA-256 in Week 1 manifest | `{expected}` |",
                 f"| Parquet files / Week 1 extracted | {len(parquet)} / {extracted} |",
                 f"| Result | {status(ok1)} |", ""]

    # 2. Row counts -------------------------------------------------------
    catalogue = db_catalogue(schema)
    tables = sorted(catalogue)
    db_rows = db_row_counts(schema, tables)
    week1_parquet, week1_csv = {}, {}
    for entry in rowcounts["tables"]:
        stem = Path(entry["file"]).stem.lower()
        if entry["container"] == lf["parquet_container"]:
            week1_parquet[stem] = entry["rows"]
        elif entry["container"] == lf.get("csv_container"):
            week1_csv[stem] = entry["rows"]

    con = duckdb.connect()
    parquet_rows, parquet_prof = {}, {}
    for table in tables:
        if table in parquet:
            parquet_rows[table], parquet_prof[table] = parquet_profile(con, parquet[table], catalogue[table])

    lines = ["## 2. Row counts", "",
             "Database rows must equal the Parquet rows now and the Week 1 Parquet count. "
             "The Week 1 CSV count is a second distribution of the same dataset, shown for comparison.", "",
             "| Table | Week 1 CSV | Week 1 Parquet | Parquet now | Database | Result |",
             "| --- | ---: | ---: | ---: | ---: | --- |"]
    row_fail, csv_diff = 0, []
    for t in tables:
        values = (week1_parquet.get(t), parquet_rows.get(t), db_rows.get(t))
        ok = None not in values and len(set(values)) == 1
        row_fail += not ok
        if week1_csv.get(t) != db_rows.get(t):
            csv_diff.append(t)
        lines.append(f"| {t} | {week1_csv.get(t, '-')} | {week1_parquet.get(t, '-')} | "
                     f"{parquet_rows.get(t, '-')} | {db_rows.get(t, '-')} | {status(ok)} |")
    total = sum(db_rows.values())
    lines += ["", f"Total database rows: {total:,}. Tables where the CSV distribution differs: "
              f"{', '.join(csv_diff) if csv_diff else 'none'}.", ""]
    sections += lines
    summary.append(("2. Row counts", status(row_fail == 0),
                    f"{len(tables) - row_fail}/{len(tables)} tables match; {total:,} rows", True))

    # 3. Columns and types ------------------------------------------------
    ddl_text = (ddl_dir / "01_tables.sql").read_text(encoding="utf-8")
    ddl_cols = {t.lower(): [(c.lower(), ddl_type(ty), nn == "NOT NULL") for c, ty, nn in COLUMN_DEF.findall(body)]
                for t, body in TABLE_BLOCK.findall(ddl_text)}
    issues, n_cols = [], 0
    for t in tables:
        db_cols = [(c["column"], (c["data_type"], c["max_len"]), c["not_null"]) for c in catalogue[t]]
        n_cols += len(db_cols)
        if db_cols != ddl_cols.get(t):
            issues.append(f"{t}: database columns differ from the official DDL")
        pq_cols = {name for name, _ in parquet_columns(con, parquet[t])} if t in parquet else set()
        if pq_cols != {c[0] for c in db_cols}:
            issues.append(f"{t}: Parquet columns {sorted(pq_cols ^ {c[0] for c in db_cols})} differ")
    ok3 = not issues and set(ddl_cols) == set(tables)
    type_mix = {}
    for t in tables:
        if t in parquet:
            pq_types = dict(parquet_columns(con, parquet[t]))
            for c in catalogue[t]:
                key = (pq_types.get(c["column"], "?"),
                       c["data_type"] + (f"({c['max_len']})" if c["max_len"] else ""))
                type_mix[key] = type_mix.get(key, 0) + 1
    sections += ["## 3. Columns and data types", "",
                 f"{n_cols} columns in {len(tables)} tables. Each table's columns (name, order, type, length, "
                 "NOT NULL) were compared with the official OHDSI 5.4 DDL, and its column names with the Parquet file.",
                 "", f"Result: **{status(ok3)}**" + ("" if ok3 else " - " + "; ".join(issues[:10])), "",
                 "Type mapping used by the load (Parquet type -> PostgreSQL type, column count):", "",
                 "| Parquet type | PostgreSQL type | Columns |", "| --- | --- | ---: |"]
    sections += [f"| {a} | {b} | {n} |" for (a, b), n in sorted(type_mix.items())] + [""]
    summary.append(("3. Columns and types", status(ok3),
                    f"{n_cols} columns match the official DDL and the Parquet files" if ok3
                    else f"{len(issues)} issue(s)", True))

    # 4. Column profiles (value reconciliation, NULL counts) ---------------
    db_prof = db_profiles(schema, catalogue)
    mismatches, null_lines, compared = [], [], 0
    for t in tables:
        rows = db_rows[t]
        for c in catalogue[t]:
            col, k = c["column"], kind_of(c["data_type"])
            d, p = db_prof[(t, col)], parquet_prof.get(t, {}).get(col)
            compared += 1
            # profile = [non-null count, a, b, c]; see db_profiles() for what a, b, c hold per kind
            kinds = {"num": ["num"] * 4, "text": ["num"] * 4, "date": ["num", "num", "str", "str"],
                     "ts": ["num", "num", "str", "str"]}.get(k, ["num", "str", "str", "str"])
            if p is None or not all(same(kinds[i], d[i], p[i]) for i in range(4)):
                mismatches.append(f"{t}.{col}")
            if rows:
                nulls = rows - int(d[0])
                null_lines.append(f"| {t} | {col} | {c['data_type']} | {'yes' if c['not_null'] else ''} | "
                                  f"{rows:,} | {nulls:,} | {100 * nulls / rows:.1f}% |")
    ok4 = not mismatches
    sections += ["## 4. Column profiles and NULL counts", "",
                 "Every column was profiled in PostgreSQL and in the Parquet file (DuckDB) and the two compared: "
                 "non-null count; sum, min and max for numbers; sum of days or microseconds since 1970 plus min "
                 "and max for dates and timestamps; total bytes, distinct values and a sum of MD5-derived "
                 "numbers for text. A change to any single value changes at least one of these.", "",
                 f"Result: **{status(ok4)}** - {compared - len(mismatches)}/{compared} columns identical"
                 + ("" if ok4 else f"; differ: {', '.join(mismatches[:15])}"), "",
                 "NULL counts for tables that have rows (empty tables are all-NULL by definition):", "",
                 "| Table | Column | Type | NOT NULL | Rows | NULLs | NULL % |",
                 "| --- | --- | --- | --- | ---: | ---: | ---: |"] + null_lines + [""]
    summary.append(("4. Column profiles", status(ok4),
                    f"{compared - len(mismatches)}/{compared} columns identical (database vs Parquet)", True))

    # 5. Primary keys -----------------------------------------------------
    pk_text = (ddl_dir / "02_primary_keys.sql").read_text(encoding="utf-8")
    pks = [(t.lower(), name.lower(), [c.strip().lower() for c in cols.split(",")])
           for t, name, cols in PK_DEF.findall(pk_text)]
    sql = "\nUNION ALL\n".join(
        f"SELECT '{name}', count(*)::text, count(DISTINCT ({', '.join(q(c) for c in cols)}))::text, "
        f"(count(*) FILTER (WHERE {' OR '.join(q(c) + ' IS NULL' for c in cols)}))::text "
        f"FROM {schema}.{q(t)}" for t, name, cols in pks) + ";"
    pk_rows = {r[0]: r[1:] for r in _pg.query_script(sql)}
    present = {r[0]: r[1] for r in _pg.query_script(
        "SELECT k.conname, k.contype FROM pg_constraint k JOIN pg_namespace n ON n.oid = k.connamespace "
        f"WHERE n.nspname = '{schema}' AND k.contype IN ('p', 'f');")}
    lines = ["## 5. Primary key uniqueness", "",
             "| Table | Key | Rows | Distinct keys | NULL keys | Result | Constraint in database |",
             "| --- | --- | ---: | ---: | ---: | --- | --- |"]
    pk_fail = 0
    for t, name, cols in pks:
        total_rows, distinct, nulls = (int(x) for x in pk_rows[name])
        ok = total_rows == distinct and nulls == 0
        pk_fail += not ok
        lines.append(f"| {t} | {', '.join(cols)} | {total_rows:,} | {distinct:,} | {nulls:,} | {status(ok)} | "
                     f"{'present' if name in present else 'not yet'} |")
    sections += lines + [""]
    summary.append(("5. Primary keys", status(pk_fail == 0),
                    f"{len(pks) - pk_fail}/{len(pks)} keys unique and non-NULL; "
                    f"{sum(1 for _, n, _ in pks if n in present)}/{len(pks)} constraints present", True))

    # 6. Referential integrity ---------------------------------------------
    fk_text = (ddl_dir / "04_foreign_keys.sql").read_text(encoding="utf-8")
    fks = [(t.lower(), name.lower(), col.lower(), ps.lower(), pt.lower(), pc.lower())
           for t, name, col, ps, pt, pc in FK_DEF.findall(fk_text)]
    parts = []
    for t, name, col, ps, pt, pc in fks:
        child, parent, c, p = f"{schema}.{q(t)}", f"{ps}.{q(pt)}", q(col), q(pc)
        orphan = f"x.{c} IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {parent} p WHERE p.{p} = x.{c})"
        parts.append(
            f"SELECT '{name}', (SELECT count({c}) FROM {child})::text, count(*)::text, "
            f"count(DISTINCT x.{c})::text, coalesce((SELECT string_agg(v::text, ',' ORDER BY v) FROM "
            f"(SELECT DISTINCT x.{c} AS v FROM {child} x WHERE {orphan} ORDER BY 1 LIMIT 5) s), '') "
            f"FROM {child} x WHERE {orphan}")
    fk_rows = {r[0]: r[1:] for r in _pg.query_script("\nUNION ALL\n".join(parts) + ";")}
    validated = {r[0]: r[1] == "t" for r in _pg.query_script(
        "SELECT k.conname, k.convalidated FROM pg_constraint k JOIN pg_namespace n ON n.oid = k.connamespace "
        f"WHERE n.nspname = '{schema}' AND k.contype = 'f';")}
    vocabulary_tables = set(yaml.safe_load(CONFIG.read_text(encoding="utf-8"))["vocabulary_tables"])
    failing = []
    for t, name, col, _ps, pt, pc in fks:
        child_rows, orphans, distinct, sample = fk_rows[name]
        if pt not in vocabulary_tables:
            sample = "(not shown: record identifiers)"  # never write person/visit/provider ids to evidence
        if int(orphans):
            failing.append((t, name, col, pt, pc, int(child_rows), int(orphans), int(distinct), sample))
    zero_only = [f for f in failing if f[8] == "0"]
    by_parent: dict[str, int] = {}
    for f in failing:
        by_parent[f"{f[3]}.{f[4]}"] = by_parent.get(f"{f[3]}.{f[4]}", 0) + 1
    fk_present = sum(1 for _, n, *_ in fks if n in validated)
    fk_valid = sum(1 for _, n, *_ in fks if validated.get(n))
    # Cross-check: where FKs exist, PostgreSQL's own VALIDATE result must agree with the orphan query.
    failing_names = {f[1] for f in failing}
    disagree = [n for _, n, *_ in fks if n in validated and validated[n] == (n in failing_names)]
    agreement = ("not applicable (no FKs yet)" if not fk_present else
                 "yes, for all present FKs" if not disagree else f"NO for {', '.join(disagree[:5])}")
    lines = ["## 6. Referential integrity", "",
             f"{len(fks)} foreign keys from the official DDL were checked for orphans "
             "(a non-NULL child value with no parent row).", "",
             f"- Passing: {len(fks) - len(failing)}",
             f"- Failing: {len(failing)} (of which {len(zero_only)} only because concept_id 0 is absent)",
             "- Failing by parent: " + (", ".join(f"{k} {v}" for k, v in sorted(by_parent.items())) or "none"),
             f"- Constraints in database: {fk_present}/{len(fks)} present, {fk_valid} validated",
             f"- PostgreSQL VALIDATE result agrees with this orphan check: {agreement}", "",
             "| Foreign key | Child column | Parent | Child rows | Orphan rows | Distinct orphan values | "
             "Sample orphan values |",
             "| --- | --- | --- | ---: | ---: | ---: | --- |"]
    lines += [f"| {n} | {t}.{c} | {pt}.{pc} | {cr:,} | {o:,} | {d:,} | {s} |"
              for t, n, c, pt, pc, cr, o, d, s in failing]
    sections += lines + [""]
    ri_ok = not failing
    if disagree:  # the two independent methods disagree: that is a validator problem, so it always gates
        summary.append(("6b. RI cross-check", "FAIL", f"VALIDATE disagrees with orphan query for "
                        f"{len(disagree)} FK(s)", True))
    summary.append(("6. Referential integrity", status(ri_ok) + ("" if args.strict_ri else " (report only)"),
                    f"{len(fks) - len(failing)}/{len(fks)} FKs have no orphans; {len(failing)} fail; "
                    f"constraints {fk_present} present / {fk_valid} validated", args.strict_ri))

    # 7. CDM metadata -------------------------------------------------------
    meta = _pg.query_script(
        f"SELECT cdm_source_name, cdm_version, cdm_version_concept_id::text, vocabulary_version, "
        f"source_release_date::text, cdm_release_date::text FROM {schema}.cdm_source;")
    vocab_none = _pg.query_script(
        f"SELECT vocabulary_version FROM {schema}.vocabulary WHERE vocabulary_id = 'None';")
    lines = ["## 7. CDM version metadata", ""]
    if len(meta) == 1:
        name, version, version_cid, vocab_version, src_date, cdm_date = meta[0]
        in_shard = _pg.query_script(
            f"SELECT count(*) FROM {schema}.concept WHERE concept_id = {int(version_cid)};")[0][0] != "0"
        none_version = vocab_none[0][0] if vocab_none else None
        ok7 = version.startswith(str(spec["cdm_version"])) and vocab_version not in (None, "", NULL) \
            and none_version == vocab_version
        lines += ["| Field | Value | Check |", "| --- | --- | --- |",
                  "| cdm_source rows | 1 | PASS |",
                  f"| cdm_source_name | {name} | - |",
                  f"| cdm_version | {version} | {status(version.startswith(str(spec['cdm_version'])))} "
                  f"(configured {spec['cdm_version']}) |",
                  f"| cdm_version_concept_id | {version_cid} | INFO: "
                  f"{'in' if in_shard else 'not in'} this dataset's concept table; to be looked up in the full "
                  "Athena vocabulary (Task 4) |",
                  f"| vocabulary_version | {vocab_version} | {status(none_version == vocab_version)} "
                  "(equals vocabulary 'None' row) |",
                  f"| source_release_date | {src_date} | - |",
                  f"| cdm_release_date | {cdm_date} | - |", ""]
        detail = f"cdm_version {version}; vocabulary_version {vocab_version}; cdm_version_concept_id {version_cid}"
    else:
        ok7 = False
        lines += [f"cdm_source has {len(meta)} rows; exactly 1 expected. **FAIL**", ""]
        detail = f"cdm_source has {len(meta)} rows"
    sections += lines
    summary.append(("7. CDM metadata", status(ok7), detail, True))

    # Constraint status ---------------------------------------------------
    n_idx_expected = len(INDEX_DEF.findall((ddl_dir / "03_indices.sql").read_text(encoding="utf-8")))
    n_idx = int(_pg.query_script(
        f"SELECT count(*) FROM pg_indexes WHERE schemaname = '{schema}' AND indexname NOT LIKE 'xpk%';")[0][0])
    n_pk = sum(1 for _, n, _ in pks if n in present)
    summary.append(("Constraint status", "INFO",
                    f"PKs {n_pk}/{len(pks)}, indexes {n_idx}/{n_idx_expected}, FKs {fk_present}/{len(fks)} "
                    f"({fk_valid} validated)", False))

    # Report ----------------------------------------------------------------
    gate_ok = all(r.startswith("PASS") for _, r, _, g in summary if g)
    stamp = datetime.now(UTC).isoformat(timespec="seconds")
    head = [f"# Validation and reconciliation: `{schema}`", "",
            f"Generated by `scripts/validate_reference_cdm.py` at {stamp} UTC (overwritten on every run). "
            "Aggregates only; no row-level data.", "",
            f"- Dataset: `{lf['source_id']}` - {spec['purpose']}",
            f"- OMOP CDM version (configured): {spec['cdm_version']}",
            f"- Overall gate (checks 1-5, 7{', 6' if args.strict_ri else ''}): **{status(gate_ok)}**", "",
            "| Check | Result | Detail |", "| --- | --- | --- |"]
    head += [f"| {c} | {r} | {d} |" for c, r, d, _ in summary] + [""]
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    report = EVIDENCE / f"{schema}_validation.md"
    report.write_text("\n".join(head + sections) + "\n", encoding="utf-8", newline="\n")

    for c, r, d, _ in summary:
        print(f"{r:<20} {c:<26} {d}")
    print(f"\nGate: {status(gate_ok)}. Report -> {report.relative_to(REPO_ROOT).as_posix()}")
    return 0 if gate_ok else 1


if __name__ == "__main__":
    sys.exit(main())
