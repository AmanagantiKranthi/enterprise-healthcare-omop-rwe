"""Gold warehouse on Amazon Redshift Serverless (ADR-008 AW-10): load the vocabulary and the CDM, build the T2DM mart,
and reconcile each step with the local PostgreSQL build.

Commands (repository root, the deployer's AWS CLI profile, the local PostgreSQL container running):
    .\\.venv\\Scripts\\python.exe scripts\\aws_redshift.py vocab --release athena_v20260829_onc
        CONCEPT, CONCEPT_ANCESTOR and VOCABULARY of the Athena bundle (vocab/<release>/, licensed, git-ignored):
        split into gzip parts under build/redshift/, uploaded to the cdm bucket with SHA-256 checks, loaded with
        COPY through a manifest; Redshift rows must equal the data lines of each file
    .\\.venv\\Scripts\\python.exe scripts\\aws_redshift.py cdm --schema cdm_mimic
        every table the Glue build published (its _current.json pointer), COPY ... FORMAT AS PARQUET through a
        manifest; Redshift rows must equal the local PostgreSQL rows
    .\\.venv\\Scripts\\python.exe scripts\\aws_redshift.py gold --source MIMIC
        the T2DM cohort (sql/cohorts/t2dm_check.sql) into <results>.cohort, then the mart
        (sql/gold/rwe_t2dm_redshift.sql); both compared with the local PostgreSQL tables column by column
    .\\.venv\\Scripts\\python.exe scripts\\aws_redshift.py usage
        RPU-seconds charged per day (SYS_SERVERLESS_USAGE) and their cost

Tables come from the vendored official OHDSI Redshift DDL (sql/ddl/redshift/5.4/, only the schema name substituted)
with its primary keys (informational in Redshift). A load replaces a table inside one transaction, so a failed load
leaves the previous table in place. The CDM Parquet stores the PostgreSQL DDL's NUMERIC columns as decimal(38,10),
while the Redshift DDL declares them FLOAT; tables with such columns are copied into a temporary staging table with
NUMERIC(38,10) columns first and inserted from there (the cast is Redshift's). Queries go through the Redshift Data
API with the admin secret that Redshift keeps in Secrets Manager: no password passes through this script.

Evidence (counts and comparison results only; patient counts 1-4 shown as <5): docs/evidence/aws/redshift_*.md.
"""

from __future__ import annotations

import argparse
import gzip
import json
import math
import re
import sys
import time
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _pg  # noqa: E402
from aws_glue import PREFIX, aws, bucket, now, put_checked  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[1]
DDL_DIR = REPO_ROOT / "sql" / "ddl" / "redshift" / "5.4"
GOLD_SQL = REPO_ROOT / "sql" / "gold" / "rwe_t2dm_redshift.sql"
EVIDENCE = REPO_ROOT / "docs" / "evidence" / "aws"
BUILD = REPO_ROOT / "build" / "redshift"
DATABASE = "omop"
WORKGROUP = PREFIX
USD_PER_RPU_HOUR = 0.4275  # Redshift Serverless, ap-south-1 (docs/evidence/aws_prices_ap_south_1.md)
PLACEHOLDER = "@cdmDatabaseSchema"
VOCAB_FILES = {"vocabulary": "VOCABULARY.csv", "concept": "CONCEPT.csv", "concept_ancestor": "CONCEPT_ANCESTOR.csv"}
PART_LINES = 5_000_000
SMALL = 5
CREATE = re.compile(r"CREATE TABLE @cdmDatabaseSchema\.(\w+)\b.*?;", re.S)
PRIMARY_KEY = re.compile(r"^ALTER TABLE @cdmDatabaseSchema\.(\w+) ADD CONSTRAINT \w+ PRIMARY KEY .*?;\s*$", re.M)
COLUMN = re.compile(r"^\s*\"?(\w+)\"?\s+(\w+)(?:\((\w+)\))?", re.M)
PARAM = re.compile(r"@(\w+)")
WAITING = {"SUBMITTED", "PICKED", "STARTED"}

# the mart's columns and how each is compared (sql/gold/rwe_t2dm.sql and rwe_t2dm_redshift.sql)
MART_COLUMNS = {
    "index_date": "date", "cohort_end_date": "date", "followup_days": "int", "gender_concept_id": "int",
    "age_at_index": "int", "index_visit_occurrence_id": "int", "index_visit_concept_id": "int",
    "index_visit_days": "int", "admissions_after_index": "int", "days_to_next_admission": "int",
    "died_in_followup": "bool", "hba1c_tests_total": "int", "hba1c_tests_followup": "int",
    "hba1c_tested_index_90d": "bool", "hba1c_index_pct": "float", "hba1c_last_pct": "float",
    "hba1c_any_ge_7_pct": "bool", "rx_a10_any": "bool", "rx_a10_index_visit": "bool", "rx_insulin": "bool",
    "rx_biguanide": "bool", "rx_sulfonylurea": "bool", "rx_dpp4": "bool", "rx_glp1": "bool", "rx_sglt2": "bool",
    "rx_a10_other": "bool",
}
COHORT_COLUMNS = {"cohort_start_date": "date", "cohort_end_date": "date"}


class RedshiftError(RuntimeError):
    """A Data API statement failed or was aborted."""


# ---------------------------------------------------------------- pure helpers (unit-tested)

def official_tables(text: str) -> dict[str, str]:
    """table -> its CREATE TABLE statement from the official DDL file (placeholder schema kept)."""
    found = {m.group(1).lower(): m.group(0) for m in CREATE.finditer(text)}
    if len(found) != text.count("CREATE TABLE"):
        raise ValueError(f"parsed {len(found)} of {text.count('CREATE TABLE')} CREATE TABLE statements")
    return found


def official_primary_keys(text: str) -> dict[str, str]:
    """table -> its ALTER TABLE ... PRIMARY KEY statement from the official primary-key file."""
    return {m.group(1).lower(): m.group(0).strip() for m in PRIMARY_KEY.finditer(text)}


def column_block(statement: str) -> str:
    """The text between the outer parentheses of a CREATE TABLE statement."""
    start = statement.index("(")
    depth = 0
    for i in range(start, len(statement)):
        depth += {"(": 1, ")": -1}.get(statement[i], 0)
        if depth == 0:
            return statement[start + 1:i]
    raise ValueError("unbalanced parentheses")


def columns(statement: str) -> list[tuple[str, str, int | None]]:
    """(name, type, varchar length or None) in DDL order; varchar(MAX) has no length limit here."""
    found = []
    for name, sql_type, size in COLUMN.findall(column_block(statement)):
        length = int(size) if sql_type.lower() == "varchar" and size.isdigit() else None
        found.append((name.lower(), sql_type.lower(), length))
    return found


def for_schema(statement: str, schema: str) -> str:
    _pg.check_identifier(schema)
    return statement.replace(PLACEHOLDER, schema)


def stage_ddl(statement: str, name: str) -> str | None:
    """A temporary table matching the Parquet types (FLOAT -> NUMERIC(38,10)), or None if no FLOAT column."""
    block = column_block(statement)
    if not re.search(r"\bfloat\b", block, re.I):
        return None
    staged = re.sub(r"\bfloat\b", "NUMERIC(38,10)", block, flags=re.I)
    return f"CREATE TEMPORARY TABLE {name} ({staged})"


def split_sql(text: str) -> list[str]:
    """Statements of a SQL script: split at semicolons outside string literals; -- comments removed."""
    statements, current, i, quoted = [], [], 0, False
    while i < len(text):
        ch = text[i]
        if quoted:
            current.append(ch)
            if ch == "'":
                quoted = False
        elif ch == "'":
            quoted = True
            current.append(ch)
        elif text.startswith("--", i):
            while i < len(text) and text[i] != "\n":
                i += 1
            continue
        elif ch == ";":
            statements.append("".join(current).strip())
            current = []
        else:
            current.append(ch)
        i += 1
    statements.append("".join(current).strip())
    return [s for s in statements if s]


def render(text: str, params: dict[str, str]) -> str:
    """Replace @name parameters; an unknown parameter is an error, so a typo cannot reach the database."""
    def value(match: re.Match[str]) -> str:
        if match.group(1) not in params:
            raise KeyError(f"no value for parameter @{match.group(1)}")
        return params[match.group(1)]
    return PARAM.sub(value, text)


def text_manifest(urls: list[str]) -> str:
    return json.dumps({"entries": [{"url": u, "mandatory": True} for u in urls]}, indent=1) + "\n"


def parquet_manifest(files: list[tuple[str, int]]) -> str:
    """COPY from Parquet through a manifest needs each file's content length."""
    return json.dumps({"entries": [{"url": u, "mandatory": True, "meta": {"content_length": n}}
                                   for u, n in files]}, indent=1) + "\n"


def write_parts(source: Path, out_dir: Path, part_lines: int = PART_LINES) -> list[tuple[Path, int]]:
    """Split a tab-delimited Athena file into gzip parts of part_lines data lines, each starting with the header
    (COPY IGNOREHEADER skips the first line of every file). gzip with mtime 0: the same input gives the same bytes,
    so a second upload is skipped. Returns (part, data lines)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("part-*.tsv.gz"):
        old.unlink()
    parts: list[tuple[Path, int]] = []
    with source.open("rb") as src:
        header = src.readline()
        if header.endswith(b"\r\n"):
            raise ValueError(f"{source.name}: CRLF line ends; COPY expects LF")
        buffer: list[bytes] = []
        count = 0

        def flush(final: bool = False) -> None:
            nonlocal buffer, count
            if count == 0 or (not final and count < part_lines):
                return
            path = out_dir / f"part-{len(parts):05d}.tsv.gz"
            with path.open("wb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=6,
                                                       mtime=0) as gz:
                gz.write(header)
                gz.write(b"".join(buffer))
            parts.append((path, count))
            buffer, count = [], 0

        for line in src:
            buffer.append(line if line.endswith(b"\n") else line + b"\n")
            count += 1
            flush()
        flush(final=True)
    if not parts:
        raise ValueError(f"{source.name}: no data lines")
    return parts


def aggregate_sql(engine: str, table: str, where: str, key: str, cols: dict[str, str]) -> str:
    """One row of order-independent aggregates for a column-by-column comparison of two copies of a table:
    rows, distinct keys, sum of keys and, per column, non-null count, sum and sum of key x value (the last one
    catches a value moved to another row). Dates count as days since 1970-01-01, booleans as 0/1."""
    exprs = ["count(*)", f"count(DISTINCT {key})", f"sum({key}::numeric(38,0))"]
    for col, kind in cols.items():
        if kind == "date" and engine == "postgresql":
            v = f"({col} - DATE '1970-01-01')"
        elif kind == "date":
            v = f"DATEDIFF(day, DATE '1970-01-01', {col})"
        elif kind == "bool":
            v = f"(CASE WHEN {col} THEN 1 ELSE 0 END)"
        else:
            v = col
        if kind == "float":
            exprs += [f"count({col})", f"sum({v}::double precision)", f"sum({key} * {v}::double precision)"]
        else:
            exprs += [f"count({col})", f"sum({v}::numeric(38,0))", f"sum({key}::numeric(38,0) * {v})"]
    return f"SELECT {', '.join(exprs)} FROM {table} WHERE {where}"


def aggregate_labels(cols: dict[str, str]) -> list[tuple[str, str]]:
    labels = [("rows", "int"), ("distinct keys", "int"), ("sum of keys", "int")]
    for col, kind in cols.items():
        value_kind = "float" if kind == "float" else "int"
        labels += [(f"{col}: non-null", "int"), (f"{col}: sum", value_kind), (f"{col}: key-weighted sum", value_kind)]
    return labels


def number(value: object) -> Decimal | float | None:
    if value is None or value == "\\N":
        return None
    if isinstance(value, bool):
        return Decimal(int(value))
    if isinstance(value, float):
        return value
    return Decimal(str(value))


def same(a: object, b: object, kind: str) -> bool:
    x, y = number(a), number(b)
    if x is None or y is None:
        return x is None and y is None
    if kind == "float":
        return math.isclose(float(x), float(y), rel_tol=1e-9, abs_tol=1e-6)
    return Decimal(x) == Decimal(y)


def masked(n: int) -> str:
    return f"<{SMALL}" if 0 < n < SMALL else f"{n:,}"


# ---------------------------------------------------------------- AWS

class Redshift:
    """Redshift Data API on the project workgroup, signed in with the secret Redshift manages for the admin user."""

    def __init__(self, session) -> None:
        self.client = session.client("redshift-data")
        namespace = session.client("redshift-serverless").get_namespace(namespaceName=PREFIX)["namespace"]
        self.secret = namespace["adminPasswordSecretArn"]

    def _wait(self, statement_id: str, timeout: int = 1800) -> dict:
        start = last = time.monotonic()
        while True:
            described = self.client.describe_statement(Id=statement_id)
            if described["Status"] not in WAITING:
                break
            if time.monotonic() - last >= 30:  # a long COPY, or a workgroup that is still starting
                last = time.monotonic()
                print(f"  ... Redshift statement {statement_id[:8]} {described['Status']} "
                      f"for {last - start:.0f} s")
            if time.monotonic() - start > timeout:
                self.client.cancel_statement(Id=statement_id)
                raise RedshiftError(f"no result after {timeout} s; statement {statement_id} cancelled")
            time.sleep(2)
        if described["Status"] != "FINISHED":
            detail = described.get("Error", "")
            for sub in described.get("SubStatements", []):
                if sub.get("Status") not in ("FINISHED", None):
                    detail += f"\n  {sub['Id']} {sub['Status']}: {sub.get('Error', '')}\n  SQL: " \
                              f"{' '.join(sub.get('QueryString', '').split())[:300]}"
            raise RedshiftError(f"{described['Status']}: {detail}")
        return described

    def execute(self, sqls: list[str]) -> float:
        """Run statements as one transaction (a Data API batch is one session and one transaction)."""
        start = time.monotonic()
        common = {"WorkgroupName": WORKGROUP, "Database": DATABASE, "SecretArn": self.secret}
        if len(sqls) == 1:
            statement_id = self.client.execute_statement(Sql=sqls[0], **common)["Id"]
        else:
            statement_id = self.client.batch_execute_statement(Sqls=sqls, **common)["Id"]
        self._wait(statement_id)
        return time.monotonic() - start

    def query(self, sql: str) -> list[list[object]]:
        statement_id = self.client.execute_statement(Sql=sql, WorkgroupName=WORKGROUP, Database=DATABASE,
                                                     SecretArn=self.secret)["Id"]
        if not self._wait(statement_id).get("HasResultSet"):
            return []
        rows, token = [], None
        while True:
            page = self.client.get_statement_result(Id=statement_id, **({"NextToken": token} if token else {}))
            for record in page["Records"]:
                rows.append([None if f.get("isNull") else next(v for k, v in f.items() if k != "isNull")
                             for f in record])
            token = page.get("NextToken")
            if not token:
                return rows


def load_table(rs: Redshift, schema: str, table: str, statement: str, pk: str | None, copy_from: str,
               options: str) -> float:
    """Replace schema.table in one transaction: create it from the official DDL, COPY (through a staging table
    when the source types differ), primary key."""
    target = f"{schema}.{table}"
    stage = stage_ddl(statement, f"stage_{table}") if "PARQUET" in options else None
    sqls = []
    if stage:
        sqls += [stage, f"COPY stage_{table} FROM '{copy_from}' IAM_ROLE default {options}"]
    sqls += [f"DROP TABLE IF EXISTS {target}", for_schema(statement, schema).rstrip().rstrip(";")]
    sqls.append(f"INSERT INTO {target} SELECT * FROM stage_{table}" if stage
                else f"COPY {target} FROM '{copy_from}' IAM_ROLE default {options}")
    if pk:
        sqls.append(for_schema(pk, schema).rstrip(";"))
    return rs.execute(sqls)


def put_text(s3, bucket_name: str, key: str, text: str) -> str:
    s3.put_object(Bucket=bucket_name, Key=key, Body=text.encode("utf-8"))
    return f"s3://{bucket_name}/{key}"


def write_evidence(name: str, lines: list[str]) -> None:
    path = EVIDENCE / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print(f"evidence: {path.relative_to(REPO_ROOT).as_posix()}")


def ddl() -> tuple[dict[str, str], dict[str, str]]:
    return (official_tables((DDL_DIR / "OMOPCDM_redshift_5.4_ddl.sql").read_text(encoding="utf-8")),
            official_primary_keys((DDL_DIR / "OMOPCDM_redshift_5.4_primary_keys.sql").read_text(encoding="utf-8")))


# ---------------------------------------------------------------- commands

def cmd_vocab(args: argparse.Namespace) -> int:
    release = _pg.check_identifier(args.release)
    source_dir = REPO_ROOT / "vocab" / release
    tables, pks = ddl()
    session, account = aws()
    s3, rs = session.client("s3"), Redshift(session)
    cdm = bucket(account, "cdm")
    print(f"Redshift workgroup {WORKGROUP}, database {DATABASE}: creating schema vocab")
    rs.execute(["CREATE SCHEMA IF NOT EXISTS vocab"])
    rows_out = []
    for table, file_name in VOCAB_FILES.items():
        source = source_dir / file_name
        expected = [c for c, _, _ in columns(tables[table])]
        with source.open("rb") as handle:
            header = handle.readline().decode("utf-8").rstrip("\n").lower().split("\t")
        if header != expected:
            raise SystemExit(f"{file_name}: header {header} differs from the DDL columns {expected}")
        out_dir = BUILD / "vocab" / release / table
        marker, stat = out_dir / "_parts.json", source.stat()
        state = {"source_bytes": stat.st_size, "source_mtime_ns": stat.st_mtime_ns, "part_lines": PART_LINES}
        cached = json.loads(marker.read_text(encoding="utf-8")) if marker.is_file() else {}
        if {k: cached.get(k) for k in state} == state and all((out_dir / p["name"]).is_file() for p in cached["parts"]):
            parts = [(out_dir / p["name"], p["lines"]) for p in cached["parts"]]
        else:
            print(f"{table}: splitting {file_name} ({stat.st_size:,} bytes) into gzip parts")
            parts = write_parts(source, out_dir)
            marker.write_text(json.dumps(dict(state, parts=[{"name": p.name, "lines": n} for p, n in parts]),
                                         indent=1) + "\n", encoding="utf-8")
        prefix = f"vocabulary/athena/{release}/{table}"
        sent = sum(put_checked(s3, cdm, f"{prefix}/{p.name}", p) for p, _ in parts)
        manifest = put_text(s3, cdm, f"_redshift/manifests/vocabulary/{release}/{table}.manifest",
                            text_manifest([f"s3://{cdm}/{prefix}/{p.name}" for p, _ in parts]))
        lines = sum(n for _, n in parts)
        limits = {c: n for c, _, n in columns(tables[table]) if n}
        over = {}
        if limits:  # values longer in bytes than Redshift's VARCHAR(n) (bytes; PostgreSQL counts characters)
            sql = ", ".join(f"sum(CASE WHEN octet_length({c}) > {n} THEN 1 ELSE 0 END)" for c, n in limits.items())
            over = {c: int(v) for c, v in zip(limits, _pg.query_script(f"SELECT {sql} FROM vocab.{table}")[0],
                                              strict=True) if int(v)}
        seconds = load_table(rs, "vocab", table, tables[table], pks.get(table), manifest,
                             "MANIFEST GZIP DELIMITER '\\t' IGNOREHEADER 1 DATEFORMAT 'YYYYMMDD' EMPTYASNULL "
                             "TRUNCATECOLUMNS")
        loaded = int(rs.query(f"SELECT count(*) FROM vocab.{table}")[0][0])
        gz_bytes = sum(p.stat().st_size for p, _ in parts)
        ok = loaded == lines
        rows_out.append((table, file_name, len(parts), gz_bytes, sent, lines, loaded, ok, over, seconds))
        print(f"{'PASS' if ok else 'FAIL'}  vocab.{table}: {loaded:,} rows (file {lines:,}), {len(parts)} parts "
              f"({sent} uploaded), {seconds:.0f} s" + (f", truncated values {over}" if over else ""))
    md = [f"# Redshift: vocabulary tables from `vocab/{release}`", "",
          f"Generated by `scripts/aws_redshift.py vocab` at {now()} (UTC). Counts only; the vocabulary files are "
          "licensed and stay in the private `cdm` bucket.", "",
          "Load: per table, one transaction: official OHDSI Redshift DDL, `COPY ... MANIFEST GZIP DELIMITER '\\t' "
          "IGNOREHEADER 1 DATEFORMAT 'YYYYMMDD' EMPTYASNULL TRUNCATECOLUMNS`, official primary key.", "",
          "| Table | File | Parts | Gzip bytes | Uploaded | Data lines | Redshift rows | Match | Seconds |",
          "| --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |"]
    md += [f"| {t} | {f} | {n} | {b:,} | {s} | {lines:,} | {loaded:,} | {'PASS' if ok else 'FAIL'} | {sec:.0f} |"
           for t, f, n, b, s, lines, loaded, ok, _, sec in rows_out]
    truncated = [(t, over) for t, *_, over, _ in rows_out if over]
    md += ["", "Values longer than the Redshift column (VARCHAR length counts bytes in Redshift, characters in "
           "PostgreSQL; counted in the local PostgreSQL copy), truncated by `TRUNCATECOLUMNS`: "
           + ("; ".join(f"{t}.{c} {n:,}" for t, over in truncated for c, n in over.items()) if truncated else "none")
           + ". The Gold SQL reads only concept ids, `invalid_reason` and `concept_ancestor`."]
    write_evidence("redshift_vocab.md", md)
    return 0 if all(r[7] for r in rows_out) else 1


def cmd_cdm(args: argparse.Namespace) -> int:
    schema = _pg.check_identifier(args.schema)
    tables, pks = ddl()
    session, account = aws()
    s3, rs = session.client("s3"), Redshift(session)
    cdm = bucket(account, "cdm")
    listing = s3.list_objects_v2(Bucket=cdm, Prefix=f"{schema}/", Delimiter="/").get("CommonPrefixes", [])
    names = sorted(p["Prefix"].split("/")[-2] for p in listing if not p["Prefix"].split("/")[-2].startswith("_"))
    if not names:
        raise SystemExit(f"nothing published under s3://{cdm}/{schema}/ (run the Glue OMOP step first)")
    unknown = [n for n in names if n not in tables]
    if unknown:
        raise SystemExit(f"not OMOP CDM 5.4 tables: {unknown}")
    local = {r[0]: int(r[1]) for r in _pg.query_script(" UNION ALL ".join(
        f"SELECT '{_pg.check_identifier(n)}', count(*) FROM {schema}.{n}" for n in names))}
    rs.execute([f"CREATE SCHEMA IF NOT EXISTS {schema}"])
    results = []
    for table in names:
        run_id = json.loads(s3.get_object(Bucket=cdm, Key=f"{schema}/{table}/_current.json")["Body"].read())["run_id"]
        files = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=cdm, Prefix=f"{schema}/{table}/run={run_id}/"):
            files += [(f"s3://{cdm}/{o['Key']}", o["Size"]) for o in page.get("Contents", [])
                      if o["Key"].endswith(".parquet")]
        manifest = put_text(s3, cdm, f"_redshift/manifests/{schema}/{table}/run={run_id}.manifest",
                            parquet_manifest(files))
        staged = stage_ddl(tables[table], "x") is not None
        seconds = load_table(rs, schema, table, tables[table], pks.get(table), manifest, "FORMAT AS PARQUET MANIFEST")
        loaded = int(rs.query(f"SELECT count(*) FROM {schema}.{table}")[0][0])
        ok = loaded == local[table]
        results.append((table, run_id, len(files), sum(n for _, n in files), staged, loaded, local[table], ok, seconds))
        print(f"{'PASS' if ok else 'FAIL'}  {schema}.{table}: Redshift {loaded:,} rows, PostgreSQL {local[table]:,}, "
              f"{len(files)} files, {seconds:.0f} s{' (staged)' if staged else ''}")
    md = [f"# Redshift: CDM `{schema}`", "",
          f"Generated by `scripts/aws_redshift.py cdm` at {now()} (UTC). Source: the tables the Glue build published "
          f"in the `cdm` bucket (`{schema}/<table>/_current.json`); reference: the local PostgreSQL schema `{schema}`.",
          "",
          "Load: per table, one transaction: official OHDSI Redshift DDL, `COPY ... FORMAT AS PARQUET MANIFEST` "
          "(tables with FLOAT columns through a NUMERIC(38,10) staging table), official primary key.", "",
          "| Table | Run | Files | Parquet bytes | Staged | Redshift rows | PostgreSQL rows | Match | Seconds |",
          "| --- | --- | ---: | ---: | --- | ---: | ---: | --- | ---: |"]
    md += [f"| {t} | `{r}` | {f} | {b:,} | {'yes' if s else 'no'} | {lr:,} | {pr:,} | {'PASS' if ok else 'FAIL'} | "
           f"{sec:.0f} |" for t, r, f, b, s, lr, pr, ok, sec in results]
    write_evidence(f"redshift_cdm_{schema}.md", md)
    return 0 if all(r[7] for r in results) else 1


def compare(rs: Redshift, rs_sql: str, pg_sql: str, cols: dict[str, str]) -> tuple[list[tuple[str, bool]], int]:
    remote = rs.query(rs_sql)[0]
    local = _pg.query_script(pg_sql)[0]
    labels = aggregate_labels(cols)
    checks = [(label, same(a, b, kind)) for (label, kind), a, b in zip(labels, remote, local, strict=True)]
    return checks, int(number(remote[0]))


def cmd_gold(args: argparse.Namespace) -> int:
    import cohorts
    import rwe_t2dm

    key = args.source
    ctx = rwe_t2dm.context(key)
    cdm, results, table = ctx["cdm"], ctx["results"], ctx["table"]
    cid = rwe_t2dm.cohort_id()
    session, _ = aws()
    rs = Redshift(session)

    cohort_sql = [f"CREATE SCHEMA IF NOT EXISTS {results}",
                  f"CREATE TABLE IF NOT EXISTS {results}.cohort (cohort_definition_id integer NOT NULL, "
                  "subject_id bigint NOT NULL, cohort_start_date date NOT NULL, cohort_end_date date NOT NULL) "
                  "DISTKEY (subject_id) SORTKEY (cohort_definition_id, subject_id)",
                  f"DELETE FROM {results}.cohort WHERE cohort_definition_id = {cid}",
                  f"CREATE TEMPORARY TABLE t2_check AS {cohorts.check_sql('t2dm', key).strip().rstrip(';')}",
                  f"INSERT INTO {results}.cohort SELECT {cid}, person_id, cohort_start_date, cohort_end_date "
                  "FROM t2_check"]
    seconds_cohort = rs.execute(cohort_sql)
    where = f"cohort_definition_id = {cid}"
    cohort_checks, cohort_rows = compare(
        rs, aggregate_sql("redshift", f"{results}.cohort", where, "subject_id", COHORT_COLUMNS),
        aggregate_sql("postgresql", f"{results}.cohort", where, "subject_id", COHORT_COLUMNS), COHORT_COLUMNS)
    print(f"cohort {results}.cohort ({cid}): {masked(cohort_rows)} rows, {seconds_cohort:.0f} s; "
          f"{sum(ok for _, ok in cohort_checks)}/{len(cohort_checks)} aggregates equal to PostgreSQL")

    gold = render(GOLD_SQL.read_text(encoding="utf-8"),
                  {"cohort_id": str(cid), "cdm": cdm, "results": results, "mart": _pg.check_identifier(table)})
    seconds_mart = rs.execute(split_sql(gold))
    mart_checks, mart_rows = compare(
        rs, aggregate_sql("redshift", f"gold.{table}", where, "person_id", MART_COLUMNS),
        aggregate_sql("postgresql", f"gold.{table}", where, "person_id", MART_COLUMNS), MART_COLUMNS)
    one_per_person = f"SELECT count(*) = count(DISTINCT person_id) FROM gold.{table} WHERE {where}"
    unique = rs.query(one_per_person)[0][0]
    equal = sum(ok for _, ok in mart_checks)
    print(f"mart gold.{table}: {masked(mart_rows)} rows, one per person: {unique}, {seconds_mart:.0f} s; "
          f"{equal}/{len(mart_checks)} aggregates equal to PostgreSQL")
    differ = [label for label, ok in cohort_checks + mart_checks if not ok]
    ok = not differ and bool(unique) and mart_rows == cohort_rows
    md = [f"# Redshift: T2DM cohort and Gold mart (`{key}`)", "",
          f"Generated by `scripts/aws_redshift.py gold --source {key}` at {now()} (UTC). Counts from 1 to {SMALL - 1} "
          "are shown as `<5`; aggregates are compared, never shown.", "",
          "| Item | Value |", "| --- | --- |",
          f"| Status | **{'PASS' if ok else 'FAIL'}** |",
          f"| Cohort | WebAPI cohort definition {cid} (`config/cohorts/t2dm.json`), generated on Redshift with "
          f"`sql/cohorts/t2dm_check.sql` into `{results}.cohort`: {masked(cohort_rows)} rows, {seconds_cohort:.0f} s |",
          f"| Cohort vs PostgreSQL `{results}.cohort` (WebAPI generation) | "
          f"{sum(o for _, o in cohort_checks)}/{len(cohort_checks)} aggregates equal |",
          f"| Mart | `sql/gold/rwe_t2dm_redshift.sql` into `gold.{table}`: {masked(mart_rows)} rows, one per person: "
          f"{'yes' if unique else 'NO'}, {seconds_mart:.0f} s |",
          f"| Mart vs PostgreSQL `gold.{table}` (`sql/gold/rwe_t2dm.sql`) | {equal}/{len(mart_checks)} aggregates "
          "equal |",
          f"| Differences | {', '.join(differ) if differ else 'none'} |", "",
          "Aggregates per table: rows, distinct persons, sum of person ids, and per column the non-null count, the "
          "sum and the person-id-weighted sum (dates as days, booleans as 0/1; floats equal within 1e-9 relative). "
          "Descriptive analytics only; no causal interpretation."]
    write_evidence(f"redshift_gold{rwe_t2dm.SOURCES[key]['suffix']}.md", md)
    return 0 if ok else 1


def cmd_usage(args: argparse.Namespace) -> int:
    session, _ = aws()
    rows = Redshift(session).query("SELECT trunc(start_time), sum(charged_seconds) FROM sys_serverless_usage "
                                   "GROUP BY 1 ORDER BY 1")
    md = ["# Redshift Serverless usage", "",
          f"Generated by `scripts/aws_redshift.py usage` at {now()} (UTC) from `SYS_SERVERLESS_USAGE` (charged "
          f"RPU-seconds, 60-second minimum per period of activity). Cost = RPU-hours x USD {USD_PER_RPU_HOUR} "
          "(`ap-south-1`); storage and the secret are billed separately.", "",
          "| Day (UTC) | RPU-seconds | RPU-hours | USD |", "| --- | ---: | ---: | ---: |"]
    total = 0
    for day, seconds in rows:
        rpu_seconds = int(number(seconds) or 0)
        total += rpu_seconds
        hours = rpu_seconds / 3600
        md.append(f"| {day} | {rpu_seconds:,} | {hours:.2f} | {hours * USD_PER_RPU_HOUR:.2f} |")
        print(f"{day}  {rpu_seconds:>8,} RPU-s  {hours:6.2f} RPU-h  USD {hours * USD_PER_RPU_HOUR:.2f}")
    md.append(f"| total | {total:,} | {total / 3600:.2f} | {total / 3600 * USD_PER_RPU_HOUR:.2f} |")
    write_evidence("redshift_usage.md", md)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("vocab").add_argument("--release", required=True)
    sub.add_parser("cdm").add_argument("--schema", required=True, choices=["cdm_mimic", "cdm_synpuf"])
    sub.add_parser("gold").add_argument("--source", required=True, choices=["MIMIC", "SYNPUF"])
    sub.add_parser("usage")
    args = parser.parse_args(argv)
    try:
        return {"vocab": cmd_vocab, "cdm": cmd_cdm, "gold": cmd_gold, "usage": cmd_usage}[args.command](args)
    except RedshiftError as exc:
        print(f"Redshift error: {exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
