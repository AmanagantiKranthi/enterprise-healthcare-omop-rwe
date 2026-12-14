"""Set up OHDSI WebAPI 2.15.2 and ATLAS 2.15.0 on the project database (Phase B, ADR-005), one source at a time.

Sources (--source, default MIMIC): MIMIC = CDM `cdm_mimic`, results `results`; SYNPUF = CDM `cdm_synpuf`, results
`results_synpuf` (Week 6). Both use the vocabulary `vocab` and the temp schema `webapi_temp`.

Steps, in order; each can be run again:
  roles    Role `ohdsi_webapi` (password from the git-ignored .env.webapi) owns the schemas `webapi` (WebAPI's own
           tables, created by its Flyway migrations) and `webapi_temp`. It can read the source's CDM schema and
           `vocab`, read and create tables in the source's results schema, and nothing else; default privileges keep
           tables that Achilles re-creates readable. Run before WebAPI starts (MIMIC) or before `source` (others).
  wait     Waits until WebAPI answers (its first start runs the Flyway migrations).
  results  WebAPI's results-schema DDL (GET /WebAPI/ddl/results), run as `ohdsi_webapi`: cohort, inclusion-rule,
           Heracles and concept-hierarchy tables in the results schema, next to the Achilles tables. The DDL only
           creates tables that do not exist; it truncates and refills only WebAPI's own lookup tables, and the role
           does not own (so cannot drop) the Achilles and DQD tables. WebAPI 2.15's DDL creates its 14 indexes
           without IF NOT EXISTS, so a second run failed on an existing index (found by the orchestrated run,
           2026-12-14); the script adds IF NOT EXISTS to each CREATE INDEX before running the DDL.
  counts   ATLAS' record counts: `<results>.achilles_result_concept_count`, rebuilt from the Achilles results
           (GET /WebAPI/ddl/achilles), run as the database owner like Achilles. Run again after every Achilles run.
  source   Registers the source (CDM, Vocabulary, Results and Temp daimons), then asks WebAPI to reload its sources.
           Once WebAPI has generated a cohort on the source, its row is referenced (webapi.generation_cache) and
           this step stops with a foreign-key error, changing nothing: register each source once (found by the
           orchestrated run, 2026-12-14).
  verify   Reads back through WebAPI (version, source, a concept, the Achilles dashboard, record counts compared with
           SQL) and ATLAS (page and its WebAPI URL), checks the role's privileges, and writes
           docs/evidence/webapi_atlas.md (MIMIC) or webapi_atlas_<source>.md. Exit 1 if a check fails.

Usage (repository root):
    .\\.venv\\Scripts\\python.exe scripts\\setup_webapi.py roles
    docker compose -f docker/compose.yaml --profile atlas up -d
    .\\.venv\\Scripts\\python.exe scripts\\setup_webapi.py wait results counts source verify
    .\\.venv\\Scripts\\python.exe scripts\\setup_webapi.py --source SYNPUF roles results counts source verify
"""

from __future__ import annotations

import json
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _pg  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[1]
ROLE = "ohdsi_webapi"
WEBAPI = "http://127.0.0.1:18081/WebAPI"  # through ATLAS' web server (one origin, ADR-005)
ATLAS = "http://127.0.0.1:18081/atlas/"
SOURCE_KEY = "MIMIC"  # the default source
SOURCES = {
    "MIMIC": {"name": "MIMIC-IV Clinical Database Demo 2.2 (cdm_mimic)", "cdm": "cdm_mimic", "results": "results",
              "evidence": "webapi_atlas.md", "suffix": ""},
    "SYNPUF": {"name": "CMS DE-SynPUF Sample 1, synthetic (cdm_synpuf)", "cdm": "cdm_synpuf",
               "results": "results_synpuf", "evidence": "webapi_atlas_synpuf.md", "suffix": "_synpuf"},
}
DAIMONS = [(0, "cdm", 0), (1, "vocab", 1), (2, "results", 1), (5, "temp", 0)]  # (type, schema key, priority)
PASSWORD = re.compile(r"^[A-Za-z0-9_-]{16,}$")


def schemas(key: str = SOURCE_KEY) -> dict[str, str]:
    """The schemas of one source, each checked as a plain identifier."""
    if key not in SOURCES:
        raise SystemExit(f"unknown source {key!r}; known: {', '.join(SOURCES)}")
    s = {"cdm": SOURCES[key]["cdm"], "vocab": "vocab", "results": SOURCES[key]["results"], "temp": "webapi_temp",
         "webapi": "webapi"}
    return {k: _pg.check_identifier(v) for k, v in s.items()}


def webapi_login() -> dict[str, str]:
    path = REPO_ROOT / ".env.webapi"
    if not path.exists():
        raise SystemExit(".env.webapi not found: run scripts/init_webapi_env.py first")
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        key, sep, value = line.strip().partition("=")
        if sep and not key.startswith("#"):
            values[key.strip()] = value.strip()
    if values.get("DATASOURCE_USERNAME") != ROLE or not PASSWORD.match(values.get("DATASOURCE_PASSWORD", "")):
        raise SystemExit(".env.webapi: unexpected user or password format (recreate it with init_webapi_env.py)")
    return values


def database() -> str:
    return _pg.check_identifier(_pg.read_env().get("POSTGRES_DB", "omop"))


def admin_user() -> str:
    return _pg.check_identifier(_pg.read_env().get("POSTGRES_USER", "omop_admin"))


def roles_sql(password: str, db: str, admin: str, key: str = SOURCE_KEY) -> str:
    if not PASSWORD.match(password):
        raise ValueError("unexpected password format")
    s = schemas(key)
    return f"""
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{ROLE}') THEN CREATE ROLE {ROLE} LOGIN; END IF;
END $$;
ALTER ROLE {ROLE} WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD '{password}';
GRANT CONNECT, TEMPORARY ON DATABASE {_pg.check_identifier(db)} TO {ROLE};
CREATE SCHEMA IF NOT EXISTS {s['webapi']} AUTHORIZATION {ROLE};
CREATE SCHEMA IF NOT EXISTS {s['temp']} AUTHORIZATION {ROLE};
GRANT USAGE ON SCHEMA {s['cdm']}, {s['vocab']} TO {ROLE};
GRANT SELECT ON ALL TABLES IN SCHEMA {s['cdm']}, {s['vocab']} TO {ROLE};
GRANT USAGE, CREATE ON SCHEMA {s['results']} TO {ROLE};
GRANT SELECT ON ALL TABLES IN SCHEMA {s['results']} TO {ROLE};
ALTER DEFAULT PRIVILEGES FOR ROLE {_pg.check_identifier(admin)} IN SCHEMA {s['cdm']}, {s['vocab']}, {s['results']}
  GRANT SELECT ON TABLES TO {ROLE};
"""


def source_sql(db: str, password: str, key: str = SOURCE_KEY) -> str:
    if not PASSWORD.match(password):
        raise ValueError("unexpected password format")
    s = schemas(key)
    w = s["webapi"]
    url = f"jdbc:postgresql://omop-postgres:5432/{_pg.check_identifier(db)}"
    daimons = "\n".join(
        f"INSERT INTO {w}.source_daimon (source_daimon_id, source_id, daimon_type, table_qualifier, priority) "
        f"SELECT nextval('{w}.source_daimon_sequence'), source_id, {t}, '{s[k]}', {p} FROM {w}.source "
        f"WHERE source_key = '{key}';"
        for t, k, p in DAIMONS)
    return f"""
DELETE FROM {w}.source_daimon WHERE source_id IN (SELECT source_id FROM {w}.source WHERE source_key = '{key}');
DELETE FROM {w}.source WHERE source_key = '{key}';
INSERT INTO {w}.source (source_id, source_name, source_key, source_connection, source_dialect, username, password)
VALUES (nextval('{w}.source_sequence'), '{SOURCES[key]["name"]}', '{key}', '{url}', 'postgresql', '{ROLE}',
        '{password}');
{daimons}
"""


def http(url: str, body: object | None = None, timeout: int = 120, method: str | None = None) -> tuple[int, str]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    request = urllib.request.Request(url, data=data, method=method or ("POST" if data else "GET"),
                                     headers={"Content-Type": "application/json", "Accept": "*/*"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode("utf-8", "replace")


def run(result, what: str) -> None:
    if result.returncode != 0:
        raise SystemExit(f"{what} FAILED: {result.stderr.strip()[-800:]}")


def step_roles(key: str) -> None:
    login = webapi_login()
    run(_pg.run_sql(roles_sql(login["DATASOURCE_PASSWORD"], database(), admin_user(), key)), "roles")
    s = schemas(key)
    print(f"OK  role {ROLE}; schemas webapi, webapi_temp; read {s['cdm']}, vocab; read/create in {s['results']}")


def step_wait(key: str, minutes: int = 10) -> None:
    deadline = time.time() + minutes * 60
    while time.time() < deadline:
        try:
            status, text = http(f"{WEBAPI}/info", timeout=10)
            if status == 200:
                print(f"OK  WebAPI answers: version {json.loads(text).get('version')}")
                return
        except (urllib.error.URLError, OSError):
            pass
        time.sleep(10)
    raise SystemExit(f"WebAPI did not answer within {minutes} minutes (docker logs ohdsi-webapi)")


def idempotent_ddl(ddl: str) -> str:
    """Add IF NOT EXISTS to every CREATE [UNIQUE] INDEX that lacks it, so the DDL can run again."""
    return re.sub(r"\bCREATE\s+(UNIQUE\s+)?INDEX\s+(?!IF\s+NOT\s+EXISTS\b)",
                  lambda m: f"CREATE {'UNIQUE ' if m.group(1) else ''}INDEX IF NOT EXISTS ", ddl, flags=re.I)


def step_results(key: str) -> None:
    r = schemas(key)["results"]
    q = f"dialect=postgresql&schema={r}&vocabSchema=vocab&tempSchema=webapi_temp&initConceptHierarchy=true"
    status, ddl = http(f"{WEBAPI}/ddl/results?{q}")
    if status != 200 or "CREATE TABLE" not in ddl.upper():
        raise SystemExit(f"results DDL not served (HTTP {status})")
    if re.search(rf"\bDROP\s+(TABLE|SCHEMA)\s+(IF\s+EXISTS\s+)?{r}\.(achilles|dqdashboard)", ddl, re.I):
        raise SystemExit("results DDL drops an Achilles or DQD table: refused")
    run(_pg.run_sql(f"SET ROLE {ROLE};\n{idempotent_ddl(ddl)}\n"), "results DDL")
    print(f"OK  results DDL in {r} run as {ROLE} ({ddl.upper().count('CREATE TABLE')} CREATE TABLE statements)")


def step_counts(key: str) -> None:
    r = schemas(key)["results"]
    status, ddl = http(f"{WEBAPI}/ddl/achilles?dialect=postgresql&vocabSchema=vocab&schema={r}")
    if status != 200 or "achilles_result_concept_count" not in ddl:
        raise SystemExit(f"Achilles concept-count DDL not served (HTTP {status})")
    drop = re.compile(r"\bDROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?(\w+)\.(\w+)", re.I)
    dropped = {(schema.lower(), table.lower()) for schema, table in drop.findall(ddl)}
    if dropped - {(r, "achilles_result_concept_count")}:
        raise SystemExit(f"Achilles concept-count DDL drops other tables: {sorted(dropped)}")
    run(_pg.run_sql(ddl), "concept counts")
    rows = _pg.query(f"SELECT count(*) FROM {r}.achilles_result_concept_count")[0][0]
    print(f"OK  {r}.achilles_result_concept_count rebuilt from the Achilles results: {int(rows):,} concepts")


def step_source(key: str) -> None:
    login = webapi_login()
    run(_pg.run_sql(source_sql(database(), login["DATASOURCE_PASSWORD"], key)), "source")
    status, _ = http(f"{WEBAPI}/source/refresh")
    if status != 200:
        raise SystemExit(f"source refresh: HTTP {status}")
    print(f"OK  source {key} registered with {len(DAIMONS)} daimons; WebAPI sources reloaded")


def step_verify(key: str) -> int:
    s = schemas(key)
    cdm, res = s["cdm"], s["results"]
    evidence = REPO_ROOT / "docs" / "evidence" / SOURCES[key]["evidence"]
    checks: list[tuple[str, bool, str]] = []

    def check(name: str, ok: bool, detail: str) -> None:
        checks.append((name, ok, detail))
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")

    status, text = http(f"{WEBAPI}/info")
    version = json.loads(text).get("version") if status == 200 else None
    check("WebAPI answers", status == 200 and str(version).startswith("2.15"), f"HTTP {status}, version {version}")

    status, text = http(f"{WEBAPI}/source/sources")
    sources = json.loads(text) if status == 200 else []
    found = next((x for x in sources if x.get("sourceKey") == key), None)
    daimons = sorted((d.get("daimonType"), d.get("tableQualifier")) for d in (found or {}).get("daimons", []))
    check(f"source {key}", found is not None and len(daimons) == len(DAIMONS),
          ", ".join(f"{t} {q}" for t, q in daimons) or "not found")

    status, text = http(f"{WEBAPI}/vocabulary/{key}/concept/201826")
    concept = json.loads(text) if status == 200 else {}
    check("vocabulary through WebAPI", concept.get("CONCEPT_ID") == 201826 and concept.get("STANDARD_CONCEPT") == "S",
          f"concept 201826: {concept.get('VOCABULARY_ID')} {concept.get('CONCEPT_CODE')}, standard "
          f"{concept.get('STANDARD_CONCEPT')}")

    persons_sql = int(_pg.query(f"SELECT count(*) FROM {cdm}.person")[0][0])
    status, text = http(f"{WEBAPI}/cdmresults/{key}/dashboard")
    summary = {d.get("attributeName"): d.get("attributeValue")
               for d in (json.loads(text).get("summary", []) if status == 200 else [])}
    check("Achilles dashboard through WebAPI", str(summary.get("Number of persons")) == str(persons_sql),
          f"HTTP {status}; persons {summary.get('Number of persons')} (SQL: {persons_sql})")

    records_sql = int(_pg.query(f"SELECT count(*) FROM {cdm}.condition_occurrence "
                                "WHERE condition_concept_id = 201826")[0][0])
    status, text = http(f"{WEBAPI}/cdmresults/{key}/conceptRecordCount", body=[201826])
    counts = json.loads(text) if status == 200 else []
    webapi_records = counts[0].get("201826", [None])[0] if counts else None
    check("record count through WebAPI = SQL", webapi_records == records_sql,
          f"concept 201826: WebAPI {webapi_records}, SQL {records_sql}")

    privileges = _pg.query(
        f"SELECT has_table_privilege('{ROLE}', '{cdm}.person', 'SELECT'), "
        f"has_table_privilege('{ROLE}', '{cdm}.person', 'INSERT'), "
        f"has_table_privilege('{ROLE}', 'vocab.concept', 'UPDATE'), "
        f"has_schema_privilege('{ROLE}', '{cdm}', 'CREATE'), "
        f"(SELECT rolsuper FROM pg_roles WHERE rolname = '{ROLE}')")[0]
    check("least privilege", privileges == ["t", "f", "f", "f", "f"],
          f"SELECT {cdm} yes; INSERT {cdm}, UPDATE vocab, CREATE in {cdm}, superuser: no"
          if privileges == ["t", "f", "f", "f", "f"] else f"got {privileges}")

    tables = int(_pg.query("SELECT count(*) FROM pg_tables "
                           f"WHERE schemaname = '{res}' AND tableowner = '{ROLE}'")[0][0])
    check("WebAPI results tables", tables > 0, f"{tables} tables in {res} owned by {ROLE}")

    status, page = http(ATLAS)
    status_cfg, cfg = http(f"{ATLAS}js/config-local.js")
    check("ATLAS answers", status == 200 and "atlas" in page.lower(), f"HTTP {status}")
    check("ATLAS points at WebAPI", status_cfg == 200 and f"{WEBAPI}/" in cfg, f"config-local.js HTTP {status_cfg}")

    ok = all(c[1] for c in checks)
    md = [
        f"# OHDSI WebAPI and ATLAS on `{cdm}`",
        "",
        f"Generated by `scripts/setup_webapi.py verify` at {datetime.now(UTC).isoformat(timespec='seconds')} (UTC), "
        "overwritten on every run. Counts and versions only.",
        "",
        "| Item | Value |",
        "| --- | --- |",
        f"| Status | **{'PASS' if ok else 'FAIL'}** ({sum(c[1] for c in checks)}/{len(checks)} checks) |",
        f"| WebAPI | {version} at `{WEBAPI}/`, served by ATLAS' web server (local only, 127.0.0.1; security provider "
        "DisabledSecurity, ADR-005) |",
        f"| ATLAS | `{ATLAS}` |",
        f"| Source | `{key}`: CDM `{cdm}`, vocabulary `vocab`, results `{res}`, temp `webapi_temp`; "
        f"database role `{ROLE}` |",
        "",
        "| Check | Result | Detail |",
        "| --- | --- | --- |",
        *[f"| {name} | {'PASS' if passed else 'FAIL'} | {detail} |" for name, passed, detail in checks],
        "",
    ]
    evidence.write_text("\n".join(md), encoding="utf-8", newline="\n")
    print(f"{'PASS' if ok else 'FAIL'}: {sum(c[1] for c in checks)}/{len(checks)} checks -> "
          f"{evidence.relative_to(REPO_ROOT).as_posix()}")
    return 0 if ok else 1


STEPS = {"roles": step_roles, "wait": step_wait, "results": step_results, "counts": step_counts,
         "source": step_source, "verify": step_verify}


def source_arg(argv: list[str]) -> tuple[str, list[str]]:
    """`--source KEY` (optional, first) and the steps."""
    if argv[:1] == ["--source"]:
        if len(argv) < 2 or argv[1] not in SOURCES:
            raise SystemExit(f"--source needs one of: {', '.join(SOURCES)}")
        return argv[1], argv[2:]
    return SOURCE_KEY, argv


def main(argv: list[str]) -> int:
    key, steps = source_arg(argv)
    if not steps or any(a not in STEPS for a in steps):
        print(__doc__)
        return 2
    for name in steps:
        code = STEPS[name](key)
        if code:
            return code
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
