"""Cohort definitions kept in Git (config/cohorts/*.json), created and generated through WebAPI, checked by SQL.

Steps; each can be run again:
  upsert    For every config/cohorts/<key>.json: create the WebAPI cohort definition, or replace the expression of
            the one with the same name. WebAPI's own diagnostics (POST /cohortdefinition/check) must report no error.
            The OHDSI SQL WebAPI generates for the expression is saved as sql/cohorts/<key>.sql (template SQL,
            no data) so the definition can be reviewed in Git.
  generate  Generates each definition on source MIMIC and waits for COMPLETE (cohort rows in results.cohort).
  check     A second implementation in SQL (sql/cohorts/<key>_check.sql, written for this project from the
            definition's text) is compared row by row with results.cohort (person, start, end; EXCEPT ALL both ways),
            and the inclusion-rule report is read from WebAPI. Writes docs/evidence/cohort_<key>.md; counts from 1 to
            4 are shown as <5. Exit 1 if a check fails.

Usage (repository root; WebAPI running, docs/runbooks/atlas_webapi.md):
    .\\.venv\\Scripts\\python.exe scripts\\cohorts.py upsert generate check
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _pg  # noqa: E402
from setup_webapi import SOURCE_KEY, WEBAPI, http  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[1]
COHORTS = REPO_ROOT / "config" / "cohorts"
SQL_DIR = REPO_ROOT / "sql" / "cohorts"
EVIDENCE_DIR = REPO_ROOT / "docs" / "evidence"
KEY = re.compile(r"^[a-z][a-z0-9_]*$")
SMALL = 5


def masked(n: int | None) -> str:
    if n is None:
        return "-"
    return f"<{SMALL}" if 0 < n < SMALL else f"{n:,}"


def definitions() -> dict[str, dict]:
    """config/cohorts/<key>.json by key; each gets 'source_digest', the SHA-256 of the file (LF line ends)."""
    found = {}
    for path in sorted(COHORTS.glob("*.json")):
        if not KEY.match(path.stem):
            raise SystemExit(f"cohort file name must be a lowercase key: {path.name}")
        text = path.read_text(encoding="utf-8").replace("\r\n", "\n")
        found[path.stem] = dict(json.loads(text), source_digest=hashlib.sha256(text.encode("utf-8")).hexdigest())
    if not found:
        raise SystemExit("no cohort definitions in config/cohorts")
    return found


def webapi_json(path: str, body: object | None = None) -> object:
    status, text = http(f"{WEBAPI}{path}", body=body)
    if status != 200:
        raise SystemExit(f"WebAPI {path}: HTTP {status}: {text[:300]}")
    return json.loads(text) if text.strip() else None


def put_json(path: str, body: object) -> object:
    status, text = http(f"{WEBAPI}{path}", body=body, method="PUT")
    if status != 200:
        raise SystemExit(f"WebAPI PUT {path}: HTTP {status}: {text[:300]}")
    return json.loads(text)


def definition_id(name: str) -> int | None:
    for item in webapi_json("/cohortdefinition/"):
        if item.get("name") == name:
            return int(item["id"])
    return None


def required_id(key: str, name: str) -> int:
    cohort_id = definition_id(name)
    if cohort_id is None:
        raise SystemExit(f"{key}: not in WebAPI (run upsert)")
    return cohort_id


def webapi_description(key: str, d: dict) -> str:
    """The description stored in WebAPI ends with the config file's digest, so upsert can tell if it changed."""
    return f"{d['description']}\n\nSource: config/cohorts/{key}.json (sha256 {d['source_digest'][:16]})."


def source_id() -> int:
    for item in webapi_json("/source/sources") or []:
        if item.get("sourceKey") == SOURCE_KEY:
            return int(item["sourceId"])
    raise SystemExit(f"WebAPI has no source {SOURCE_KEY} (run setup_webapi.py source)")


def step_upsert() -> None:
    SQL_DIR.mkdir(parents=True, exist_ok=True)
    for key, d in definitions().items():
        diagnostics = webapi_json("/cohortdefinition/check", body=d["expression"])
        warnings = (diagnostics or {}).get("warnings", [])
        errors = [w for w in warnings if str(w.get("severity", "")).upper() == "CRITICAL"]
        if errors:
            raise SystemExit(f"{key}: WebAPI diagnostics report critical problems: {errors}")
        body = {"name": d["name"], "description": webapi_description(key, d), "expressionType": d["expressionType"],
                "expression": d["expression"]}
        existing = definition_id(d["name"])
        if existing is None:
            created = webapi_json("/cohortdefinition/", body=body)
            existing, action = int(created["id"]), "created"
        elif (webapi_json(f"/cohortdefinition/{existing}") or {}).get("description") == body["description"]:
            action = "unchanged"  # same config file digest; a PUT would only add a WebAPI version
        else:
            put_json(f"/cohortdefinition/{existing}", dict(body, id=existing))
            action = "updated"
        sql = webapi_json("/cohortdefinition/sql", body={"expression": d["expression"],
                                                          "options": {"generateStats": True}})["templateSql"]
        sql = sql.replace("\r\n", "\n").strip()  # WebAPI returns CRLF line ends; the repository keeps LF
        (SQL_DIR / f"{key}.sql").write_text(
            f"-- OHDSI template SQL generated by WebAPI for config/cohorts/{key}.json (scripts/cohorts.py upsert).\n"
            f"-- Do not edit: change the JSON and run upsert again.\n{sql}\n", encoding="utf-8", newline="\n")
        print(f"OK  {key}: definition {existing} {action}; diagnostics warnings {len(warnings)}; "
              f"sql/cohorts/{key}.sql")


def generation_status(cohort_id: int, source: int) -> dict:
    """The generation info of one definition on one source ({} if it was never generated there)."""
    for info in webapi_json(f"/cohortdefinition/{cohort_id}/info") or []:
        if (info.get("id") or {}).get("sourceId") == source:
            return info
    return {}


def step_generate(minutes: int = 15) -> None:
    source = source_id()
    for key, d in definitions().items():
        cohort_id = required_id(key, d["name"])
        before = generation_status(cohort_id, source).get("startTime")
        webapi_json(f"/cohortdefinition/{cohort_id}/generate/{SOURCE_KEY}")
        deadline = time.time() + minutes * 60
        while time.time() < deadline:
            time.sleep(5)
            info = generation_status(cohort_id, source)
            if info.get("status") == "COMPLETE" and info.get("startTime") != before:  # this run, not the last one
                if not info.get("isValid", False) or info.get("isCanceled"):
                    raise SystemExit(f"{key}: generation failed: {info.get('failMessage')}")
                print(f"OK  {key}: definition {cohort_id} generated on {SOURCE_KEY} in "
                      f"{info.get('executionDuration')} ms: {masked(info.get('personCount'))} persons")
                break
        else:
            raise SystemExit(f"{key}: generation not COMPLETE within {minutes} minutes")


def base_hidden(base: int | None, counts: list[int | None]) -> bool:
    """True if the number of qualifying events must be hidden: a rule or the final count differs from it by 1-4,
    so showing both would give a small count (the events a rule removes) away."""
    return base is not None and any(c is not None and 0 < base - c < SMALL for c in counts)


def percent(count: int | None, text: str | None) -> str:
    """WebAPI's percent text (it ends with %); suppressed for counts 1-4, as the percent would give them away."""
    if count is None or text is None:
        return "-"
    return "suppressed" if 0 < count < SMALL else text


def step_check() -> int:
    failures = 0
    source = source_id()
    for key, d in definitions().items():
        cohort_id = required_id(key, d["name"])
        check_sql = (SQL_DIR / f"{key}_check.sql").read_text(encoding="utf-8")
        rows_sql = f"""
WITH expected AS ({check_sql.strip().rstrip(';')}),
actual AS (SELECT subject_id AS person_id, cohort_start_date, cohort_end_date
           FROM results.cohort WHERE cohort_definition_id = {int(cohort_id)})
SELECT (SELECT count(*) FROM expected), (SELECT count(*) FROM actual),
       (SELECT count(*) FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) a),
       (SELECT count(*) FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) b),
       (SELECT count(DISTINCT person_id) FROM actual)"""
        expected, actual, only_sql, only_webapi, persons = (int(x) for x in _pg.query_script(rows_sql)[0])
        report = webapi_json(f"/cohortdefinition/{cohort_id}/report/{SOURCE_KEY}?mode=0") or {}
        summary = report.get("summary", {})
        rules = report.get("inclusionRuleStats", [])
        base = summary.get("baseCount")
        hide = base_hidden(base, [r.get("countSatisfying") for r in rules] + [summary.get("finalCount")])

        def pct(count: int | None, text: str | None, hide: bool = hide) -> str:
            return "-" if hide else percent(count, text)

        info = generation_status(cohort_id, source)
        ok = only_sql == 0 and only_webapi == 0 and expected == actual and info.get("status") == "COMPLETE"
        failures += 0 if ok else 1
        md = [
            f"# Cohort `{key}`: {d['name']}",
            "",
            f"Generated by `scripts/cohorts.py check` at {datetime.now(UTC).isoformat(timespec='seconds')} (UTC), "
            f"overwritten on every run. Counts only; counts from 1 to {SMALL - 1} are shown as `<{SMALL}`, and a "
            "count that would give such a count away is hidden.",
            "",
            "| Item | Value |",
            "| --- | --- |",
            f"| Status | **{'PASS' if ok else 'FAIL'}** |",
            f"| Definition | `config/cohorts/{key}.json` = WebAPI cohort definition {cohort_id}; OHDSI SQL "
            f"`sql/cohorts/{key}.sql` |",
            f"| Generation on `{SOURCE_KEY}` | {info.get('status')}, {info.get('executionDuration')} ms |",
            f"| Persons in the cohort (`results.cohort`) | {masked(persons)} |",
            f"| Second implementation | `sql/cohorts/{key}_check.sql`: {masked(expected)} rows; rows only in SQL "
            f"{only_sql}, only in WebAPI {only_webapi} |",
            "",
            "Inclusion-rule report (WebAPI, mode 0 = events):",
            "",
            "| Step | Count | Percent |",
            "| --- | ---: | ---: |",
            f"| Qualifying index events | {'hidden' if hide else masked(base)} | 100% |",
            *[f"| Rule {r.get('id')}: {r.get('name')} | {masked(r.get('countSatisfying'))} | "
              f"{pct(r.get('countSatisfying'), r.get('percentSatisfying'))} |" for r in rules],
            f"| Final | {masked(summary.get('finalCount'))} | "
            f"{pct(summary.get('finalCount'), summary.get('percentMatched'))} |",
            "",
            *([f"`hidden` and `-`: a rule removes 1-{SMALL - 1} events, which the qualifying count and the "
               "percentages would give away.", ""] if hide else []),
            "Descriptive cohort for analytics; not a validated phenotype (no chart review). See the definition's "
            "description for the MIMIC-IV coding caveats.",
            "",
        ]
        evidence = EVIDENCE_DIR / f"cohort_{key}.md"
        evidence.write_text("\n".join(md), encoding="utf-8", newline="\n")
        print(f"{'PASS' if ok else 'FAIL'}  {key}: WebAPI {masked(actual)} rows, SQL {masked(expected)} rows, "
              f"differences {only_sql}/{only_webapi} -> {evidence.relative_to(REPO_ROOT).as_posix()}")
    return 1 if failures else 0


STEPS = {"upsert": step_upsert, "generate": step_generate, "check": step_check}


def main(argv: list[str]) -> int:
    if not argv or any(a not in STEPS for a in argv):
        print(__doc__)
        return 2
    for name in argv:
        code = STEPS[name]()
        if code:
            return code
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
