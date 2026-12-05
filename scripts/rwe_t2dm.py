"""Descriptive real-world-evidence (RWE) analytics for the Type 2 diabetes cohort (Phase B, ADR-006).

Sources (--source, default MIMIC; setup_webapi.SOURCES): MIMIC builds gold.t2dm_patient from cdm_mimic and
results.cohort; SYNPUF builds gold.t2dm_patient_synpuf from cdm_synpuf and results_synpuf.cohort.

Steps; each can be run again:
  build   Builds the source's mart (sql/gold/rwe_t2dm.sql) for the generated T2DM cohort: one row per person with
          follow-up, visits, HbA1c and antidiabetic-medication facts. The cohort definition id is looked up in
          WebAPI's table webapi.cohort_definition by the name in config/cohorts/t2dm.json; the cohort must have been
          generated on the source (scripts/cohorts.py generate).
  report  Aggregates the mart, runs the consistency checks and writes docs/evidence/rwe_t2dm.md (MIMIC) or
          rwe_t2dm_<source>.md. Counts from 1 to 4 are shown as <5, a second count is hidden when a distribution
          would otherwise give a hidden one away, and percentages and medians of fewer than 5 persons are not shown.
          Exit 1 if a check fails.

Descriptive statistics: no comparison group, no adjustment, no causal interpretation.

Usage (repository root; omop-postgres running):
    .\\.venv\\Scripts\\python.exe scripts\\rwe_t2dm.py build report
    .\\.venv\\Scripts\\python.exe scripts\\rwe_t2dm.py --source SYNPUF build report
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _pg  # noqa: E402
from setup_webapi import SOURCES, schemas, source_arg  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[1]
COHORT_FILE = REPO_ROOT / "config" / "cohorts" / "t2dm.json"
GOLD_SQL = REPO_ROOT / "sql" / "gold" / "rwe_t2dm.sql"
SMALL = 5
NULL = "\\N"  # how _pg.query_script returns NULL

# Concept ids used by sql/gold/rwe_t2dm.sql, with the code each must have; `report` checks them against vocab.concept.
ATC = {"A10": 21600712, "A10A": 21600713, "A10BA": 21600745, "A10BB": 21600749, "A10BH": 21600783,
       "A10BJ": 1123618, "A10BK": 1123627}
HBA1C = {"4548-4": 3004410, "4549-2": 3003309, "17855-8": 3007263, "17856-6": 3005673, "59261-8": 40762352,
         "62388-4": 40765129, "71875-9": 42869630}
RX = [("rx_a10_any", "Any drug used in diabetes (ATC A10)"), ("rx_a10_index_visit", "A10 during the index visit"),
      ("rx_insulin", "Insulins and analogues (A10A)"), ("rx_biguanide", "Biguanides (A10BA)"),
      ("rx_sulfonylurea", "Sulfonylureas (A10BB)"), ("rx_dpp4", "DPP-4 inhibitors (A10BH)"),
      ("rx_glp1", "GLP-1 analogues (A10BJ)"), ("rx_sglt2", "SGLT2 inhibitors (A10BK)"),
      ("rx_a10_other", "Other A10 (none of the classes above)")]

# Report text that depends on the source. MIMIC's text is the Week 5 text.
TEXT = {
    "MIMIC": {
        "source": "OMOP CDM `cdm_mimic` (MIMIC-IV Clinical Database Demo 2.2)",
        "caveat": "Descriptive only: one small demo cohort, no comparison group, no adjustment; nothing here is "
                  "evidence of a cause or a treatment effect. MIMIC-IV dates are shifted per patient, so only "
                  "intervals are reported.",
        "visits_title": "Hospital visits",
        "visits": "The index visit is the admission of the first Type 2 diabetes record; in MIMIC-IV a diagnosis is "
                  "dated by its admission. Visits in this CDM are hospital admissions (Inpatient Visit, or Emergency "
                  "Room and Inpatient Visit); outpatient care is not in the demo.",
        "index_types": [("Emergency Room and Inpatient Visit (262)", "index_visit_concept_id = 262"),
                        ("Inpatient Visit (9201)", "index_visit_concept_id = 9201"),
                        ("Other or none", "coalesce(index_visit_concept_id, 0) NOT IN (262, 9201)")],
        "later_title": "Later admissions in follow-up",
        "later": [("None", "admissions_after_index = 0"), ("1", "admissions_after_index = 1"),
                  ("2 or more", "admissions_after_index >= 2")],
        "next": "Days from index discharge to the next admission",
        "hba1c": "HbA1c = 7 LOINC concepts of Hemoglobin A1c/Hemoglobin.total in Blood; values summarised only in % "
                 "(unit 8554). Laboratory results in the demo include tests outside admissions.",
        "rx": "Drug exposures (MIMIC-IV prescriptions: hospital medication orders, not outpatient dispensing) from the "
              "index date to the end of follow-up, classified by the ATC hierarchy in `vocab.concept_ancestor`. A "
              "person can be in more than one class. Orders show use in hospital, not adherence.",
    },
    "SYNPUF": {
        "source": "OMOP CDM `cdm_synpuf` (CMS DE-SynPUF Sample 1: synthetic Medicare claims, 2008-2010; ADR-007)",
        "caveat": "Descriptive only, and the data are synthetic: CMS altered the relationships between variables when "
                  "it built DE-SynPUF, so these numbers describe the file, not Medicare beneficiaries. Nothing here is "
                  "evidence of a prevalence, a cause or a treatment effect; there is no comparison group and no "
                  "adjustment. Dates are calendar dates.",
        "visits_title": "Visits",
        "visits": "Claims become visits by decisions CV-1 to CV-3 (ADR-007): one visit per person, claim type, from "
                  "and thru date and institution; inpatient claims are Inpatient Visits (9201), outpatient and "
                  "carrier (professional) claims Outpatient Visits (9202), and those within an inpatient stay join "
                  "that stay. The index visit is the visit of the first Type 2 diabetes record.",
        "index_types": [("Inpatient Visit (9201)", "index_visit_concept_id = 9201"),
                        ("Outpatient Visit (9202)", "index_visit_concept_id = 9202"),
                        ("Other or none", "coalesce(index_visit_concept_id, 0) NOT IN (9201, 9202)")],
        "later_title": "Later visits in follow-up",
        "later": [("None", "admissions_after_index = 0"), ("1-9", "admissions_after_index BETWEEN 1 AND 9"),
                  ("10-49", "admissions_after_index BETWEEN 10 AND 49"),
                  ("50 or more", "admissions_after_index >= 50")],
        "next": "Days from the end of the index visit to the next visit",
        "hba1c": "Not measurable in this CDM. Claims carry no laboratory results, and HbA1c tests are billed with "
                 "CPT-4 codes, which are not in the vocabulary (licensed; ADR-007): those claim lines keep concept 0 "
                 "with their source value. The rows below use the same 7 LOINC concepts as the MIMIC report.",
        "rx": "Drug exposures (Part D prescription drug events, which are pharmacy dispensings, and HCPCS drug codes "
              "on claims) from the index date to the end of follow-up, classified by the ATC hierarchy in "
              "`vocab.concept_ancestor`. A person can be in more than one class. A dispensing shows supply, not "
              "use; a person without Part D coverage has no dispensings.",
    },
}


def context(key: str) -> dict[str, str]:
    """The source's schemas, mart table and evidence file."""
    s = schemas(key)
    suffix = SOURCES[key]["suffix"]
    return {"key": key, "cdm": s["cdm"], "results": s["results"], "mart": f"gold.t2dm_patient{suffix}",
            "table": f"t2dm_patient{suffix}", "evidence": f"rwe_t2dm{suffix}.md"}


def literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def masked(n: int | None) -> str:
    if n is None:
        return "-"
    return f"<{SMALL}" if 0 < n < SMALL else f"{n:,}"


def masked_distribution(counts: dict[str, int]) -> dict[str, str]:
    """Mask counts 1-4; if exactly one cell is masked, also hide the next smallest non-zero cell (secondary
    suppression), so the hidden count cannot be worked out from the total."""
    shown = {k: masked(v) for k, v in counts.items()}
    hidden = [k for k, v in counts.items() if 0 < v < SMALL]
    if len(hidden) == 1:
        others = sorted((v, k) for k, v in counts.items() if v >= SMALL)
        if others:
            shown[others[0][1]] = "hidden"
    return shown


def masked_of_total(n: int, total: int) -> str:
    """A count shown next to the cohort total: like masked(), and also hidden when the rest of the cohort
    (total - n) is 1-4, because the total would give that small count away (complementary suppression)."""
    if n >= SMALL and 0 < total - n < SMALL:
        return "hidden"
    return masked(n)


def share(n: int, total: int) -> str:
    """Percent of total; not shown when the count is 1-4 or the total is below 5."""
    if total < SMALL or 0 < n < SMALL:
        return "-"
    return f"{100.0 * n / total:.1f}%"


def cohort_name() -> str:
    return json.loads(COHORT_FILE.read_text(encoding="utf-8"))["name"]


def cohort_id() -> int:
    rows = _pg.query_script(f"SELECT id FROM webapi.cohort_definition WHERE name = {literal(cohort_name())}")
    if len(rows) != 1:
        raise SystemExit(f"expected 1 WebAPI cohort definition named {cohort_name()!r}, found {len(rows)} "
                         "(run scripts/cohorts.py upsert generate)")
    return int(rows[0][0])


def scalar(sql: str) -> str:
    return _pg.query_script(sql)[0][0]


def step_build(key: str) -> int:
    c = context(key)
    cid = cohort_id()
    persons = int(scalar(f"SELECT count(DISTINCT subject_id) FROM {c['results']}.cohort "
                         f"WHERE cohort_definition_id = {cid}"))
    if persons == 0:
        raise SystemExit(f"cohort definition {cid} has no rows in {c['results']}.cohort "
                         f"(run scripts/cohorts.py --source {key} generate)")
    variables = "".join(f"\\set {name} {c[k]}\n" for name, k in (("cdm", "cdm"), ("results", "results"),
                                                                ("mart", "table")))
    _pg.query_script(f"\\set cohort_id {cid}\n{variables}" + GOLD_SQL.read_text(encoding="utf-8"))
    rows = int(scalar(f"SELECT count(*) FROM {c['mart']} WHERE cohort_definition_id = {cid}"))
    print(f"OK  {c['mart']}: cohort definition {cid} on {key}, {masked(rows)} rows")
    return 0


def median_iqr(column: str, where: str, cid: int, mart: str = "gold.t2dm_patient") -> tuple[int, str]:
    """(n, 'median (Q1-Q3)') of a column over the cohort rows matching `where`; not shown below 5 values."""
    n, q1, q2, q3 = _pg.query_script(f"""
SELECT count({column}),
       percentile_cont(0.25) WITHIN GROUP (ORDER BY {column}),
       percentile_cont(0.5) WITHIN GROUP (ORDER BY {column}),
       percentile_cont(0.75) WITHIN GROUP (ORDER BY {column})
FROM {mart} WHERE cohort_definition_id = {cid} AND ({where})""")[0]
    n = int(n)
    if n < SMALL:
        return n, "-"
    return n, f"{float(q2):g} ({float(q1):g}-{float(q3):g})"


def checks(cid: int, c: dict[str, str] | None = None) -> list[tuple[str, bool, str]]:
    """Consistency checks of the mart against its sources, each by a path other than the mart's own SQL."""
    c = c or context("MIMIC")
    mart, cohort, cdm = c["mart"], f"{c['results']}.cohort", c["cdm"]
    out: list[tuple[str, bool, str]] = []
    gold_rows, gold_persons, cohort_persons, start_mismatch, negative_followup = (int(x) for x in _pg.query_script(f"""
SELECT (SELECT count(*) FROM {mart} WHERE cohort_definition_id = {cid}),
       (SELECT count(DISTINCT person_id) FROM {mart} WHERE cohort_definition_id = {cid}),
       (SELECT count(DISTINCT subject_id) FROM {cohort} WHERE cohort_definition_id = {cid}),
       (SELECT count(*) FROM {mart} g
          LEFT JOIN {cohort} c ON c.cohort_definition_id = g.cohort_definition_id AND c.subject_id = g.person_id
               AND c.cohort_start_date = g.index_date AND c.cohort_end_date = g.cohort_end_date
         WHERE g.cohort_definition_id = {cid} AND c.subject_id IS NULL),
       (SELECT count(*) FROM {mart} WHERE cohort_definition_id = {cid} AND followup_days < 0)""")[0])
    out.append(("One row per cohort person", gold_rows == gold_persons == cohort_persons,
                f"mart {gold_rows} rows / {gold_persons} persons; {cohort} {cohort_persons} persons"))
    out.append((f"Index and end dates equal {cohort}; follow-up not negative",
                start_mismatch == 0 and negative_followup == 0,
                f"{start_mismatch} rows differ; {negative_followup} negative"))
    no_visit = int(scalar(f"SELECT count(*) FROM {mart} WHERE cohort_definition_id = {cid} "
                          "AND index_visit_occurrence_id IS NULL"))
    out.append(("Every index event has its visit", no_visit == 0, f"{no_visit} persons without an index visit"))
    subclass_without_a10 = int(scalar(
        f"SELECT count(*) FROM {mart} WHERE cohort_definition_id = {cid} AND NOT rx_a10_any "
        "AND (rx_a10_index_visit OR rx_insulin OR rx_biguanide OR rx_sulfonylurea OR rx_dpp4 OR rx_glp1 "
        "OR rx_sglt2 OR rx_a10_other)"))
    out.append(("Every medication-class flag implies A10", subclass_without_a10 == 0,
                f"{subclass_without_a10} rows with a class but not A10"))
    mart_tests, direct_tests = (int(x) for x in _pg.query_script(f"""
SELECT (SELECT coalesce(sum(hba1c_tests_followup), 0) FROM {mart} WHERE cohort_definition_id = {cid}),
       (SELECT count(*) FROM {cohort} c
          JOIN {cdm}.measurement m ON m.person_id = c.subject_id
               AND m.measurement_date BETWEEN c.cohort_start_date AND c.cohort_end_date
         WHERE c.cohort_definition_id = {cid}
           AND m.measurement_concept_id IN ({", ".join(str(v) for v in HBA1C.values())}))""")[0])
    out.append(("HbA1c tests in follow-up: mart = direct count from measurement", mart_tests == direct_tests,
                f"mart {mart_tests}, direct {direct_tests}"))
    expected = [("ATC", code, cid_) for code, cid_ in ATC.items()] + [("LOINC", code, c) for code, c in HBA1C.items()]
    values = ", ".join(f"({literal(v)}, {literal(code)}, {c})" for v, code, c in expected)
    wrong = _pg.query_script(f"""
SELECT e.vocabulary_id, e.concept_code, e.concept_id
FROM (VALUES {values}) AS e (vocabulary_id, concept_code, concept_id)
LEFT JOIN vocab.concept c ON c.concept_id = e.concept_id AND c.vocabulary_id = e.vocabulary_id
     AND c.concept_code = e.concept_code
WHERE c.concept_id IS NULL""")
    out.append(("ATC and LOINC concept ids match their codes in vocab.concept", not wrong,
                f"{len(expected) - len(wrong)}/{len(expected)} match" + (f"; wrong: {wrong}" if wrong else "")))
    return out


def step_report(key: str) -> int:
    c, t = context(key), TEXT[key]
    mart = c["mart"]
    evidence = REPO_ROOT / "docs" / "evidence" / c["evidence"]
    cid = cohort_id()
    total = int(scalar(f"SELECT count(*) FROM {mart} WHERE cohort_definition_id = {cid}"))
    where = f"cohort_definition_id = {cid}"

    def count(condition: str) -> int:
        return int(scalar(f"SELECT count(*) FROM {mart} WHERE {where} AND ({condition})"))

    def row(label: str, n: int) -> str:
        shown = masked_of_total(n, total)
        return f"| {label} | {shown} | {share(n, total) if shown != 'hidden' else '-'} |"

    def distribution(title: str, cases: list[tuple[str, str]]) -> list[str]:
        counts = {label: count(condition) for label, condition in cases}
        shown = masked_distribution(counts)
        lines = [f"| **{title}** | | |"]
        for label, n in counts.items():
            pct = share(n, total) if shown[label] not in ("hidden",) else "-"
            lines.append(f"| {label} | {shown[label]} | {pct} |")
        return lines

    results = checks(cid, c)
    ok = all(passed for _, passed, _ in results)
    stats = {
        "age": median_iqr("age_at_index", "true", cid, mart),
        "followup": median_iqr("followup_days", "true", cid, mart),
        "los": median_iqr("index_visit_days", "true", cid, mart),
        "next": median_iqr("days_to_next_admission", "days_to_next_admission IS NOT NULL", cid, mart),
        "tests": median_iqr("hba1c_tests_followup", "true", cid, mart),
        "index_pct": median_iqr("hba1c_index_pct", "hba1c_index_pct IS NOT NULL", cid, mart),
        "last_pct": median_iqr("hba1c_last_pct", "hba1c_last_pct IS NOT NULL", cid, mart),
    }

    def stat(label: str, key: str, unit: str) -> str:
        n, text = stats[key]
        return f"| {label} | {masked_of_total(n, total)} | {text}{unit if text != '-' else ''} |"

    md = [
        f"# RWE: Type 2 diabetes cohort (`{mart}`, cohort definition {cid})",
        "",
        f"Generated by `scripts/rwe_t2dm.py report` at {datetime.now(UTC).isoformat(timespec='seconds')} (UTC), "
        f"overwritten on every run. Source: {t['source']}, cohort "
        "`config/cohorts/t2dm.json` generated by WebAPI, mart `sql/gold/rwe_t2dm.sql`.",
        "",
        f"Privacy: counts from 1 to {SMALL - 1} are shown as `<{SMALL}`; `hidden` = a count hidden because, with "
        f"the cohort total or the other cells, it would give a count from 1 to {SMALL - 1} away; percentages and "
        f"medians of fewer than {SMALL} persons are not shown (`-`).",
        "",
        t["caveat"],
        "",
        "## Consistency checks",
        "",
        "| Check | Result | Detail |",
        "| --- | --- | --- |",
        *[f"| {name} | {'PASS' if passed else '**FAIL**'} | {detail} |" for name, passed, detail in results],
        "",
        f"Status: **{'PASS' if ok else 'FAIL'}**",
        "",
        "## Cohort and follow-up",
        "",
        "| Item | Persons | % of cohort |",
        "| --- | ---: | ---: |",
        f"| Persons in the cohort | {masked(total)} | 100% |",
        *distribution("Sex", [("Female", "gender_concept_id = 8532"), ("Male", "gender_concept_id = 8507"),
                              ("Other or unknown", "gender_concept_id NOT IN (8507, 8532)")]),
        *distribution("Age at index", [("Under 50", "age_at_index < 50"),
                                       ("50-64", "age_at_index BETWEEN 50 AND 64"),
                                       ("65-79", "age_at_index BETWEEN 65 AND 79"),
                                       ("80 and over", "age_at_index >= 80")]),
        row("Follow-up of 365 days or more", count("followup_days >= 365")),
        row("Death recorded in follow-up", count("died_in_followup")),
        "",
        "| Measure | Persons with a value | Median (Q1-Q3) |",
        "| --- | ---: | ---: |",
        stat("Age at index (years)", "age", ""),
        stat("Follow-up, index date to end of observation (days)", "followup", ""),
        "",
        f"## {t['visits_title']}",
        "",
        t["visits"],
        "",
        "| Item | Persons | % of cohort |",
        "| --- | ---: | ---: |",
        *distribution("Index visit type", t["index_types"]),
        *distribution(t["later_title"], t["later"]),
        "",
        "| Measure | Persons with a value | Median (Q1-Q3) |",
        "| --- | ---: | ---: |",
        stat("Index visit length (days)", "los", ""),
        stat(t["next"], "next", ""),
        "",
        "## HbA1c",
        "",
        t["hba1c"],
        "",
        "| Item | Persons | % of cohort |",
        "| --- | ---: | ---: |",
        row("Any HbA1c test in the observation period", count("hba1c_tests_total > 0")),
        row("HbA1c test within 90 days of the index date", count("hba1c_tested_index_90d")),
        row("HbA1c test in follow-up", count("hba1c_tests_followup > 0")),
        row("Any HbA1c of 7.0% or more (index - 90 days to end)", count("hba1c_any_ge_7_pct")),
        "",
        "| Measure | Persons with a value | Median (Q1-Q3) |",
        "| --- | ---: | ---: |",
        stat("HbA1c tests per person in follow-up", "tests", ""),
        stat("HbA1c closest to the index date (±90 days), %", "index_pct", ""),
        stat("Last HbA1c in follow-up, %", "last_pct", ""),
        "",
        "## Antidiabetic medication in follow-up",
        "",
        t["rx"],
        "",
        "| Class | Persons | % of cohort |",
        "| --- | ---: | ---: |",
        *[row(label, count(column)) for column, label in RX],
        "",
    ]
    evidence.write_text("\n".join(md), encoding="utf-8", newline="\n")
    for name, passed, detail in results:
        print(f"{'PASS' if passed else 'FAIL'}  {name}: {detail}")
    print(f"{'PASS' if ok else 'FAIL'}  report -> {evidence.relative_to(REPO_ROOT).as_posix()}")
    return 0 if ok else 1


STEPS = {"build": step_build, "report": step_report}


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
