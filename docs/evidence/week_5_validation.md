# Week 5 validation

| Item | Value |
| --- | --- |
| Date | 2026-12-04 (≈ 21:30 IST) |
| Scope | Week 5 (Phase B) deliverables, commits `104d7c3`, `3aa5fff`, `1eb492b`, `548c07d`, plus the Task 4 commit (cohort evidence privacy fix, analysis, report, README) |
| Method | 1. The evidence files of every task. 2. A third, independent recomputation of the cohort and of every number in the RWE report with DuckDB from the OMOP Parquet files and the Athena CSV files. 3. Static audit of the repository and its history. 4. ATLAS checked in a browser. |
| Result | **PASS**: evidence 4/4 PASS; DuckDB recomputation equal for all 52 values; static audit clean; ATLAS shows source MIMIC. One change made: complementary suppression in the cohort evidence (section 4). |

## 1. Evidence files

| Evidence | Status | Content |
| --- | --- | --- |
| `docs/evidence/webapi_atlas.md` | PASS 9/9 | WebAPI 2.15.1 (image 2.15.2) behind ATLAS' nginx on `127.0.0.1:18081`; source MIMIC with 4 daimons; vocabulary, Achilles dashboard and record count through WebAPI = SQL; role `ohdsi_webapi` least privilege; 32 WebAPI results tables |
| `docs/evidence/image_pins.md` | PASS | `ohdsi/webapi:2.15.2` and `ohdsi/atlas:2.15.0` pinned by digest; running containers use the pinned images |
| `docs/evidence/cohort_t2dm.md` | PASS | WebAPI cohort definition 2 generated on MIMIC (COMPLETE); 29 persons; second SQL implementation 29 rows, 0 rows only in SQL, 0 only in WebAPI |
| `docs/evidence/rwe_t2dm.md` | PASS 6/6 checks | mart 29 rows = 29 cohort persons; dates = `results.cohort`; every index event has its visit; class flags imply A10; HbA1c tests 57 = direct count; 14/14 concept ids match their ATC/LOINC codes |

## 2. Independent recomputation (DuckDB)

A throwaway script (not committed, run on the project folder) rebuilt the cohort from
`data/omop/cdm_mimic/*/*.parquet` and the Athena release's `CONCEPT_ANCESTOR.csv` and `CONCEPT.csv` (bundle
`athena_v20260829_onc`), with DuckDB instead of PostgreSQL and without WebAPI, then recomputed the report.

| Group | Values compared | Result |
| --- | --- | --- |
| Cohort | persons, rows, persons with a first T2DM record in an observation period (30 = the Week 4 mapping-rate figure "T2DM 30 persons") | equal |
| Demographics and follow-up | sex (2), age quartiles (3), age bands (4), follow-up quartiles (3), follow-up ≥ 365 days, deaths in follow-up | equal |
| Visits | index visit type (2), length-of-stay quartiles (3), later admissions 0 / 1 / 2+ (3), persons with a later admission and the quartiles of days to it (4) | equal |
| HbA1c | persons with any test, within ±90 days, in follow-up; tests in follow-up; persons ≥ 7.0%; values without a % unit (0); index-value n and quartiles (4); last-value n and quartiles (4) | equal |
| Medication | persons per ATC class (A10, A10A, A10BA, A10BB, A10BH, A10BJ, A10BK), A10 during the index visit, other A10 | equal |

52 values in total, including the cells the report shows as `<5` or `hidden` (their values are not repeated here).
The recomputation shares no code with `sql/gold/rwe_t2dm.sql`, `sql/cohorts/t2dm_check.sql` or WebAPI's SQL: it was
written from the definitions in the cohort JSON and the column comments of the mart.

## 3. Static audit

| Check | Method | Result |
| --- | --- | --- |
| Data in Git | `git log --all --name-only` searched for Parquet, `csv.gz`, `json.gz`, zip, xlsx, jsonl, `data/` files, `.env` files, error reports | none (only `.env.example`, a template without values) |
| Committed CSV files | `git ls-files '*.csv'` | 9, unchanged since Week 4 (mapping files, no patient-level data) |
| Local data stays local | `git check-ignore` on `.env`, `.env.webapi`, an OMOP Parquet file, the vocabulary folder, two hand-off files | 6/6 ignored |
| Secrets | `git grep` for password, secret, token and key assignments outside Markdown | none; the WebAPI password exists only in the git-ignored `.env.webapi` and in WebAPI's own `webapi.source` table (ADR-005) |
| Generated SQL | `sql/cohorts/t2dm.sql` | LF line ends; concept sets 201826 and 201254 with descendants, as in the JSON |
| Evidence privacy | every count in the Week 5 evidence files | no count from 1 to 4 shown; after the Task 4 fix, none derivable from a total (section 4) |
| Unit tests and lint | full suite and ruff before each Week 5 commit, in the Spark container on the project machine and in a Spark 3.5 sandbox | final tree: 155 passed, 1 skipped (PostgreSQL load test, needs `OMOP_TEST_PG=1`); ruff 0 findings |

## 4. Finding fixed in Task 4

The first cohort evidence (`1eb492b`) showed the qualifying events and the final count of the attrition table, so the
number of persons removed by the Type 1 diabetes rule (below 5) could be worked out. The same figure already follows
from the Week 4 mapping-rate evidence (30 persons with a T2DM record), and the data is the openly licensed demo, so
the risk is small; still, the rule of the project is that such a count is not published. `scripts/cohorts.py` now
hides the qualifying count and the percentages when a rule removes 1 to 4 events, and the RWE report hides a count
when the rest of the cohort is 1 to 4 (complementary suppression, `masked_of_total`). Both have unit tests.

## 5. ATLAS in the browser

ATLAS 2.15.0 at `http://127.0.0.1:18081/atlas/` loads source `MIMIC-IV Clinical Database Demo 2.2 (cdm_mimic)` and
its report list (Dashboard, Person, Visit, Condition Occurrence, … Death). ATLAS then asks the user to accept the
SNOMED International SNOMED CT Browser and HemOnc licence agreement; that decision was left to the project owner
(`docs/runbooks/atlas_webapi.md`). The first page load after the restart showed "Unable to connect"; a reload loaded
the application (ADR-005).
