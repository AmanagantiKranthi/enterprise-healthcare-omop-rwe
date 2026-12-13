# Milestone 5 report: ATLAS and WebAPI, Type 2 diabetes cohort, Gold mart and descriptive RWE

| Item | Value |
| --- | --- |
| Period | 2026-12-04, Phase B (Milestone 5; called Week 5 in older documents) |
| Roles | Claude (AI assistant) wrote the code and documents and made the ADR-005 and ADR-006 decisions under the project owner's blanket approval of 2026-12-04, working on the owner's machine through remote access he granted; no item-by-item owner review is recorded. The owner accepted the ATLAS licence dialog himself (B-7). See `docs/project_roles.md` |
| Repository | `enterprise-healthcare-omop-rwe`, branch `main` |
| Commits | `104d7c3`, `3aa5fff`, `1eb492b`, `548c07d`, plus the commit that adds this report (Task 4) |
| Status | Tasks 1–4 complete. Everything ran on the local Docker stack (PostgreSQL 16, WebAPI, ATLAS, Spark container) on the project machine. Nothing is deployed on AWS. |
| Validation | PASS (`docs/evidence/week_5_validation.md`): evidence 4/4 PASS; the cohort and all 52 report values recomputed with DuckDB from Parquet and the Athena files: equal; static audit clean. |

Every number in this report is copied from a committed evidence file under `docs/evidence/`. Healthcare data, the
mart rows, WebAPI's database and vocabulary files stay local.

## 1. Summary

- OHDSI WebAPI 2.15.2 and ATLAS 2.15.0 (the versions Broadsea 3.5 pins) run next to the project database, pinned by
  digest. WebAPI connects as a least-privilege role and reads `cdm_mimic`, `vocab` and the Achilles results; ATLAS
  serves WebAPI under `/WebAPI/`, so the browser sees one origin on `127.0.0.1:18081` (ADR-005).
- The Type 2 diabetes cohort is code: a CIRCE JSON in Git, created and generated through WebAPI's REST API by
  `scripts/cohorts.py`, and checked row by row against a second implementation in SQL. 29 persons; 0 differences.
- Gold layer: `gold.t2dm_patient` (one row per cohort person) from committed SQL, idempotent per cohort definition;
  `scripts/rwe_t2dm.py` aggregates it with small-cell suppression and checks it against its sources (ADR-006).
- Descriptive RWE summary in `docs/analysis/rwe_t2dm.md`: visits, HbA1c testing and antidiabetic medication orders,
  with the limits of hospital-only demo data stated. No causal claims.

## 2. Delivery by task

| Task | Delivered | Gate | Commits | Evidence |
| --- | --- | --- | --- | --- |
| 1. WebAPI and ATLAS | Services `ohdsi-webapi`, `ohdsi-atlas` (compose profile `atlas`), role `ohdsi_webapi`, schemas `webapi`/`webapi_temp`, results DDL, ATLAS record counts, source MIMIC; then one origin through ATLAS' nginx (1b) | `setup_webapi.py verify` 9/9; image pins PASS | `104d7c3`, `3aa5fff` | `webapi_atlas.md`, `image_pins.md`, ADR-005, `docs/runbooks/atlas_webapi.md` |
| 2. T2DM cohort | `config/cohorts/t2dm.json`; `scripts/cohorts.py upsert generate check`; WebAPI's OHDSI SQL saved in `sql/cohorts/t2dm.sql`; independent `sql/cohorts/t2dm_check.sql` | WebAPI diagnostics without critical issues; generation COMPLETE; 0 differences both ways | `1eb492b` | `cohort_t2dm.md` |
| 3. Gold mart and report | Schema `gold` in the schema plan; `sql/gold/rwe_t2dm.sql`; `scripts/rwe_t2dm.py build report` | 6/6 consistency checks | `548c07d` | `rwe_t2dm.md`, ADR-006, `docs/runbooks/rwe_t2dm.md` |
| 4. Validation and documentation | Complementary suppression in the cohort evidence; analysis; this report; README | Week 5 validation PASS | Task 4 commit | `week_5_validation.md`, `docs/analysis/rwe_t2dm.md` |

## 3. Key results

| Area | Result |
| --- | --- |
| WebAPI | version 2.15.1 reported by the 2.15.2 image (release `pom.xml`, ADR-005); source MIMIC with CDM, Vocabulary, Results and Temp daimons; concept 201826 record count WebAPI 130 = SQL 130; Achilles persons 100 = SQL 100 |
| Least privilege | `ohdsi_webapi`: SELECT on `cdm_mimic`; no INSERT on `cdm_mimic`, no UPDATE on `vocab`, no CREATE in `cdm_mimic`, not superuser; owns its 32 tables in `results` |
| Cohort | WebAPI definition 2; generation COMPLETE (1,408 ms in the first run, `1eb492b`; 1,282 ms in the re-run of `565c645`, the current evidence); 29 persons in `results.cohort`; second implementation 29 rows, 0/0 differences |
| Mart checks | 29 rows = 29 persons; dates equal; every index event has its visit; 57 HbA1c tests in follow-up = direct count; 14/14 ATC and LOINC ids match their codes |
| Cohort profile | 15 women, 14 men; median age 66 (58–77); follow-up median 62 days (8–944), 11 with a year or more |
| Visits | index admission via the emergency department 14, direct inpatient 15; median stay 5 days (3–9); 13 without a later admission |
| HbA1c | 17 with any test; 14 within 90 days of the index date; index value median 7.55% (6.875–8.375, n 14); 12 with a value of 7.0% or more |
| Medication orders in follow-up | A10 during the index admission 23 (79.3%); metformin 9; sulfonylureas 5; DPP-4 <5; GLP-1 and SGLT2 0; A10 overall and insulin: almost all (exact counts suppressed) |

## 4. Decisions

| Id | Decision | Where |
| --- | --- | --- |
| B-1 | WebAPI/ATLAS 2.15.x as pinned by Broadsea 3.5, on the existing database, not the full Broadsea stack | ADR-005 |
| B-2 | One origin (ATLAS' nginx proxies `/WebAPI/`), WebAPI port not published | ADR-005 |
| B-3 | Cohort definitions live in Git as JSON; ATLAS edits are exported to JSON, never kept only in WebAPI | `docs/runbooks/atlas_webapi.md` |
| B-4 | Every generated cohort is checked by a second SQL implementation written from the definition's text | `scripts/cohorts.py` |
| B-5 | Gold as a person-level mart in PostgreSQL schema `gold`, rebuilt per cohort definition in one transaction; Redshift later | ADR-006 |
| B-6 | Published numbers: counts 1–4 as `<5`, complementary suppression, no percentages or medians under 5 persons | ADR-006, Task 4 |
| B-7 | The ATLAS licence dialog (SNOMED CT browser, HemOnc) is accepted or rejected by the user only | `docs/runbooks/atlas_webapi.md` |

## 5. Problems and fixes

| Problem | Cause | Fix |
| --- | --- | --- |
| ATLAS "Unable to connect to an instance of the WebAPI" in the checking browser | Cross-port requests from ATLAS (18081) to WebAPI (18080) blocked with `net::ERR_BLOCKED_BY_CLIENT`; after the change one more first-load failure that a reload cleared | One origin (`3aa5fff`); reload documented in the runbook |
| (Before the first run) WebAPI template SQL with CRLF line ends | WebAPI returns `\r\n` | Normalized to LF before writing `sql/cohorts/t2dm.sql` |
| (Before the first run) Generation status could be read from the previous run | `/cohortdefinition/{id}/info` keeps the last result | `generate` waits for a COMPLETE status with a new start time |
| (Before the first run) Percent text with a double `%` | WebAPI's report already formats percentages | Text used as given; hidden for small counts |
| Small count derivable from totals | Attrition table and binary rows next to the cohort total | Complementary suppression (Task 4) |

## 6. Limits

- Hospital-only demo data: no outpatient visits or dispensing; orders are not use or adherence; follow-up ends at the
  last recorded event (`docs/analysis/rwe_t2dm.md`).
- WebAPI runs without authentication, bound to 127.0.0.1 on a single-user machine (ADR-005). A shared deployment
  needs real security (Phase E).
- The cohort is an algorithmic phenotype without chart review.

## 7. Next

Phase C: CMS DE-SynPUF claims into a second CDM (`cdm_synpuf`) with the same Bronze → Silver → OMOP pattern, then the
same cohort and report on claims data (outpatient visits and pharmacy claims).
