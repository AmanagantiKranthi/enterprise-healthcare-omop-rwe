# Week 3 validation

| Item | Value |
| --- | --- |
| Date | 2026-12-03 |
| Scope | Week 3 deliverables, commits `2c99925` … `e274631` (report `docs/reports/2026-12-03_m3_mimic_cdm_pyspark.md`) |
| Method | 1. Static audit of the committed documents against the evidence, the code and the Git history. 2. End-to-end rerun of `docs/runbooks/pipeline_mimic_iv_demo.md` on the project machine, compared with the committed evidence. |
| Result | **PASS** after 3 corrections to documents (section 1.1); no code or data change needed |

## 1. Static audit

| Check | Method | Result |
| --- | --- | --- |
| Report numbers | Every number in the Week 3 report looked up in the committed evidence, specs and configs | 94 numbers; all found, except the status estimate (30%, 35%), which the report labels as an estimate |
| Report claims vs code | Load path, ID rules, observation period rule, R identifier checks, credentials, ignore rules read in the code | 3 inaccurate statements, fixed (1.1) |
| Data in Git | `git log --all --name-only` searched for Parquet, CSV, `*.json.gz`, zip, xlsx, ini, jsonl, `data/`, `.env`, error reports | none in the whole history |
| Local data stays local | `git check-ignore` on 11 local paths (`.env`, Bronze, Silver, quarantine, OMOP, run manifests, DQD results, Rabbit-in-a-Hat specs, scan report, error reports) | 11/11 ignored |
| Secrets | `git grep` for password, secret, key and token assignments | only the placeholder `change-me` in `.env.example` and `scripts/init_env.py` |
| Unit tests | `pytest --collect-only` | 98 tests: framework 38, Bronze 10, Silver 11, vocabulary snapshot 5, OMOP 18, reconciliation 6, DQD report 10. On the project machine: 97 passed, 1 skipped (PostgreSQL test, needs `OMOP_TEST_PG=1`) |
| Lint | ruff 0.17.6 on `scripts`, `src`, `tests` | 0 findings (project machine and the device VM) |
| R scripts | `parse()` in R | 3/3 parse |
| Paths named in the documents | Every repository path in backticks in the report, runbooks, README and DQD review | all exist (local-only data paths excluded) |
| Rabbit-in-a-Hat export | File list; search for the most-frequent-value column | 6 pages, 7 images; no data-value column |

Test collection and the R parse ran in a sandbox copy whose 77 code and configuration files have the same
SHA-256 digest set as the project folder.

### 1.1 Corrections

| # | Where | Was | Now |
| ---: | --- | --- | --- |
| 1 | Week 3 report (Task 4 row, Decisions) | "PostgreSQL reload in one transaction" | Only the `TRUNCATE` is one transaction; Spark's JDBC inserts commit on their own, so a load that fails halfway leaves `cdm_mimic` partly filled (the Parquet copy is not affected). Recorded as open item 9 and as a troubleshooting row in the pipeline runbook |
| 2 | README evidence table | Framework 33 tests; OMOP 17 tests (transforms 11); specs "implemented" | 38; 18 (transforms 12); specs "tested" |
| 3 | Week 3 report (Decisions) | Observation period "from the first to the last visit date"; "surrogate IDs from sort keys" | From the earliest to the latest event date over visits and conditions; source keys as IDs, only condition_occurrence_id numbered from sort keys (C-1) |

Also added to the report: test counts by area, and the scope of small-count masking (OHDSI tool output and scan
reports; ETL evidence reports row counts without patient attributes).

## 2. End-to-end rerun

Project machine, 2026-12-03 10:36–10:41 UTC, code at `e274631`. Runbook steps 1–4 and 6–9. Step 5 (constraints) was
already in place, so it was checked with a catalog query instead of being run again. The OMOP build ran twice, so
the rerun check has two builds of the current code to compare.

| Step | Result | Same as the committed Week 3 evidence |
| --- | --- | --- |
| 1. Bronze | PASS: 31/31 files, 1,398,500 rows, all skipped (already in the ledger) | yes |
| 2. Silver | PASS: 3/3 tables, 100 / 275 / 4,506 rows, quarantine 0, 1 warning; fingerprints `3c8932d4a6dd9d33`, `cb7d466a52774038`, `72ef539226f2eb9f` | yes, identical fingerprints |
| 3. Vocabulary snapshot | PASS (skipped): 117,837 concepts, 149,951 'Maps to' rows; Parquet = PostgreSQL | yes |
| 4. OMOP build, twice | PASS both times; person `0504fc282d834351`, observation_period `867254ef7c8a0f3a`, visit_occurrence `de5dd9fecbb683d0`, condition_occurrence `3e7a362263c4c78a`; PostgreSQL = Parquet | yes, identical fingerprints. cdm_source `151b64f93da44653` differs by design: it records the git commit of the run (decision CS-2) |
| 5. Constraints (catalog query) | primary keys 23, foreign keys 156, foreign keys not validated 0, indexes besides primary keys 49 | yes |
| 6. Reconciliation | PASS 19/19; 4 successful builds, 2 rebuilds compared, 0 with different tables | yes |
| 7. Achilles | 231 analyses, 951 result rows, 151 distribution rows, 0 rows below 5, 0 unexpected error reports, 17 s | yes |
| 8. DataQualityDashboard | 2,384 checks: 2,363 passed (DQD counts not-applicable checks as passed), 21 failed, 0 errors, 106 s | yes, the same 21 failed checks |
| 9. DQD evidence | RAN | yes |

What changed in the evidence files: run ids, timestamps, package hash and git HEAD at run time, spec status
(`reviewed` → `tested` in the OMOP build evidence), the cdm_source fingerprint, and the rerun counts in the
reconciliation evidence. No count, check result or data fingerprint changed.

## 3. Verdict

The Week 3 deliverables are complete and reproduce exactly from the runbook on the project machine. Known
limitation: the PostgreSQL reload is not atomic (Week 3 report, open item 9). Out of scope for Week 3, not claimed:
AWS deployment and row-level incremental loads.
