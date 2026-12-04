# Week 4 validation

| Item | Value |
| --- | --- |
| Date | 2026-12-04 (≈ 20:00 IST) |
| Scope | Week 4 deliverables, commits `2698884` … `9de7613`, plus the uncommitted Task 8b documents (Week 4 report, DQD review, README, pipeline runbook) |
| Method | 1. Evidence audit on the project folder: every Week 4 evidence status, the OMOP Parquet files counted again, numbers cross-checked between evidence files, vocabulary provenance, constraint log, run order. 2. Static audit of the documents and the Git history. 3. Unit tests and lint on a clean checkout of `origin/main` (`9de7613`) with the Task 8b documents. |
| Result | **PASS**: evidence audit 45/45, static audit clean, 133 tests passed (1 skipped), ruff 0 findings. No correction needed. |

The full end-to-end chain also ran on 2026-12-04 after the vocabulary refresh (vocabulary load 12:44 UTC → DQD
13:55 UTC); the reconciliation compares 3 rebuilds from the same code and inputs (identical).

## 1. Evidence audit (project folder, read-only)

| Check | Result |
| --- | --- |
| Status of 13 Week 4 evidence files (mapping specs, OMOP build, reconciliation, DQD, bundle verification, vocabulary load and both validations, custom mappings, snapshot, mapping rate, Silver, Usagi review) | 13/13 PASS or RAN; no FAIL row |
| OMOP Parquet counted again (DuckDB) = build evidence (Parquet column) = build evidence (PostgreSQL column), 12 tables | 12/12 equal; 144,375 rows |
| Reconciliation | 36/36 PASS; its row counts for 6 event tables = the Parquet counts |
| Mapping-rate projection = build | condition rows 3,945 and concept_id 0 41 in both |
| Specs | 12/12 `tested`, gate PASS |
| DataQualityDashboard | 38 failed, 0 errors; the review explains all 38 (numbers 1–38) |
| Achilles | 310 analyses; result rows below 5: 0; unexpected error reports: 0 |
| Vocabulary provenance | registry SHA-256 `d7b5fe84…` = bundle evidence (PASS, folder `vocab/athena_v20260829_onc`); load from `/vocab/athena_v20260829_onc`; post-keys validation PASS |
| Constraints after the refresh | log: vocab FK 22 and cdm_mimic FK 156/156 restored |
| Run order | vocabulary load 12:44 < custom map 13:38 < snapshot 13:39 < mapping rate 13:39 < build 13:48 < reconciliation 13:52 < DQD 13:55 (UTC) |
| Build input | the build used the latest vocabulary snapshot (run `20261204T133812Z-5472f27b`) |
| Working tree vs `HEAD` (`git hash-object`, no index refresh) | only the 4 Task 8b documents differ; `origin/main` = `HEAD` = `9de7613` |

## 2. Static audit

| Check | Method | Result |
| --- | --- | --- |
| Report numbers | Every number of 3+ digits in the Week 4 report looked up in the committed evidence, configs, specs, DQD review and earlier reports | 51 numbers, all found (133,344,754 is the Week 2 vocabulary size, in the Week 2 report) |
| Data in Git | `git log --all --name-only` searched for Parquet, `csv.gz`, `json.gz`, zip, xlsx, jsonl, `data/` files, `.env`, error reports | none in the whole history (`data/` holds only `.gitkeep` files) |
| Committed CSV files | content of the 9 tracked CSV files | OHDSI/MIMIC mapping files (Apache-2.0), the custom map and the Usagi record (23 codes, all UNMATCHED, target 0); no patient-level data |
| Local data stays local | `git check-ignore` on 11 paths (`.env`, Bronze, Silver, OMOP, run manifests, OHDSI output, the new vocabulary folder, Rabbit-in-a-Hat specs incl. the counts-free copy, Usagi input, the hand-off file) | 11/11 ignored |
| Secrets | `git grep` for password, secret, key and token assignments | none (one generated password in `scripts/init_env.py`, written only to the git-ignored `.env`) |
| Paths named in the documents | 169 repository paths in backticks in the report, DQD review, README and 3 runbooks | all exist, except local-only files (vocabulary CSVs, generated specs, Usagi files, run lineage) |
| Unit tests | full suite in a Spark 3.5 sandbox on the checkout | 133 passed, 1 skipped (PostgreSQL load test, needs `OMOP_TEST_PG=1`) |
| Lint | ruff 0.17.6 on `src`, `scripts`, `tests` | 0 findings |
| Rabbit-in-a-Hat images | IHDR + IDAT of the 37 PNGs in the project folder vs the generator output | identical; the project copies carry an added C2PA chunk (report section 7) |
