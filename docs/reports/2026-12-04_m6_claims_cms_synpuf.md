# Milestone 6 report: CMS DE-SynPUF claims → OMOP CDM, reconciliation, OHDSI quality tools and the T2DM analysis on claims

| Item | Value |
| --- | --- |
| Period | 2026-12-04 to 2026-12-05, Phase C (Milestone 6; called Week 6 in older documents) |
| Roles | Claude (AI assistant) wrote the code, the 16 claims specs and the documents and made the ADR-007 decisions under the project owner's blanket approval of 2026-12-04; no item-by-item owner review is recorded. The CPT-4 licence is left to the owner (C-4). See `docs/project_roles.md` |
| Repository | `enterprise-healthcare-omop-rwe`, branch `main` |
| Commits | `741e90e` (Task 1); `cd1e4b8`, `2f3b75d` (Task 2); `a2fce28`, `12166c3`, `cde7dfc` (Task 3); `872fe82`, `c242252` (Task 4); `3ac0887`, `4232223` (Task 5 code), plus the commit that adds this report |
| Status | Tasks 1–5 complete. Everything ran on the local Docker stack (PostgreSQL 16, Spark container, `omop-hades`, WebAPI and ATLAS) on the project machine. Nothing is deployed on AWS. |
| Data | CMS DE-SynPUF Sample 1 (synthetic, public use) and the ETL-CMS `DE_0` test fixture (2 synthetic beneficiaries) |

Every number in this report is copied from a committed evidence file under `docs/evidence/`. Claims data, the CDM
rows, the marts and the vocabulary files stay local.

## 1. Summary

- A second source and a second CDM: DE-SynPUF Sample 1 (8 files, 11,494,963 rows) goes Bronze → Silver → `cdm_synpuf`
  (16 tables, 63,041,898 rows) with the Week 3–4 framework, 16 reviewed mapping specs and ADR-007.
- Three independent checks of the claims ETL: a golden test against ETL-CMS's hand-coded expected output (every
  difference explained), a full restatement of the ETL in SQL (0 rows differ in each of the 16 tables) and strict
  primary and foreign keys on all 63 million rows.
- OHDSI tools on claims: Achilles, DataQualityDashboard (159 failed checks, each explained, 0 errors), WebAPI source
  `SYNPUF` next to `MIMIC`, and the Week 5 Type 2 diabetes cohort and report run unchanged on both CDMs.
- Two ETL defects were found by these checks and fixed with versioned spec changes (CV-3 1.1.0, CO-1 1.1.0).

## 2. Delivery by task

| Task | Delivered | Gate | Commits | Evidence |
| --- | --- | --- | --- | --- |
| 1. Bronze and Silver | Archive ingestion (single CSV per zip, CRC checked); Silver contract for 8 tables, 545 columns, 36 rules | Bronze 8/8 = Week 1 counts and SHA-256; Silver 8/8 PASS, 0 quarantined | `741e90e` | `bronze_cms_desynpuf_sample1.md`, `silver_cms_desynpuf_sample1.md` |
| 2. Claims ETL | ADR-007; 16 specs; `omop.claims`, `omop.claims_build` (Spark), persistent key maps; golden test `quality.golden_cms` | Specs 16/16; build gates; golden test with every difference explained | `cd1e4b8`, `2f3b75d` | `mapping_specs_cms_desynpuf_sample1.md`, `omop_cdm_synpuf_de0.md`, `golden_etl_cms_de0.md`, `omop_cdm_synpuf.md` |
| 3. Reconciliation | `quality.reconcile_cms`: the ETL restated in PostgreSQL SQL on the staging schema; CV-3 1.1.0 | 20/20 | `a2fce28`, `12166c3`, `cde7dfc` | `reconciliation_cms_desynpuf_sample1.md` |
| 4. Constraints and OHDSI quality | Keys, indices and foreign keys on `cdm_synpuf`; Achilles; DataQualityDashboard with a review; CO-1 1.1.0 | 23/23, 49/49, 156/156; Achilles PASS; DQD 0 errors, every failure explained | `872fe82`, `c242252` | `cdm_ddl_execution_log.md`, `dqd_cdm_synpuf.md`, `docs/quality/dqd_cdm_synpuf_review.md` |
| 5. WebAPI, cohort and RWE on claims | `--source` for `setup_webapi.py`, `cohorts.py`, `rwe_t2dm.py`; source-neutral cohort definition; mart staged in temporary tables | WebAPI 9/9 on both sources; cohort 0/0 differences on both; RWE checks 6/6 on both | `3ac0887`, `4232223`, report commit | `webapi_atlas_synpuf.md`, `cohort_t2dm_synpuf.md`, `rwe_t2dm_synpuf.md`, `docs/analysis/rwe_t2dm_synpuf.md` |

## 3. Key results

| Area | Result |
| --- | --- |
| Bronze | 8/8 files PASS: 116,352 / 114,538 / 112,754 beneficiaries (2008–2010), 66,773 inpatient, 790,790 outpatient, 2,370,667 + 2,370,668 carrier, 5,552,421 Part D rows = Week 1 counts; SHA-256 = download manifest |
| Silver | 8/8 PASS, 0 rows quarantined; warnings (kept rows, flagged): inpatient 345, outpatient 11,565, Part D 350,987 |
| Golden test (`DE_0`) | PASS: persons, visit dates and death equal; 8 rows differ, all explained (a typo and a lost leading zero in the hand-coded file, outpatient admitting diagnoses that ETL-CMS's Python ETL also maps, an observation-period rule); of the shared event facts 41/43 in the same table, 31/43 with the same concept (CPT-4 not loaded, 11-year-newer vocabulary) |
| CDM `cdm_synpuf` | 16 tables, 63,041,898 rows, PostgreSQL = Parquet for every table: person 116,352; observation_period 124,671; visit_occurrence 5,535,832; condition_occurrence 16,092,043; procedure_occurrence 10,592,238; drug_exposure 6,044,472; condition_era 15,174,459; drug_era 6,315,134 |
| Mapping | Diagnoses: standard concept for 99.95% of 18,382,672 event rows; NDC 99.56%; ICD-9 procedures 99.72%; HCPCS field 11.29% (CPT-4 codes stay at concept 0) |
| Repeatability | Rebuild from the committed code (Task 2): the 15 data tables kept their fingerprints; after CO-1 1.1.0 (Task 4) the 14 tables other than observation_period kept theirs |
| Reconciliation | 20/20: staging rows 11,494,963 and persons 116,352 = Week 1; 0 rows differ in each of the 16 tables; copies (build fingerprint, Parquet, PostgreSQL) equal |
| Constraints | 23 primary keys (16 s), 49 indices (113 s), 156 foreign keys validated on every row (90 s), built in bulk after the load |
| Achilles | 1.7.2: 350 analyses, 1,404,314 result rows, none below the small-cell count 5 |
| DataQualityDashboard | 2.9.1: 2,384 checks, 2,225 passed, 159 failed, 0 errors. 154 sex-plausibility failures from the synthesis, 3 procedure completeness failures from CPT-4, 1 vocabulary table, 68 persons without observable time |
| WebAPI `SYNPUF` | 9/9: persons 116,352 (WebAPI = SQL); Type 2 diabetes records 350,336 (WebAPI = SQL); least privilege on `cdm_synpuf` |
| Cohort on claims | 67,667 persons; WebAPI = second SQL implementation (0/0); 28 s. On MIMIC, unchanged: 29 persons, 0/0 |
| RWE on claims | 6/6 checks; median follow-up 889 days; index visit outpatient 94.9%; A10 dispensing 49.0%; HbA1c not measurable (no labs, no CPT-4); details `docs/analysis/rwe_t2dm_synpuf.md` |
| Tests | 168 passed, 2 skipped: two integration tests need a throwaway PostgreSQL (the reconciliation one passed against one in the development sandbox) |

## 4. Decisions

| Id | Decision | Where |
| --- | --- | --- |
| C-1 | Claims ETL decisions CK-1 to CT-1: persistent key maps, latest-year person, enrollment-based observation periods, the ETL-CMS visit key with roll-up into inpatient stays, domain routing by the target concept, Part D end date from days supply, golden test | ADR-007 |
| C-2 | CV-3 1.1.0: one visit per claim; every segment carries the claim's dates, provider number and NPI | ADR-007, specs 1.1.0 |
| C-3 | CO-1 1.1.0: a drug exposure adds its dispensing date to the observation periods, not its inferred supply end | ADR-007, spec `observation_period` 1.1.0 |
| C-4 | No CPT-4 without a licence: CPT-4 codes keep concept 0 with their source value; the licence is the project owner's decision | ADR-007 |
| C-5 | Persons with neither an enrolled month nor an event keep their person row and get no observation period (no invented time) | `docs/quality/dqd_cdm_synpuf_review.md` |
| C-6 | Large rebuilds take the constraints off and put them back in bulk (all foreign keys still validated) | `docs/runbooks/pipeline_cms_desynpuf.md` |
| C-7 | One cohort definition, generated on every source; one mart and report script with `--source`, one mart table per source | `docs/runbooks/atlas_webapi.md`, `scripts/rwe_t2dm.py` |

## 5. Problems and fixes

| Problem | Cause | Fix |
| --- | --- | --- |
| Silver on Sample 1: Spark JVM killed on `carrier_claims_a` | 5 GB heap in a 6 GB container while WebAPI ran | 4 GB heap, 64 shuffle partitions, `local[4]`, WebAPI stopped during Spark runs (runbook) |
| Claims build out of memory (before the first run) | cached DataFrames kept very large query plans | intermediates written to Parquet in the run's work directory |
| Second visit for 48 inpatient and 7,655 outpatient claims | segment 2 naming another provider number (found while writing the SQL reconciliation) | CV-3 1.1.0 |
| Rebuild check failed on `cdm_source` | `cdm_etl_reference` records the git commit of the run, by design | compare the data tables only |
| Runbook: `--profile atlas stop` without service names | stops `omop-postgres` too | name the services |
| Reconciliation: "could not resize shared memory segment" | Parallel Hash joins needed more than the 1 GB `/dev/shm` | `work_mem` 64MB, `enable_parallel_hash` off |
| DQD: 624 observation periods end more than 60 days after death; 21,910 periods end after 2010-12-31 | inferred drug supply ends extended the periods | CO-1 1.1.0 (now 0 after death) |
| RWE mart ran for more than 80 minutes on 67,667 persons | one statement with common table expressions: no statistics or indices, every drug exposure expanded over `concept_ancestor` | temporary tables with keys and statistics; 24 seconds; same rows as before on the test database |

## 6. Limits

- DE-SynPUF is synthetic: the counts describe the file, not Medicare beneficiaries; sex and diagnoses are not linked.
- CPT-4 is not loaded: 92.96% of procedure rows have concept 0, and HbA1c testing cannot be identified on claims.
- Codes whose standard concept is in the Episode (8,257 rows) or Provider (72) domain are not written (no target
  table in this ETL; ETL-CMS also skips them).
- WebAPI runs without authentication on 127.0.0.1 (ADR-005).

## 7. Next

Phase D (Week 7): AWS — S3 for Bronze/Silver, Glue jobs from the same Spark code, Glue Data Catalog, Redshift for
Gold, Terraform, IAM, KMS, CloudTrail. It needs an AWS account and the project owner's approval of costs first.
