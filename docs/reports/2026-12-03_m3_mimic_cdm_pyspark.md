# Milestone 3 report: MIMIC-IV Demo → OMOP CDM 5.4 with PySpark (Bronze, Silver, OMOP, reconciliation, OHDSI data quality)

| Item | Value |
| --- | --- |
| Period | 2026-12-03 (plan approved 09:51 IST; last task commit 14:53 IST; Milestone 3, called Week 3 in older documents) |
| Roles | Claude (AI assistant) wrote the code and documents; the project owner approved the plan and the OBSERVATION_PERIOD and CDM_SOURCE spec decisions (commit `5df1f78`). See `docs/project_roles.md` |
| Repository | `enterprise-healthcare-omop-rwe`, branch `main` |
| Commits | `2c99925` … `af9580d`, plus the Task 7 commit that adds this report (see `git log`) |
| Status | Tasks 1–7 complete; everything below ran on the local Docker stack (Spark container, PostgreSQL 16, `omop-hades`). Nothing is deployed on AWS. |
| Validation | PASS: static audit and an end-to-end rerun from the pipeline runbook with identical data fingerprints (`docs/evidence/week_3_validation.md`) |

Every number in this report is copied from a committed evidence file under `docs/evidence/`, except the test and
lint counts, which come from the Task 7 verification run on the project machine (section 3). Healthcare data,
the Parquet layers, run manifests, vocabulary files and OHDSI tool output are kept local and git-ignored.

## 1. Summary

- A configuration-driven PySpark pipeline for MIMIC-IV Demo 2.2: landing → Bronze → Silver → OMOP CDM 5.4
  `cdm_mimic` (Parquet and PostgreSQL). Each step has a run id, a run manifest, gates and an evidence file; the run
  order is in `docs/runbooks/pipeline_mimic_iv_demo.md`.
- Bronze: 31/31 files, 1,398,500 rows = Week 1 counts, SHA-256 = download manifest; a rerun skips all 31 unchanged
  files.
- Silver: `patients`, `admissions`, `diagnoses_icd` typed by the official mimic-code DDL: 100 / 275 / 4,506 rows,
  quarantine 0, 1 warning. Vocabulary snapshot: 117,837 ICD concepts and 149,951 'Maps to' rows = PostgreSQL.
- OMOP: five tables from five mapping specs, now v1.0.0 `tested`: CDM_SOURCE 1, PERSON 100, OBSERVATION_PERIOD 100,
  VISIT_OCCURRENCE 275, CONDITION_OCCURRENCE 3,958. 21/21 gates; PK 23/23, indices 49/49, FK 156/156 strict; a
  rebuild gives the same fingerprints.
- Reconciliation: 19/19 checks, including a second implementation in SQL compared row by row. The Week 2
  projection is reproduced exactly (3,958 condition rows, 54 with concept_id 0, 816 rows routed to other domains,
  268 one-to-many extras).
- OHDSI data quality: Achilles 1.7.2 (231 analyses, no result row below 5) and DataQualityDashboard 2.9.1 (2,384
  checks, 21 failed, 0 errors); every failure is explained.
- Rabbit-in-a-Hat design regenerated from the tested specs: 6 table arrows, 47 field arrows (OBSERVATION_PERIOD
  added).

## 2. Delivery by task

| Task | Delivered | Gate | Commits | Evidence |
| --- | --- | --- | --- | --- |
| 1. ETL framework | `src/omop_lakehouse`: Spark session (UTC, ANSI, Glue 5.1 versions), run id + JSON logs + run manifest, YAML spec loader and spec-driven lookups, JDBC from `.env`; pytest in the Spark container | 33 unit tests PASS at that commit (38 today), ruff clean | `2c99925` | `tests/unit/`, README |
| 2. Bronze | Landing `csv.gz` → Parquet, every column as text as received + `_source_file`, `_source_sha256`, `_ingested_at`; SHA-256 ledger: a file already in the ledger is skipped, a changed file becomes a new batch | 31/31 PASS: rows = Week 1, SHA-256 = manifest; rerun skipped 31/31 | `f83ea18` | `bronze_mimic_iv_demo.md` |
| 3. Silver | Schema contract and strict typing (`try_cast`, `try_to_timestamp`), required columns, exact duplicates, key conflicts, foreign keys, rules; quarantine with reasons; staged publish; vocabulary snapshot (ICD9CM, ICD10CM, 'Maps to') as Parquet | silver + quarantine = bronze, quarantine ≤ 1%; snapshot Parquet = PostgreSQL | `d96ef46` | `silver_mimic_iv_demo.md`, `vocab_snapshot.md` |
| 4. OMOP transforms | OBSERVATION_PERIOD and CDM_SOURCE specs reviewed (6 decisions approved); transforms for 5 tables, rules read from the specs, CDM DDL as the output contract; deterministic IDs; gates before publish; PostgreSQL reload in foreign-key order | 21/21 gates; PK 23/23, indices 49/49, FK 156/156 strict; rebuild = same fingerprints | `5df1f78`, `d176b40` | `omop_cdm_mimic.md`, `cdm_ddl_execution_log.md`, `docs/runbooks/cdm_ddl_execution_order.md` |
| 5. Reconciliation | Expected values from Week 1–2 evidence; the CDM recomputed in SQL from the staging schema `src_mimic` and compared with `EXCEPT ALL` both ways; copies and reruns by fingerprint; specs → `tested` | 19/19 checks | `a3cb07e` | `reconciliation_mimic_iv_demo.md` |
| 6. Data quality | `omop-hades` image (official `ohdsi/broadsea-hades:1.19.0` pinned by digest + DataQualityDashboard 2.9.1); R scripts for Achilles and DQD; evidence report with small counts masked; review of every failure | DQD errors 0; Achilles complete, 0 unexpected error reports | `af9580d` | `dqd_cdm_mimic.md`, `docs/quality/dqd_cdm_mimic_review.md` |
| 7. Report and design | This report; pipeline runbook; Rabbit-in-a-Hat regenerated and exported; README updated | lint 0 findings; unit tests pass; export sanitized | Task 7 commit | this file, `docs/runbooks/pipeline_mimic_iv_demo.md`, `mappings/rabbit_in_a_hat/mimic_iv_demo_md/` |

## 3. Key results

| Area | Result |
| --- | --- |
| Bronze | 31 files, 1,398,500 rows; SHA-256 match 31/31; rerun: 31/31 skipped (already in the ledger) |
| Silver | patients 100, admissions 275, diagnoses_icd 4,506; quarantine 0 in every table; 1 warning (ADM-W4: ED registration after admission); a rerun gives the same fingerprints |
| Vocabulary snapshot | Release `v5.0 29-AUG-26`. ICD10CM 100,273 concepts (98,059 valid and mapped, 788 invalid but mapped); ICD9CM 17,564 (17,528 valid and mapped, 12 invalid but mapped); 149,951 'Maps to' rows |
| OMOP rows (Parquet = PostgreSQL) | cdm_source 1, person 100, observation_period 100, visit_occurrence 275, condition_occurrence 3,958 |
| Condition routing | 4,506 source rows = 3,958 written + 816 routed − 268 one-to-many extras; routed: Observation 744, Procedure 36, Measurement 32, Episode 4; condition_concept_id 0: 54 rows (1.36%); every source row has a source concept (ICD10CM 2,313, ICD9CM 2,193) |
| Lookup coverage | 0 source values without a rule for gender, race, ethnicity, admitted_from, discharged_to |
| Constraints | PK 23/23; indices 49/49 (71 statements including `CLUSTER`); FK 156/156 validated (`strict`: every concept ID exists in `vocab.concept`, no orphan inside the CDM) |
| Reconciliation | 19/19: 10 expected values, 7 SQL comparisons with 0 differences (IDs, values, dates, mapping, ID order, observation periods, vocabulary version), copies identical, rebuilds identical (2 compared after the validation rerun) |
| Achilles | 1.7.2: 231 analyses, 951 result rows, 151 distribution rows; small-cell count 5, rows below it 0; unexpected error reports 0; 17 s |
| DataQualityDashboard | 2.9.1: 2,384 checks: 727 passed, 21 failed, 1,636 not applicable, 0 errors (DQD's overview counts not-applicable checks as passed: 99.12%); 106 s |
| DQD failures | 7 completeness: CDM tables not built yet; 2 completeness: admitted_from 6.91% and discharged_to 8.15% concept_id 0 (threshold 5%) by spec decision; 1 conformance: DRUG_STRENGTH.ingredient_concept_id `fkClass`, 3,587 rows (0.12%), vocabulary content; 11 plausibility: `plausibleValueHigh` on dates, because MIMIC shifts dates into 2100–2200 |
| Rabbit-in-a-Hat | 6 table arrows (1 added: admissions → observation_period), 47 field arrows, all from the YAML specs; Markdown export sanitized (no data values) |
| Tests and lint | pytest in the Spark container: 98 tests, 97 passed, 1 skipped (the PostgreSQL load test, which runs with `OMOP_TEST_PG=1`). By area: framework 38, Bronze 10, Silver 11, vocabulary snapshot 5, OMOP 18 (transforms 12, build 6), reconciliation 6, DQD report 10. ruff 0.17.6 on `scripts`, `src`, `tests`: 0 findings |

## 4. Implementation status

| Capability | Implemented | Tested | Run locally | Deployed on AWS |
| --- | --- | --- | --- | --- |
| ETL framework (session, run manifest, logs, specs, JDBC) | Yes | Yes | Yes | No |
| Bronze ingestion with SHA-256 ledger (MIMIC-IV Demo) | Yes | Yes | Yes | No |
| Silver with quarantine (patients, admissions, diagnoses_icd) | Yes | Yes | Yes | No |
| Vocabulary snapshot | Yes | Yes | Yes | No |
| OMOP CDM_SOURCE, PERSON, OBSERVATION_PERIOD, VISIT_OCCURRENCE, CONDITION_OCCURRENCE | Yes | Yes | Yes | No |
| Reconciliation (expected values, second SQL implementation, copies, reruns) | Yes | Yes | Yes | No |
| Achilles and DataQualityDashboard on `cdm_mimic` | Yes | Yes (evidence report unit tests; tool runs reviewed) | Yes | No |
| Rabbit-in-a-Hat design generated from the specs | Yes | Yes | Yes | No |
| Row-level incremental loads (CDC merge, late-arriving records) | No: Bronze detects changed files; Silver and OMOP rebuild in full on every run (idempotent) | — | — | No |
| OMOP OBSERVATION, PROCEDURE_OCCURRENCE, MEASUREMENT, DRUG_EXPOSURE, DEATH and eras | No | — | — | No |
| Claims ETL (CMS DE-SynPUF) | No | — | — | No |
| ATLAS / WebAPI, Type 2 diabetes cohort, RWE analytics | No | — | — | No |
| AWS (S3, Glue, Redshift, Terraform) | No | — | — | No |

## 5. Data protection controls applied

- Nothing derived from the data is committed: `data/` (Bronze, Silver, quarantine, OMOP Parquet, run manifests,
  vocabulary snapshot, OHDSI tool output) is git-ignored. Evidence files hold counts, hashes and fingerprints only.
- Rejected rows stay in the local quarantine with their reasons; the evidence reports only how many rows each check
  flagged.
- Achilles runs with small-cell count 5, and its summary checks that no result row below 5 remains. The DQD evidence
  shows counts from 1 to 4 as `<5`. The DQD result file (row counts and check SQL) stays local.
- The R scripts work inside their git-ignored output folders, and DatabaseConnector error reports (which can contain
  SQL) are git-ignored; the R scripts accept only plain lowercase SQL identifiers as schema names.
- Credentials only in the git-ignored `.env`, passed to the Spark and `omop-hades` containers by `env_file`; the
  `omop-hades` container publishes no port, and the database port stays bound to 127.0.0.1.
- Supply chain: the R image is pinned by digest, and DataQualityDashboard is installed from its release tag commit,
  with the version and commit checked during the image build.
- The Rabbit-in-a-Hat export is sanitized before commit (most-frequent-value column removed).
- Scope of small-count masking: it applies to OHDSI tool output and scan reports. The ETL evidence reports row
  counts per check and per domain without patient attributes or codes (for example, 1 admission flagged by
  ADM-W4, 4 diagnosis rows routed to Episode).

These are engineering controls for a portfolio project on open data; they are not a HIPAA compliance claim.

## 6. Decisions

| Decision | Where |
| --- | --- |
| Bronze keeps every column as text as received; types are parsed in Silver, so a type problem never loses a source row | `config/lakehouse/bronze.yaml`, `config/lakehouse/silver.yaml` |
| Change capture at file level with a SHA-256 ledger (simulated CDC: the demo is a static release) | `src/omop_lakehouse/ingestion/bronze.py` |
| Silver types, keys and foreign keys from the official mimic-code DDL (commit `e3e0310d`); quarantine on parse failure, missing required value, duplicate, key conflict, orphan, ADM-1 and DX-1; warnings never block; gate quarantine ≤ 1% | `config/lakehouse/silver.yaml` |
| Spark parses times with `timeParserPolicy=CORRECTED` and `try_*` functions, so a bad value becomes NULL and is quarantined instead of failing the job | `src/omop_lakehouse/common/spark.py` |
| The OMOP build reads a vocabulary snapshot pinned to one release (Parquet), not the live database | `src/omop_lakehouse/silver/vocab_snapshot.py` |
| Source keys as IDs where they exist (person_id = subject_id, visit_occurrence_id = hadm_id, observation_period_id = person_id); condition_occurrence_id numbered from sort keys (decision C-1), so a rerun gives the same IDs | specs, `src/omop_lakehouse/omop/transforms.py` |
| Gates before publish; staged Parquet write, then folder swap; PostgreSQL reload: one `TRUNCATE` of every `cdm_mimic` table (one transaction), then inserts parents before children, then row counts compared with the Parquet files. The reload as a whole is not atomic (see open items) | `src/omop_lakehouse/omop/build.py`, `src/omop_lakehouse/common/publish.py`, DDL runbook |
| OBSERVATION_PERIOD: one period per person from the earliest to the latest event date over the person's visits and conditions, id = person_id, type 32828 (O-1 to O-3) | `config/mappings/mimic_iv_demo/observation_period.yaml` |
| CDM_SOURCE: holder = repository owner, ETL reference = repository URL + commit, source release 2023-01-31, CDM release date = run date (CS-1 to CS-3) | `config/mappings/mimic_iv_demo/cdm_source.yaml` |
| A spec becomes `tested` only after the reconciliation passes | specs, `quality/reconcile.py` |
| OHDSI runtime: official `ohdsi/broadsea-hades:1.19.0` (HADES 2025Q3) pinned by digest, with DataQualityDashboard 2.8.0 replaced by 2.9.1 | ADR-003, `docker/hades/Dockerfile` |
| DQD `cohortDatabaseSchema` = the CDM schema (the CDM DDL creates COHORT and COHORT_DEFINITION there) | `ohdsi/dqd/run_dqd.R` |
| OBSERVATION spec (Week 3 stretch) moved to Week 4 | this report |

## 7. Findings

- The ETL and the independent SQL implementation both reproduce the Week 2 projection exactly, and DQD reports the
  same concept_id 0 count (54 rows, 1.36%).
- One admission has its ED registration after the admission time (ADM-W4); the visit start uses the earlier time.
- 788 deprecated or updated ICD10CM concepts and 12 ICD9CM concepts still have a valid 'Maps to'; the condition spec
  matches source codes whatever their validity.
- `ohdsi/broadsea-hades:1.23.0` (HADES 2026Q3) is not published on Docker Hub; `latest` = `1.19.0`, which ships
  DataQualityDashboard 2.8.0 with the vocabulary-outside-the-CDM bug fixed in 2.8.1.
- DataQualityDashboard 2.9.1 looks for COHORT tables in `cohortDatabaseSchema` (default: the results schema): 46
  errors until the CDM schema was passed.
- The two `admitted_from` / `discharged_to` failures follow from the Week 2 decision to keep five OHDSI reference
  targets that are not Visit-domain concepts at 0; a spec 1.1.0 could map them to valid Visit concepts.
- The DRUG_STRENGTH `fkClass` failure is in the Athena vocabulary content, not in data written by this ETL.

## 8. Problems found and fixed

| Problem | Cause | Fix |
| --- | --- | --- |
| Spark ignored the staged Silver output | Temporary folders started with "." (hidden for Spark) | Staging under `_staging/<run id>/<table>`, published by folder swap |
| `try_to_timestamp` raised an error instead of returning NULL | Spark's default parser policy | `timeParserPolicy=CORRECTED` in the session |
| Vocabulary summary showed more mapped than valid ICD10CM concepts | Invalid concepts can still be mapped | Split into "valid and mapped" and "invalid but mapped" |
| Spec rules such as "constant (decision O-3)" were rejected | The loader compared the whole rule text | Only the first word decides the rule type |
| Possible time shift when IDs were assigned | Timestamps passed through Python (time zone and daylight saving) | Only the sort keys go through Python; timestamps stay in Spark |
| `ohdsi/broadsea-hades:1.23.0` not found | Tag not published | Official `1.19.0` pinned by digest + DQD 2.9.1 layer |
| DQD: 46 errors `relation results.cohort does not exist` | `cohortDatabaseSchema` default | `cohortDatabaseSchema = cdm` |
| `errorReportSql.txt` in the repository root after Achilles | DatabaseConnector writes it to the working folder (expected index drop on a first run) | Scripts work inside their output folders; expected and unexpected error reports counted apart; `.gitignore` rule |
| DQD evidence report crashed | DQD's JSON stores single values as one-element lists | `scalar()` unboxes them |
| Rabbit-in-a-Hat Markdown export failed (`FileNotFoundException …\md_files\image1.png`) or landed in a hidden sub-folder | The save dialog keeps the opened spec's file name; the output folder is *Look in* + *File name* (`RabbitInAHatMain.choosePath`) | Type the folder name `mimic_iv_demo_md` in *File name* (mapping runbook, step 7) |

## 9. Open items for Week 4 (plan not yet approved)

1. MIMIC OBSERVATION spec and ETL (744 diagnosis rows already route there), then PROCEDURE_OCCURRENCE, MEASUREMENT
   (LOINC) and DRUG_EXPOSURE (RxNorm), then CONDITION_ERA and DRUG_ERA; the 7 DQD completeness failures close as
   these tables are built.
2. Usagi review of the 23 diagnosis codes without a standard 'Maps to'.
3. CMS DE-SynPUF claims specs and ETL, golden-tested against the ETL-CMS DE_0 fixture.
4. Decide on spec 1.1.0 for `admitted_from` / `discharged_to`.
5. A results schema per CDM once a second CDM exists (Achilles and DQD results of `cdm_mimic` are in `results`).
6. LICENSE file and OHDSI DDL attribution before the repository is made public.
7. ADR comparing AWS Glue 5.1 and 6.0 before AWS work.
8. `docs/evidence/cdm_ddl_execution_log.md` gets CRLF line endings on Windows (Git normalizes them on commit).
9. Make the PostgreSQL reload atomic: today the `TRUNCATE` commits before Spark's JDBC inserts, so a load that fails
   halfway leaves `cdm_mimic` partly filled until the next successful run (the Parquet copy is never affected).
   Options: load into a shadow schema and swap it in, or insert through one JDBC transaction.

## 10. Overall status estimate

Method: the 16 final deliverables of the project brief, done = 1, partial = 0.5, not started = 0. This is an
estimate, not a measurement.

| State | Deliverables |
| --- | --- |
| Partial (11) | enterprise architecture (local layers only), healthcare data ingestion, source-to-target mapping, OMOP CDM implementation, terminology mapping, Python/PySpark ETL, data quality reports, OHDSI tooling, automated tests, GitHub-ready repository, technical documentation |
| Not started (5) | AWS implementation, ATLAS cohort, RWE analytics, security documentation (controls are listed in the weekly reports; no security document yet), interview preparation |

About 35% complete (Week 3 start: 25–30%).

## 11. Week 3 commits

| Commit | Date (IST) | Subject |
| --- | --- | --- |
| `2c99925` | 2026-12-03 11:51 | Task 1: ETL framework and unit tests |
| `f83ea18` | 2026-12-03 12:09 | Task 2: Bronze ingestion for MIMIC-IV Demo |
| `d96ef46` | 2026-12-03 12:47 | Task 3: Silver layer and vocabulary snapshot for MIMIC-IV Demo |
| `5df1f78` | 2026-12-03 12:53 | Task 4: OBSERVATION_PERIOD and CDM_SOURCE specs reviewed (v1.0.0) |
| `d176b40` | 2026-12-03 13:44 | Task 4: OMOP CDM 5.4 build for cdm_mimic |
| `a3cb07e` | 2026-12-03 14:08 | Task 5: reconciliation of cdm_mimic; specs tested |
| `af9580d` | 2026-12-03 14:53 | Task 6: Achilles and DataQualityDashboard on cdm_mimic |
