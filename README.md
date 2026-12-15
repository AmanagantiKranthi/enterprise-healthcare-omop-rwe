# Enterprise Healthcare Lakehouse – OMOP CDM v5.4 & Real-World Evidence

An end-to-end healthcare data engineering project: raw EHR and claims data move through
Bronze → Silver → OMOP CDM v5.4 → data quality gate → Gold, with OHDSI tools
(Athena, WhiteRabbit, Rabbit-in-a-Hat, Usagi, Achilles, DataQualityDashboard, ATLAS) and an
AWS deployment path (S3, Glue, Glue Data Catalog, Redshift, Terraform).

[![ci](https://github.com/AmanagantiKranthi/enterprise-healthcare-omop-rwe/actions/workflows/ci.yml/badge.svg)](https://github.com/AmanagantiKranthi/enterprise-healthcare-omop-rwe/actions/workflows/ci.yml)

> Status: **Milestones 1–8 complete** (2026-12-02 to 2026-12-15). The AWS deployment ran from 2026-12-05 and was
> removed on 2026-12-15; its evidence stays. Milestone reports: `docs/reports/`. Built with an AI
> assistant (Claude); who decided, wrote and reviewed what: `docs/project_roles.md`. A portfolio project on open,
> de-identified and synthetic data: no PHI, and no HIPAA compliance claim (`docs/security/security_and_privacy.md`).

## At a glance

| Area | What is here |
| --- | --- |
| Sources | MIMIC-IV Clinical Database Demo 2.2 (EHR, de-identified, 100 patients) and the same patients as FHIR R4 (MIMIC-IV Demo on FHIR 2.1.0); CMS DE-SynPUF Sample 1 (claims, synthetic, 116,352 beneficiaries); Athena vocabularies (release v5.0 29-AUG-26, 137 million rows, no CPT-4) |
| OMOP CDM 5.4 | `cdm_mimic` and `cdm_mimic_fhir` (12 tables each: the same patients from CSV and from FHIR) and `cdm_synpuf` (16 tables, 63 million rows), built with PySpark from versioned source-to-target specs (`config/mappings/`) |
| Proof the ETL is right | Each ETL restated independently in SQL and compared row by row (0 rows differ); the CSV-built and FHIR-built CDMs reconciled row by row (0 unexplained rows, each difference traced to a decision or a source difference); golden test against ETL-CMS; strict primary and foreign keys; Achilles and DataQualityDashboard with every failure explained |
| OHDSI tools | WhiteRabbit, Rabbit-in-a-Hat (generated from the specs), Usagi, Athena, Achilles, DataQualityDashboard, WebAPI and ATLAS |
| RWE | Type 2 diabetes cohort as code (CIRCE JSON in Git, generated through WebAPI, checked by a second SQL implementation); descriptive Gold mart and report with small-cell suppression |
| AWS | Terraform in `ap-south-1`: S3 per layer with KMS, Glue 5.1 Flex running the same code, Redshift Serverless Gold warehouse, CloudTrail, alerts; every AWS output equalled the local build; deployed 2026-12-05, removed 2026-12-15 with `terraform destroy` (69 resources); USD 2.96 for the month to 2026-12-15 |
| Engineering | Idempotent runs with manifests and atomic publish, quarantine, persistent surrogate keys, Silver snapshots (a Silver run publishes all its tables or none; the CDM builds read one consistent snapshot) and incremental Silver tables merged by key into Delta Lake 3.3.2 (ADR-011; run on six deliveries of Sample 1 claims, with Silver and CDM equal to a full load), 329 tests passing in CI, including the PostgreSQL integration tests (atomic swap, SQL reconciliation) on a PostgreSQL 16 service; coverage floors, ruff (security rules), mypy, pip-audit, Terraform validate and a Docker image build in CI; Dagster DAG of the local pipeline (retries with backoff for transient failures, failure alerts, restart from the failed step, one pipeline run id); 11 architecture decision records |

## Architecture

```mermaid
flowchart LR
  subgraph SRC[Sources]
    M[MIMIC-IV Demo 2.2<br/>EHR CSV]
    F[MIMIC-IV Demo on FHIR<br/>FHIR R4 NDJSON]
    C[CMS DE-SynPUF<br/>claims]
    A[Athena<br/>vocabularies]
  end
  M --> B[Bronze<br/>files as received<br/>SHA-256 ledger]
  F --> B
  C --> B
  B --> S[Silver<br/>typed, rules,<br/>quarantine,<br/>FHIR adapter]
  A --> V[Vocabulary<br/>snapshot]
  S --> O[OMOP CDM 5.4<br/>cdm_mimic, cdm_mimic_fhir,<br/>cdm_synpuf]
  V --> O
  O --> Q[Quality gate<br/>reconciliation, CSV vs FHIR,<br/>golden test, Achilles, DQD]
  O --> W[WebAPI / ATLAS<br/>T2DM cohort as code]
  W --> G[Gold RWE mart<br/>suppressed report]
  O -. same code .-> AWS[AWS: S3 + KMS, Glue 5.1,<br/>Redshift Serverless,<br/>CloudTrail, alerts, Terraform]
```

Local first (Docker: PostgreSQL 16, Spark 3.5 container, OHDSI HADES, WebAPI/ATLAS), then the same pipeline on
AWS (ADR-008). The full component list and evidence for each part are in the table below.

## Repository layout

| Path | Contents |
| --- | --- |
| `config/` | Source registry with checksums, lakehouse layer settings, mapping specs (STCM), cohort definitions, quality rules |
| `src/omop_lakehouse/` | The pipeline: ingestion (Bronze), Silver, OMOP builds, quality checks, storage (local or S3) |
| `scripts/` | Command-line steps: downloads, database setup, vocabulary, WhiteRabbit/Usagi helpers, WebAPI, cohorts, RWE, AWS |
| `sql/` | Official OHDSI DDL (vendored, rendered per schema), cohort SQL, Gold marts (PostgreSQL and Redshift) |
| `infra/terraform/`, `glue_jobs/` | AWS infrastructure and the Glue entry script |
| `docker/`, `ohdsi/` | Container definitions; Achilles, DQD and ATLAS setup |
| `mappings/` | Usagi decisions, custom concepts, Rabbit-in-a-Hat design document |
| `tests/` | Unit and integration tests |
| `docs/` | ADRs, runbooks, evidence, quality reviews, analyses, reports, security, design FAQ, project roles |

## Run it

| Step | Runbook |
| --- | --- |
| 1. Environment and sources | Quick start below; `docs/environment.md` |
| 2. Databases, DDL, vocabulary | `docs/runbooks/cdm_ddl_execution_order.md` |
| 3. MIMIC demo: Bronze → Silver → CDM → quality | `docs/runbooks/pipeline_mimic_iv_demo.md` |
| 3b. MIMIC demo on FHIR → `cdm_mimic_fhir` → CSV vs FHIR reconciliation | `docs/runbooks/pipeline_mimic_iv_fhir_demo.md` |
| 4. Claims: DE-SynPUF → CDM → quality | `docs/runbooks/pipeline_cms_desynpuf.md` |
| 5. Mapping work (WhiteRabbit, Usagi, specs) | `docs/runbooks/mapping_workflow.md` |
| 6. WebAPI and ATLAS, cohort | `docs/runbooks/atlas_webapi.md` |
| 7. RWE mart and report | `docs/runbooks/rwe_t2dm.md` |
| 3–7 as one DAG: Dagster orchestrator (retries, alerts, restart from the failed step, backfill over sources) | `docs/runbooks/orchestration.md` |
| 8. AWS: infrastructure, Glue, Redshift, teardown | `infra/terraform/README.md`, `docs/runbooks/aws_glue.md`, `docs/runbooks/aws_redshift.md`, `docs/runbooks/aws_teardown.md` |

## Evidence table

| Capability | Implemented | Tested | Run locally | Deployed on AWS (2026-12-05 to 2026-12-15, then removed) | Evidence |
| --- | --- | --- | --- | --- | --- |
| Local environment inventory | Yes | — | Yes | — | `docs/environment.md` |
| Source registry with pinned checksums | Yes | Yes | Yes | — | `config/sources/source_registry.yaml` |
| Open-dataset download with SHA-256 verification | Yes | Yes: 6 sources, 0 checksum mismatches (CMS publishes no checksums: Sample 1 pinned on first download, then re-verified) | Yes | — | `scripts/fetch_sources.py`, `config/sources/source_registry.yaml` |
| Source validation and row counts | Yes | Yes: 8 of 8 reference counts match | Yes | — | `docs/evidence/source_row_counts.md` |
| MIMIC raw demo vs OHDSI OMOP demo patient overlap | Yes | Yes: 100 / 100 / 100 identical | Yes | — | `docs/evidence/mimic_patient_overlap.md` |
| Spark runtime in Docker (Python 3.11, Spark 3.5, Java 17; Glue 5.1 line: image PySpark 3.5.8, Glue 3.5.6) | Yes | Yes: smoke test 5/5 on 3.5.8 (project machine, 2026-12-15, image with the Delta Lake jars); 329 CI tests on 3.5.8 | Yes | — | `docker/spark/Dockerfile`, `docs/evidence/spark_smoke_test.md`, ADR-003 |
| Container images pinned by digest (PostgreSQL, Spark base images) | Yes | Yes: pin gate PASS; running database container on the pinned image | Yes | — | `scripts/image_pins.py`, `docs/evidence/image_pins.md`, ADR-003 |
| ETL framework `src/omop_lakehouse` (Spark session with UTC/ANSI settings, run id + JSON logs + run manifest, spec loader, spec-driven lookups, JDBC from environment) | Yes | Yes: 38 unit tests pass in the Spark container (`python3.11 -m pytest`), including every lookup value of the MIMIC specs; whole suite 98 tests: 97 pass, 1 PostgreSQL test skipped unless `OMOP_TEST_PG=1` | Yes | — | `src/omop_lakehouse/`, `tests/unit/` |
| Bronze layer: MIMIC-IV Demo landing CSV → Parquet (text as received + ingestion columns; SHA-256 ledger for idempotent, file-level change capture) | Yes | Yes: 31/31 files, 1,398,500 rows = Week 1 counts, SHA-256 = download manifest; rerun skipped 31/31; 10 bronze unit tests | Yes | — | `src/omop_lakehouse/ingestion/bronze.py`, `config/lakehouse/bronze.yaml`, `docs/evidence/bronze_mimic_iv_demo.md` |
| Silver layer: 10 MIMIC hosp tables (patients, admissions, diagnoses_icd, d_labitems, labevents, pharmacy, prescriptions, procedures_icd, hcpcsevents, drgcodes) typed by the mimic-code DDL; schema contract, required columns, key duplicates/conflicts, foreign keys, rules; quarantine with reasons; vocabulary snapshot (source concepts, 'Maps to', UCUM units, custom map, drug ingredients) as Parquet | Yes | Yes: unit tests (full suite in the Spark container before every commit); Demo: 10/10 tables = Bronze, quarantine 0, 753 RX-W1 warnings; snapshot = PostgreSQL (concept_source 1,660,178, maps_to 1,386,611, custom map 3,901, drug → ingredient 58,469) | Yes | — | `src/omop_lakehouse/silver/`, `config/lakehouse/silver.yaml`, `docs/evidence/silver_mimic_iv_demo.md`, `docs/evidence/vocab_snapshot.md` |
| OMOP CDM 5.4 `cdm_mimic` from Silver + vocabulary snapshot: 12 tables (CDM_SOURCE, PERSON, OBSERVATION_PERIOD, VISIT_OCCURRENCE, CONDITION_OCCURRENCE, PROCEDURE_OCCURRENCE, MEASUREMENT, OBSERVATION, DRUG_EXPOSURE, DEATH, CONDITION_ERA, DRUG_ERA); routing by the target's domain (D6), Device/Episode counted not written (D7); gates before publishing; atomic PostgreSQL reload through a shadow schema | Yes | Yes: Demo: 1 / 100 / 100 / 275 / 3,945 / 789 / 107,779 / 2,040 / 18,163 / 31 / 3,469 / 7,683 rows, PostgreSQL = Parquet, gates PASS; concept_id 0 under 5% in every event table; PK 23/23, FK 156/156 strict | Yes | — | `src/omop_lakehouse/omop/`, `docs/evidence/omop_cdm_mimic.md` |
| Reconciliation of `cdm_mimic`: expected values from earlier evidence (mapping-rate projection, row counts, profile); every row of every table recomputed in SQL on the COPY-loaded staging schema and compared both ways; PostgreSQL = Parquet = build fingerprints; reruns identical; specs move to tested only after it passes | Yes | Yes: unit tests (SQL run in Spark SQL; the same SQL also on PostgreSQL 16); Demo: 36/36 checks PASS (14 SQL comparisons with 0 differences) | Yes | — | `src/omop_lakehouse/quality/reconcile.py`, `config/quality/reconciliation.yaml`, `docs/evidence/reconciliation_mimic_iv_demo.md` |
| OHDSI data quality on `cdm_mimic`: Achilles 1.7.2 and DataQualityDashboard 2.9.1 in the `omop-hades` image (official `ohdsi/broadsea-hades:1.19.0` pinned by digest + DQD 2.9.1); failures reviewed | Yes | Yes: evidence-report unit tests; Demo (12 tables): Achilles 310 analyses, 0 cells below 5; DQD 2,384 checks, 38 failed (each explained), 0 errors | Yes | — | `ohdsi/`, `docker/hades/Dockerfile`, `docs/evidence/dqd_cdm_mimic.md`, `docs/quality/dqd_cdm_mimic_review.md` |
| FHIR R4 track: MIMIC-IV Demo on FHIR 2.1.0 (30 NDJSON files) → Bronze (raw JSON per resource) → Silver FHIR adapter (six MIMIC-shaped tables, the same checks) → `cdm_mimic_fhir` from 12 delta specs (FH-* decisions) | Yes | Yes: 928,935 resources validated; Bronze 30/30; Silver 6/6 PASS, 0 quarantined, rows equal to the CSV Silver tables; every OMOP gate PASS, PK 23/23, FK 156/156 strict, same fingerprints after the rebuild; unit tests for validation, Bronze, the adapter and the build | Yes | — | `src/omop_lakehouse/silver/fhir.py`, `src/omop_lakehouse/omop/fhir_cdm.py`, `config/mappings/mimic_iv_fhir_demo/`, `docs/evidence/omop_cdm_mimic_fhir.md`, `docs/runbooks/pipeline_mimic_iv_fhir_demo.md`, ADR-009 |
| Cross-format reconciliation `cdm_mimic` (CSV) vs `cdm_mimic_fhir` (FHIR): every row of 11 tables is identical, paired by causes that hold for every differing field (maximum 1:1 matching), one-sided by category or derived; each cause names its decision or `source` | Yes | Yes: 0 unexplained rows (e.g. measurement 90,750 identical + 17,029 explained pairs, drug_exposure 14,566 + 3,597); 13 unit tests, including the real config resolved by Spark against the CDM DDL | Yes | — | `src/omop_lakehouse/quality/cross_format.py`, `config/quality/cross_format.yaml`, `docs/evidence/reconcile_cdm_mimic_vs_cdm_mimic_fhir.md` |
| OMOP CDM DDL in 9 PostgreSQL schemas (official OHDSI 5.4/5.3 DDL + patch P-001) | Yes | Yes: 7 of 7 CDM schemas have the expected tables | Yes | — | `docs/evidence/schema_inventory.md`, `docs/runbooks/cdm_ddl_execution_order.md` |
| Athena vocabulary bundle provenance (v20260829; since Week 4 the bundle with Cancer Modifier and ICDO3) | Yes | Yes: zip SHA-256 recorded; 12 of 12 files match the zip by name, size and CRC-32 | Yes | — | `docs/evidence/vocab_bundle_verification.md`, `config/sources/source_registry.yaml` |
| Reference CDM load with Spark JDBC (Synthea27Nj → `ref_synthea27nj`) | Yes | Yes: 39 tables, 294,203 rows, source = database | Yes | — | `docs/evidence/ref_synthea27nj_load.md` |
| Reference reconciliation, keys and RI (7 checks) | Yes | Yes: gate PASS; 432/432 columns identical; PKs 28/28; FKs 178 present, 136 validated (42 have dataset orphans) | Yes | — | `docs/evidence/ref_synthea27nj_validation.md`, ADR-004 |
| Vocabulary load into `vocab` (Athena v20260829, release `v5.0 29-AUG-26`), and refresh over a loaded CDM (drop/restore of keys, indices and foreign keys) | Yes | Yes: 10/10 tables, 137,439,562 rows, 63 vocabularies; gate PASS; PKs 5/5, FKs 22/22 validated; CDM FKs 156/156 strict after the refresh; CPT4 not included | Yes | — | `docs/evidence/vocabulary_load.md`, `docs/evidence/vocabulary_validation.md`, `scripts/apply_cdm_ddl.py`, `docs/runbooks/cdm_ddl_execution_order.md` |
| Raw data staging (MIMIC-IV Demo → `src_mimic`, CMS DE-SynPUF Sample 1 → `src_cms`) | Yes | Yes: 31/31 tables / 1,398,500 rows and 8/8 tables / 11,494,963 rows; SHA-256 = download manifest; database rows = file records = row counts; CMS sample identity gate PASS | Yes | — | `docs/evidence/staging_src_mimic.md`, `docs/evidence/staging_src_cms.md`, `docs/evidence/cms_sample_checks.md` |
| WhiteRabbit profiling (v1.0.0, MIN_CELL_COUNT 5) | Yes | Yes: MIMIC 31 tables / 342 fields / 1,398,500 rows; CMS Sample 1 8 tables / 545 fields / 11,494,963 rows (values from 100,000 sampled rows per table) | Yes | — | `docs/evidence/whiterabbit_src_mimic.md`, `docs/evidence/whiterabbit_src_cms.md` |
| Source-to-target mapping specs: 12 MIMIC specs (column-level lineage, decisions recorded per spec) | Yes (review record: `docs/project_roles.md`) | Yes: gate PASS against DDL, `src_mimic` and vocabulary; 0 uncovered source values; all 12 `tested` (reconciliation 36/36) | Yes | — | `config/mappings/mimic_iv_demo/`, `docs/evidence/mapping_specs_mimic_iv_demo.md` |
| Code quality: ruff lint (rules E, F, W, I, B, UP, S; line length 120) | Yes | Yes: `ruff check scripts src tests` 0 findings; S608/S603 exceptions limited to named files with the reason in `pyproject.toml`; downloads accept https only | Yes | — | `pyproject.toml`, `requirements-dev.txt` |
| CI (`.github/workflows/ci.yml`): package install (`pip install -e .`), ruff, mypy (12-module baseline), pip-audit, all tests with PostgreSQL 16 (`OMOP_TEST_PG=1`) and the Delta Lake jars, line-coverage floors, Terraform fmt and validate, Spark image build | Yes | Yes: 329 passed, 0 skipped; coverage package 93.33% (floor 93%), scripts 22.38% (floor 22%); every check has a local command | Yes | — | `docs/runbooks/ci_local_checks.md` |
| Pipeline orchestration (Dagster 1.13, ADR-010): one job from a declarative catalog (`config/orchestration/pipeline.yaml`, 17 nodes, 4 sources as partitions) running the existing entry points; transient-only retries with exponential backoff; failure alerts (log, file, optional HTTPS webhook); restart from the failed step; parameters and backfill over sources; `OMOP_PIPELINE_RUN_ID` in every run manifest | Yes | Yes: 29 orchestration tests, most of them real in-process Dagster jobs (dependency order, retry with backoff, permanent failure without retry, one alert, resume of only the failed and later steps with the same pipeline run id, manual-restart guard, precondition, backfill) | Yes: the full `mimic_iv_demo` pipeline on 2026-12-14 with Docker Desktop stopped, then started (transient retries with backoff, alerts, restart from the failed step; five issues found and fixed, ADR-010) | — (AWS Step Functions evaluated in ADR-010, not deployed) | `src/omop_lakehouse/orchestration/`, `tests/unit/test_orchestration.py`, `docs/runbooks/orchestration.md`, `docs/evidence/orchestration_failure_recovery.md`, ADR-010 |
| Vocabulary mapping-rate analysis: MIMIC diagnoses, ICD procedures, HCPCS, NDC (→ standard concepts), with routing by domain; Usagi review of unmapped diagnosis codes; OHDSI/MIMIC custom mappings as SOURCE_TO_CONCEPT_MAP | Yes | Yes: diagnoses gate PASS (projected `condition_occurrence` 3,945 rows, 1.04% concept_id 0); 23 Usagi decisions (10 since mapped by the Cancer Modifier bundle); custom map 3,901 rows, every target valid and standard in the release | Yes | — | `scripts/mapping_rate.py`, `scripts/custom_mappings.py`, `config/mappings/coverage.yaml`, `docs/evidence/mapping_rate_mimic_iv_demo.md`, `docs/evidence/custom_mappings_mimic_iv_demo.md` |
| Rabbit-in-a-Hat ETL design document, generated from the YAML specs | Yes | Yes: 36 table / 248 field arrows from the 12 tested specs; Markdown from Rabbit-in-a-Hat v1.0.0's generator (11 table sections, 37 diagrams), value counts discarded, sanitized | Yes | — | `scripts/build_riah_spec.py`, `scripts/RiahMarkdown.java`, `mappings/rabbit_in_a_hat/mimic_iv_demo_md/index.md` |
| Claims ETL CMS DE-SynPUF Sample 1 → `cdm_synpuf` (archive Bronze ingestion, Silver contract for 8 tables, 16 reviewed specs, Spark ETL with persistent key maps, ADR-007; decisions CV-3 and CO-1 revised to 1.1.0 after checks found defects) | Yes | Yes: Bronze 8/8 = Week 1 counts and SHA-256; Silver 8/8 PASS, 0 quarantined; specs 16/16; every build gate PASS; 16 tables, 63,041,898 rows, PostgreSQL = Parquet; rebuild from the committed code keeps the data-table fingerprints | Yes | — | `docs/evidence/omop_cdm_synpuf.md`, `docs/adr/ADR-007-claims-etl-cms-synpuf.md`, `docs/runbooks/pipeline_cms_desynpuf.md` |
| Incremental Silver (ADR-011): deliveries with a `delivery.json`, Silver snapshots, Delta Lake 3.3.2 MERGE by key (corrections, late-arriving claims, an older extract delivered last, replays), CDM built from a snapshot by time travel | Yes | Yes: 12 Delta Lake tests and 11 Bronze delivery tests; demonstration on the claims of 1,000 Sample 1 beneficiaries in six deliveries: PASS, 0 differences; Silver 8/8 and CDM 16/16 tables equal to a full load of the same rows | Yes | — (local only) | `docs/evidence/incremental_demo_cms.md`, `docs/runbooks/incremental_processing.md`, ADR-011 |
| Golden test of the claims ETL against the ETL-CMS `DE_0` expected output | Yes | Yes: PASS; 8 differing rows, each explained with evidence in `config/quality/golden_etl_cms_de0.yaml` | Yes | — | `docs/evidence/golden_etl_cms_de0.md` |
| Reconciliation of `cdm_synpuf`: the claims ETL restated in PostgreSQL SQL on the COPY-loaded staging schema, all 16 tables compared row by row | Yes | Yes: 20/20; 0 rows differ in each table; integration test on a throwaway PostgreSQL | Yes | — | `docs/evidence/reconciliation_cms_desynpuf_sample1.md` |
| Keys and OHDSI quality on `cdm_synpuf` (23 primary keys, 49 indices, 156 strict foreign keys; Achilles 1.7.2; DataQualityDashboard 2.9.1 with a written review) | Yes | Yes: 23/23, 49/49, 156/156; Achilles 350 analyses, none below 5; DQD 2,384 checks, 159 failed (each explained), 0 errors | Yes | — | `docs/evidence/dqd_cdm_synpuf.md`, `docs/quality/dqd_cdm_synpuf_review.md` |
| OHDSI WebAPI 2.15.2 and ATLAS 2.15.0 on `cdm_mimic` and, since Week 6, `cdm_synpuf` (source `SYNPUF`) (images pinned by digest; least-privilege role `ohdsi_webapi`; ATLAS' nginx serves `/WebAPI/`, one origin on 127.0.0.1) | Yes | Yes: `setup_webapi.py verify` 9/9 (version, source, vocabulary, Achilles dashboard, record count WebAPI = SQL, privileges, results tables, ATLAS); unit tests for the SQL builders | Yes | — | `scripts/setup_webapi.py`, `docker/compose.yaml`, `docs/evidence/webapi_atlas.md`, ADR-005 |
| Type 2 diabetes cohort as code (CIRCE JSON in Git → WebAPI create/update, one definition generated on MIMIC and on SYNPUF; WebAPI's OHDSI SQL saved for review) | Yes | Yes: diagnostics without critical issues; MIMIC 29 persons, SYNPUF 67,667; independent SQL implementation 0/0 differences on both; MIMIC recomputed with DuckDB from Parquet: equal | Yes | — | `config/cohorts/t2dm.json`, `scripts/cohorts.py`, `sql/cohorts/`, `docs/evidence/cohort_t2dm.md`, `docs/evidence/cohort_t2dm_synpuf.md` |
| Gold marts `gold.t2dm_patient` (MIMIC) and `gold.t2dm_patient_synpuf` (claims) and descriptive RWE reports (follow-up, visits, HbA1c, ATC A10 medication classes; small-cell and complementary suppression) | Yes | Yes: 6/6 consistency checks on each source; MIMIC: all 52 report values recomputed with DuckDB: equal; the staged mart gives the same rows as the Week 5 statement on the test database; unit tests for the suppression rules | Yes | Yes: on Redshift Serverless (see the Redshift row) | `sql/gold/rwe_t2dm.sql`, `scripts/rwe_t2dm.py`, `docs/evidence/rwe_t2dm.md`, `docs/evidence/rwe_t2dm_synpuf.md`, `docs/analysis/rwe_t2dm.md`, `docs/analysis/rwe_t2dm_synpuf.md`, ADR-006 |
| Pipeline on AWS Glue 5.1 (Flex): the same `omop_lakehouse` code runs Silver and the OMOP build on S3 (`common/lake.py`: run folders + `_current.json` pointer instead of a folder rename), tables registered in the Glue Data Catalog; data uploaded with S3-verified SHA-256 | Yes | Yes: unit tests with a fake S3 client; local MIMIC rebuild unchanged (Silver 10/10, CDM 11/12 fingerprints) | Yes | Yes: MIMIC demo (Silver 10/10, CDM 11/12) and SynPUF Sample 1 (Silver 8/8, CDM 15/16, 63 million CDM rows) fingerprints equal to the local runs (`cdm_source` names the commit); persistent key maps moved with the CDM; USD 1.83 in Glue charges incl. failed and repeated runs | `glue_jobs/run_step.py`, `scripts/aws_glue.py`, `infra/terraform/envs/dev/glue.tf`, `docs/evidence/aws/`, ADR-008 AW-12 |
| Gold warehouse on Amazon Redshift Serverless (4 RPU, private, Data API only, admin secret managed by Redshift, daily usage limit): official OHDSI Redshift DDL; vocabulary (`concept`, `concept_ancestor`, `vocabulary`) from the Athena files; both CDMs from the Glue output (COPY Parquet through manifests); T2DM cohort and Gold marts | Yes | Yes: unit tests for DDL handling, SQL splitting, manifests, gzip parts and the comparison | — | Yes: every table's rows equal to the Athena file / local PostgreSQL (3 vocabulary, 12 MIMIC, 16 SynPUF tables); cohort 9/9 and mart 81/81 aggregates equal to PostgreSQL on both sources; 2,880 RPU-seconds (USD 0.34) for the whole run | `infra/terraform/envs/dev/redshift.tf`, `scripts/aws_redshift.py`, `sql/gold/rwe_t2dm_redshift.sql`, `docs/evidence/aws/redshift_*.md`, `docs/runbooks/aws_redshift.md`, ADR-008 AW-10 |
| Alerts on AWS: SNS topic e-mailed to the owner; root-user use (CloudTrail to CloudWatch Logs, metric filter and alarm, CIS CloudWatch.1 pattern), failed Glue runs (EventBridge), Redshift compute above 1 RPU-hour in 30 minutes (alarm) | Yes | Yes: the deployed filter and rule patterns tested against sample events; 15/15 checks pass; test alarm e-mail received | — | Yes | `infra/terraform/envs/dev/monitoring.tf`, `scripts/aws_monitoring_check.py`, `docs/evidence/aws/monitoring.md`, ADR-008 |
| Security and cost review on AWS: every project policy (16) checked with IAM Access Analyzer `ValidatePolicy`; cost per service and record type from Cost Explorer | Yes | Yes: unit tests for the helpers | — | Yes: 0 findings after fixing 2 (a redundant ARN, a condition operator); USD 2.67 for the month to 2026-12-13 incl. GST | `scripts/aws_review.py`, `docs/evidence/aws/iam_review.md`, `docs/evidence/aws/cost.md`, ADR-008 |
| Security and privacy controls: HIPAA Security Rule technical safeguards (164.312) mapped to the implemented controls, privacy rules, secrets, detection and the known gaps (no compliance claim) | Yes | Each control points to the evidence that checked it | Yes | Yes | `docs/security/security_and_privacy.md` |
| AWS foundation in Terraform (`ap-south-1`): 2 customer managed KMS keys, 6 private S3 buckets (bronze, silver, cdm, artifacts, tfstate, audit), multi-region CloudTrail trail, USD 20 monthly budget; remote state in S3 with a lock file; deployer group with IAM limited to the project's path | Yes | Yes: plan reviewed (48 to add); after the apply: trail logging, key rotation on, an SSE-S3 upload denied, a default upload stored with SSE-KMS, `terraform plan` "No changes" from local and from remote state | — | Yes | `infra/terraform/`, `docs/evidence/aws_foundation.md`, ADR-008 |
| AWS teardown (2026-12-15): last cost and Redshift evidence, Terraform state moved off S3, `force_destroy` on the six buckets, `terraform destroy`, the Redshift log groups, checks | Yes | — | — | Yes: 69 resources removed; no bucket, workgroup, KMS alias or Redshift log group left; the KMS keys pending deletion until 2026-12-22 | `docs/runbooks/aws_teardown.md`, `docs/evidence/aws/cost.md`, ADR-008 |

## Data sources

| Track | Source | Nature | Access |
| --- | --- | --- | --- |
| A – EHR (primary) | MIMIC-IV Clinical Database Demo 2.2 | Real, de-identified | Open (ODbL) |
| A – EHR as FHIR R4 | MIMIC-IV Clinical Database Demo on FHIR 2.1.0 (the same 100 patients) | Real, de-identified | Open (ODbL) |
| B – Claims | CMS DE-SynPUF (DE_0 fixture, then Sample 1) | Synthetic | Open (public use) |
| C – RWE population | Synthea, generated locally | Synthetic | Open (Apache-2.0 software) |
| D – Reference | OHDSI Eunomia (MIMIC demo OMOP, GiBleed, Synthea27Nj) | Pre-converted OMOP | Open |

Full MIMIC-IV is credentialed and is **not** used unless access is confirmed.
See `config/sources/source_registry.yaml` for licences, versions and checksums.

## Data policy

- No dataset, vocabulary file or derived healthcare data is ever committed (`.gitignore`).
- Datasets are fetched by script; every file is verified with SHA-256 and recorded in a manifest.
- Credentialed or licensed sources are never downloaded by script.
- Evidence files hold aggregate counts only: counts from 1 to 4 are shown as `<5`, and a count that would give such a count away (through a total or the other cells) is hidden.
- This project uses HIPAA-aligned controls; it does **not** claim HIPAA compliance or certification.

## Quick start (Windows PowerShell 5.1)

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe scripts\fetch_sources.py --list
.\.venv\Scripts\python.exe scripts\fetch_sources.py --all
.\.venv\Scripts\python.exe scripts\validate_sources.py
.\.venv\Scripts\python.exe scripts\check_mimic_overlap.py
```

Database steps (schemas, DDL, reference loads, keys): `docs/runbooks/cdm_ddl_execution_order.md`.

## Architecture decisions

See `docs/adr/`.

## Documentation

| Topic | Where |
| --- | --- |
| Milestone reports (called weekly reports earlier) | `docs/reports/` |
| Project roles and AI assistance | `docs/project_roles.md` |
| Runbooks (pipelines, orchestration, ATLAS/WebAPI, AWS Glue, Redshift, teardown, CI checks) | `docs/runbooks/` |
| Security and privacy | `docs/security/security_and_privacy.md` |
| Data quality reviews | `docs/quality/` |
| RWE analyses (descriptive) | `docs/analysis/` |
| Design FAQ (decisions, trade-offs, known limits) | `docs/design_faq.md` |

## License

The project's own code and documentation: Apache License 2.0 (`LICENSE`), the same licence as the OHDSI tools and the
OHDSI DDL vendored under `sql/ddl/` (`sql/ddl/PROVENANCE.md`). Datasets and vocabularies are not part of the
repository and keep their own terms: MIMIC-IV Demo and MIMIC-IV Demo on FHIR (ODbL 1.0), CMS DE-SynPUF (CMS public use file), Athena
vocabularies (Athena terms of use; CPT-4 needs a UMLS licence and is not used).
