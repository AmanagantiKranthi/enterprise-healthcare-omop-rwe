# Enterprise Healthcare Lakehouse – OMOP CDM v5.4 & Real-World Evidence

An end-to-end healthcare data engineering project: raw EHR and claims data move through
Bronze → Silver → OMOP CDM v5.4 → data quality gate → Gold, with OHDSI tools
(Athena, WhiteRabbit, Rabbit-in-a-Hat, Usagi, Achilles, DataQualityDashboard, ATLAS) and an
AWS deployment path (S3, Glue, Glue Data Catalog, Redshift, Terraform).

> Status: **Week 3 complete (2026-12-03, report: `docs/reports/week_3_report.md`)** — MIMIC-IV Demo runs through Bronze → Silver → OMOP CDM 5.4 `cdm_mimic` with PySpark (5 tables from 5 tested specs), reconciled 19/19 against an independent SQL implementation, and checked with Achilles and DataQualityDashboard (0 errors, every failure explained); validated by an end-to-end rerun with identical data fingerprints (`docs/evidence/week_3_validation.md`). Run order: `docs/runbooks/pipeline_mimic_iv_demo.md`. Week 2 (CDM DDL, vocabulary, staging, profiling, mapping): `docs/reports/week_2_report.md`. Nothing below is claimed as done unless the evidence column says so.

## Evidence table

| Capability | Implemented | Tested | Run locally | Deployed on AWS | Evidence |
| --- | --- | --- | --- | --- | --- |
| Local environment inventory | Yes | — | Yes | — | `docs/environment.md` |
| Source registry with pinned checksums | Yes | Yes | Yes | — | `config/sources/source_registry.yaml` |
| Open-dataset download with SHA-256 verification | Yes | Yes: 6 sources, 0 checksum mismatches (CMS publishes no checksums: Sample 1 pinned on first download, then re-verified) | Yes | — | `scripts/fetch_sources.py`, `config/sources/source_registry.yaml` |
| Source validation and row counts | Yes | Yes: 8 of 8 reference counts match | Yes | — | `docs/evidence/source_row_counts.md` |
| MIMIC raw demo vs OHDSI OMOP demo patient overlap | Yes | Yes: 100 / 100 / 100 identical | Yes | — | `docs/evidence/mimic_patient_overlap.md` |
| Spark runtime in Docker (Python 3.11, Spark 3.5.6, Java 17; Glue 5.1 versions) | Yes | Yes: smoke test 5/5 | Yes | — | `docker/spark/Dockerfile`, `docs/evidence/spark_smoke_test.md`, ADR-003 |
| Container images pinned by digest (PostgreSQL, Spark base images) | Yes | Yes: pin gate PASS; running database container on the pinned image | Yes | — | `scripts/image_pins.py`, `docs/evidence/image_pins.md`, ADR-003 |
| ETL framework `src/omop_lakehouse` (Spark session with UTC/ANSI settings, run id + JSON logs + run manifest, spec loader, spec-driven lookups, JDBC from environment) | Yes | Yes: 38 unit tests pass in the Spark container (`python3.11 -m pytest`), including every lookup value of the MIMIC specs; whole suite 98 tests: 97 pass, 1 PostgreSQL test skipped unless `OMOP_TEST_PG=1` | Yes | — | `src/omop_lakehouse/`, `tests/unit/` |
| Bronze layer: MIMIC-IV Demo landing CSV → Parquet (text as received + ingestion columns; SHA-256 ledger for idempotent, file-level change capture) | Yes | Yes: 31/31 files, 1,398,500 rows = Week 1 counts, SHA-256 = download manifest; rerun skipped 31/31; 10 bronze unit tests | Yes | — | `src/omop_lakehouse/ingestion/bronze.py`, `config/lakehouse/bronze.yaml`, `docs/evidence/bronze_mimic_iv_demo.md` |
| Silver layer: patients, admissions, diagnoses_icd typed by the mimic-code DDL; schema contract, required columns, key duplicates/conflicts, foreign keys, rules; quarantine with reasons; vocabulary snapshot (ICD9CM/ICD10CM concepts + 'Maps to') as Parquet | Yes | Yes: 16 unit tests (silver 11, vocabulary 5); Demo: 3/3 tables, 100 / 275 / 4,506 rows = Bronze, quarantine 0, 1 warning (ADM-W4); rerun gives the same fingerprints; snapshot 117,837 concepts and 149,951 'Maps to' rows = PostgreSQL | Yes | — | `src/omop_lakehouse/silver/`, `config/lakehouse/silver.yaml`, `docs/evidence/silver_mimic_iv_demo.md`, `docs/evidence/vocab_snapshot.md` |
| OMOP CDM 5.4 `cdm_mimic` from Silver + vocabulary snapshot: PERSON, VISIT_OCCURRENCE, CONDITION_OCCURRENCE, OBSERVATION_PERIOD, CDM_SOURCE (specs v1.0.0 tested); gates before publishing; Parquet + PostgreSQL | Yes | Yes: 18 unit tests (transforms 12, build 6; the PostgreSQL load test runs only with `OMOP_TEST_PG=1` on a throwaway database); Demo: 100 / 275 / 3,958 / 100 / 1 rows, PostgreSQL = Parquet, 21/21 gates PASS; routing 3,958 + 816 − 268 = 4,506 = Week 2 projection, concept_id 0 54 (1.36%); PK 23/23, indices 49/49, FK 156/156 strict; rerun with constraints gives the same fingerprints | Yes | — | `src/omop_lakehouse/omop/`, `docs/evidence/omop_cdm_mimic.md` |
| Reconciliation of `cdm_mimic`: expected values from Week 1/2 evidence; a second implementation in SQL on the COPY-loaded staging schema compared row by row (IDs, values, dates, concept mapping, C-1 ID order); PostgreSQL = Parquet = build fingerprints; reruns identical; specs v1.0.0 tested | Yes | Yes: 6 unit tests (SQL run in Spark SQL; the same SQL also run on PostgreSQL 16 in a sandbox); Demo: 19/19 checks PASS | Yes | — | `src/omop_lakehouse/quality/reconcile.py`, `config/quality/reconciliation.yaml`, `docs/evidence/reconciliation_mimic_iv_demo.md` |
| OHDSI data quality on `cdm_mimic`: Achilles 1.7.2 and DataQualityDashboard 2.9.1 in the `omop-hades` image (official `ohdsi/broadsea-hades:1.19.0` pinned by digest + DQD 2.9.1); failures reviewed | Yes | Yes: 10 unit tests (evidence report); Demo: Achilles 231 analyses, 0 cells below 5; DQD 2,384 checks, 21 failed (each explained), 0 errors | Yes | — | `ohdsi/`, `docker/hades/Dockerfile`, `docs/evidence/dqd_cdm_mimic.md`, `docs/quality/dqd_cdm_mimic_review.md` |
| OMOP CDM DDL in 9 PostgreSQL schemas (official OHDSI 5.4/5.3 DDL + patch P-001) | Yes | Yes: 7 of 7 CDM schemas have the expected tables | Yes | — | `docs/evidence/schema_inventory.md`, `docs/runbooks/cdm_ddl_execution_order.md` |
| Athena vocabulary bundle provenance (v20260829) | Yes | Yes: zip SHA-256 recorded; 12 of 12 files match the zip | Yes | — | `docs/evidence/vocab_bundle_verification.md` |
| Reference CDM load with Spark JDBC (Synthea27Nj → `ref_synthea27nj`) | Yes | Yes: 39 tables, 294,203 rows, source = database | Yes | — | `docs/evidence/ref_synthea27nj_load.md` |
| Reference reconciliation, keys and RI (7 checks) | Yes | Yes: gate PASS; 432/432 columns identical; PKs 28/28; FKs 178 present, 136 validated (42 have dataset orphans) | Yes | — | `docs/evidence/ref_synthea27nj_validation.md`, ADR-004 |
| Vocabulary load into `vocab` (Athena v20260829, release `v5.0 29-AUG-26`) | Yes | Yes: 10/10 tables, 133,344,754 rows; gate PASS; PKs 5/5, FKs 22/22 validated; UCUM present; CPT4 not included | Yes | — | `docs/evidence/vocabulary_load.md`, `docs/evidence/vocabulary_validation.md` |
| Raw data staging (MIMIC-IV Demo → `src_mimic`, CMS DE-SynPUF Sample 1 → `src_cms`) | Yes | Yes: 31/31 tables / 1,398,500 rows and 8/8 tables / 11,494,963 rows; SHA-256 = download manifest; database rows = file records = row counts; CMS sample identity gate PASS | Yes | — | `docs/evidence/staging_src_mimic.md`, `docs/evidence/staging_src_cms.md`, `docs/evidence/cms_sample_checks.md` |
| WhiteRabbit profiling (v1.0.0, MIN_CELL_COUNT 5) | Yes | Yes: MIMIC 31 tables / 342 fields / 1,398,500 rows; CMS Sample 1 8 tables / 545 fields / 11,494,963 rows (values from 100,000 sampled rows per table) | Yes | — | `docs/evidence/whiterabbit_src_mimic.md`, `docs/evidence/whiterabbit_src_cms.md` |
| Source-to-target mapping specs: MIMIC PERSON, VISIT_OCCURRENCE, CONDITION_OCCURRENCE, OBSERVATION_PERIOD, CDM_SOURCE (v1.0.0, column-level lineage) | Yes (reviewed 2026-12-03: 14 decisions approved by the project owner) | Yes: gate PASS against DDL, `src_mimic` and vocabulary; 0 uncovered source values; all five `tested` (reconciliation 19/19) | Yes | — | `config/mappings/mimic_iv_demo/`, `docs/evidence/mapping_specs_mimic_iv_demo.md` |
| Code quality: ruff lint (rules E, F, W, I, B, UP, S; line length 120) | Yes | Yes: `ruff check scripts src tests` 0 findings; S608/S603 exceptions limited to named files with the reason in `pyproject.toml`; downloads accept https only | Yes | — | `pyproject.toml`, `requirements-dev.txt` |
| Vocabulary mapping-rate analysis: MIMIC diagnoses (ICD9CM/ICD10CM → standard concepts) | Yes | Yes: gate PASS on OHDSI DataQualityDashboard v2.9.1 thresholds; source concept 100% of 4,506 rows, standard target 98.8%; projected `condition_occurrence` 3,958 rows, 1.36% concept_id 0 | Yes | — | `scripts/mapping_rate.py`, `config/mappings/coverage.yaml`, `docs/evidence/mapping_rate_mimic_iv_demo.md` |
| Rabbit-in-a-Hat ETL design document, generated from the YAML specs | Yes | Yes: opened in Rabbit-in-a-Hat v1.0.0, 6 table / 47 field arrows from the tested specs; Markdown export sanitized (no data values) | Yes | — | `scripts/build_riah_spec.py`, `mappings/rabbit_in_a_hat/mimic_iv_demo_md/index.md` |
| Claims ETL (CMS DE-SynPUF) | No | — | — | — | — |
| Type 2 diabetes RWE cohort | No | — | — | — | — |
| AWS infrastructure (Terraform) | No | — | — | — | — |

## Data sources

| Track | Source | Nature | Access |
| --- | --- | --- | --- |
| A – EHR (primary) | MIMIC-IV Clinical Database Demo 2.2 | Real, de-identified | Open (ODbL) |
| B – Claims | CMS DE-SynPUF (DE_0 fixture, then Sample 1) | Synthetic | Open (public use) |
| C – RWE population | Synthea, generated locally | Synthetic | Open (Apache-2.0 software) |
| D – Reference | OHDSI Eunomia (MIMIC demo OMOP, GiBleed, Synthea27Nj) | Pre-converted OMOP | Open |

Full MIMIC-IV is credentialed and is **not** used unless access is confirmed.
See `config/sources/source_registry.yaml` for licences, versions and checksums.

## Data policy

- No dataset, vocabulary file or derived healthcare data is ever committed (`.gitignore`).
- Datasets are fetched by script; every file is verified with SHA-256 and recorded in a manifest.
- Credentialed or licensed sources are never downloaded by script.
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
