# Runbook: MIMIC-IV Demo pipeline, landing → Bronze → Silver → OMOP CDM 5.4 → reconciliation → OHDSI data quality

All commands run in Windows PowerShell from the repository root `D:\enterprise-healthcare-omop-rwe`. Run the steps in
order. Every step writes an evidence file under `docs/evidence/` and the next step starts only if that file says
**PASS** (or **RAN** for the OHDSI tools). Every step can be run again: an unchanged input gives the same data
(same fingerprints), and the Silver and OMOP steps replace their Parquet output only after their gates pass.

`spark` = `docker compose -f docker/compose.yaml --profile spark run --rm spark`;
`hades` = `docker compose -f docker/compose.yaml --profile hades run --rm hades`.

## Orchestrated run (ADR-010)

Steps 1–9, the WebAPI record counts and check (`setup_webapi.py wait counts verify`; the registration of the source
is one-time, `atlas_webapi.md`), the T2DM cohort and the RWE mart (`rwe_t2dm.md`) are nodes of the orchestrator's
DAG (`docs/runbooks/orchestration.md`):

```powershell
.\.venv\Scripts\python.exe -m omop_lakehouse.orchestration run --source mimic_iv_demo
```

It retries transient failures, stops at a failed gate, and `resume --run-id <id>` restarts from the failed step. The
constraints of step 5 run on every orchestrated run: keys and indices that exist are skipped. Two prerequisite checks
run first as nodes too: `validate_sources.py` on the landing files (with `--download`, `fetch_sources.py` before it)
and `apply_cdm_ddl.py --step schemas` / `--step tables`, which skip what exists. The table stays the reference for
each step and for running one by hand.

## Prerequisites (Weeks 1–2, once)

| Prerequisite | Command or runbook | Check |
| --- | --- | --- |
| Landing files and their SHA-256 manifest | `.\.venv\Scripts\python.exe scripts\fetch_sources.py --all` (README quick start) | `docs/evidence/source_row_counts.md` |
| PostgreSQL container | `docker compose -f docker/compose.yaml up -d omop-postgres` | container `omop-postgres` healthy |
| Schemas, CDM tables in `cdm_mimic`, vocabulary in `vocab` | `docs/runbooks/cdm_ddl_execution_order.md` | `docs/evidence/schema_inventory.md`, `docs/evidence/vocabulary_validation.md` |
| Staging schema `src_mimic` (used only by the reconciliation) | `.\.venv\Scripts\python.exe scripts\load_staging.py --source mimic_iv_demo` | `docs/evidence/staging_src_mimic.md` |
| Spark image | `docker compose -f docker/compose.yaml --profile spark build spark` | `docs/evidence/spark_smoke_test.md` |
| OHDSI R image | `docker compose -f docker/compose.yaml --profile hades build hades` | build ends with the DataQualityDashboard version check |
| Credentials | git-ignored `.env` (`scripts/init_env.py`), passed to both containers by `env_file` | never printed or committed |
| Console encoding (when a script's output is redirected to a file) | `$env:PYTHONUTF8 = '1'` in the session: the scripts print `→`, which Windows' cp1252 cannot encode (Week 4: `custom_mappings.py` failed after writing its outputs) | no `UnicodeEncodeError` |

## Run order

| # | Step | Command | Evidence | Gate |
| ---: | --- | --- | --- | --- |
| 0 | Unit tests | `spark python3.11 -m pytest -q` | console | all pass (1 PostgreSQL test is skipped unless `OMOP_TEST_PG=1`) |
| 1 | Bronze | `spark python3.11 -m omop_lakehouse.ingestion.bronze --source mimic_iv_demo` | `bronze_mimic_iv_demo.md` | rows = Week 1 counts, SHA-256 = download manifest; a file already in the ledger is skipped |
| 2 | Silver | `spark python3.11 -m omop_lakehouse.silver.build --source mimic_iv_demo` | `silver_mimic_iv_demo.md` | silver + quarantine = bronze per table, quarantine rate ≤ 1%; all tables pass, then they are published together and one Silver snapshot is committed (`data/silver/<source>/_snapshots/`), which the CDM build reads |
| 3 | Vocabulary snapshot | `spark python3.11 -m omop_lakehouse.silver.vocab_snapshot` | `vocab_snapshot.md` | Parquet rows = PostgreSQL rows; skipped when the release, the configuration and the custom map are unchanged (`--force` writes again) |
| 3a | Mapping specs (when a spec changes) | `.\.venv\Scripts\python.exe scripts\validate_mapping_specs.py --source mimic_iv_demo` | `mapping_specs_mimic_iv_demo.md` | gates 1–4 PASS for every spec |
| 4 | OMOP build and load | `spark python3.11 -m omop_lakehouse.omop.build --source mimic_iv_demo` | `omop_cdm_mimic.md` | every gate 0 (Week 4: 12 tables, event routing by domain, eras); PostgreSQL rows = Parquet rows |
| 5 | Constraints (first load only) | `.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step primary_keys --schema cdm_mimic`, then `--step indices`, then `--step foreign_keys`; then step 4 again | `cdm_ddl_execution_log.md` | PK 23/23, indices 49/49, FK 156/156; the rebuild gives the same fingerprints |
| 6 | Reconciliation | `spark python3.11 -m omop_lakehouse.quality.reconcile --source mimic_iv_demo` | `reconciliation_mimic_iv_demo.md` | every check equals its expected value (INFO rows have no independent count); first copies the snapshot's custom map to `src_mimic.source_to_concept_map` |
| 7 | Achilles | `hades Rscript ohdsi/achilles/run_achilles.R` | `data/quality/cdm_mimic/achilles/summary.json` (local) | 0 unexpected error reports, 0 result rows below 5 |
| 8 | DataQualityDashboard | `hades Rscript ohdsi/dqd/run_dqd.R` | `data/quality/cdm_mimic/dqd/run_summary.json` (local) | DQD errors 0 |
| 9 | Data quality evidence | `spark python3.11 -m omop_lakehouse.quality.dqd_report --cdm cdm_mimic` | `dqd_cdm_mimic.md` | RAN; every failed check explained in `docs/quality/dqd_cdm_mimic_review.md` |

The R scripts default to `--cdm cdm_mimic --results results --vocab vocab`. Steps 7–9 read the CDM in PostgreSQL,
so run them after step 4 (and step 5 on a first load).

## What each step leaves behind

| Location | Content | In Git |
| --- | --- | --- |
| `data/bronze/mimic_iv_demo/<table>/_run_id=<run id>/`, `_ledger.jsonl` | text as received + ingestion columns; SHA-256 ledger | No |
| `data/silver/mimic_iv_demo/`, `data/quarantine/mimic_iv_demo/` | typed rows; rejected rows with `_reasons` | No |
| `data/silver/vocab/` | one vocabulary release: source concepts (ICD9CM, ICD10CM, ICD9Proc, ICD10PCS, HCPCS, NDC) and their 'Maps to' rows, UCUM units, the custom SOURCE_TO_CONCEPT_MAP and its targets, drug → ingredient pairs | No (Athena licence terms) |
| `data/omop/cdm_mimic/<table>/` | CDM Parquet + `_lineage.json` | No |
| `data/_runs/<run id>.manifest.json` | inputs, code hash, git HEAD, counts, fingerprints of one run | No |
| `data/quality/cdm_mimic/` | Achilles and DQD output (holds counts and check SQL) | No |
| `docs/evidence/*.md` | counts, hashes and fingerprints only | Yes |

## When a step fails

| Symptom | Cause | Fix |
| --- | --- | --- |
| A step says "not found (run … first)" | an earlier step was skipped | run the steps in order |
| CDM build FAIL: `no Silver snapshot` or `the published table is run …, the snapshot names run …` | Silver of this source last ran before Silver snapshots existed (2026-12-14), or a Silver run stopped between publishing its tables and committing the snapshot | run Silver again for every table of the source; `--allow-snapshot-mismatch` builds anyway and the evidence says so |
| Silver: tables `HELD` | another table of the run failed, or a parent was rebuilt without its children (`--tables`); nothing was published and the previous snapshot stays current | fix the failed table, or include the children named in the evidence, and run again |
| Silver FAIL: quarantine rate above 1% | source rows break the schema contract or a rule | read the reasons in `data/quarantine/…/_reasons`; fix the rule or the source, never the gate |
| OMOP build FAIL on a gate | the output would break the CDM contract; nothing was published | the evidence file names the gate and the table |
| `TRUNCATE` refused during a reload | foreign keys are in place | the build truncates every `cdm_mimic` table in one statement; do not truncate tables by hand |
| A Spark step spends minutes in one query, CPU busy | driver heap too small (local mode runs every task in the driver) | `SPARK_DRIVER_MEMORY` (default 3g, `common/spark.py`); the container allows 6g |
| OMOP build FAIL: "events in a domain without a table" | a new vocabulary release maps a code to a domain this ETL has no table for | add the domain to `routing.not_written` in `config/mappings/coverage.yaml` with a reason, or build the table |
| OMOP build fails during the PostgreSQL load | e.g. a foreign-key or NOT NULL error | `cdm_mimic` is unchanged (the swap is one transaction, rolled back); the rejected rows stay in the shadow tables in `cdm_mimic_load` for inspection. Fix the cause and run step 4 again |
| DQD: `relation results.cohort does not exist` | DQD 2.9.1 looks for COHORT in `cohortDatabaseSchema` | `run_dqd.R` passes `cohortDatabaseSchema = cdm` |
| `errorReportSql.txt` appears in the repository root | a script ran outside its output folder | the R scripts work inside `data/quality/<cdm>/…`; the file name is git-ignored |
