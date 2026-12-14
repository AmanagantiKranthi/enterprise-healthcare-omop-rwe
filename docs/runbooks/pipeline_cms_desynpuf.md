# Runbook: CMS DE-SynPUF claims pipeline (Phase C), landing → Bronze → Silver → OMOP CDM 5.4 `cdm_synpuf`

Same conventions as `docs/runbooks/pipeline_mimic_iv_demo.md`: Windows PowerShell at the repository root,
`spark` = `docker compose -f docker/compose.yaml --profile spark run --rm spark`, `sample1` = the same with
`-e SPARK_DRIVER_MEMORY=4g -e SPARK_SHUFFLE_PARTITIONS=64 -e SPARK_MASTER=local[4]`; every step writes an evidence file
and the next step starts only on **PASS**; every step can be run again.

Two sources use the same code and the same Silver contract (`config/lakehouse/silver.yaml`, YAML anchor):

| Source id | Data | Role |
| --- | --- | --- |
| `cms_desynpuf_sample1` | CMS 2008–2010 DE-SynPUF Sample 1: 8 zipped CSV files, 11,494,963 rows (Week 1 counts) | the claims CDM `cdm_synpuf` |
| `etl_cms_de0` | OHDSI ETL-CMS DE_0 fixture: 2 beneficiaries, same layout, with ETL-CMS's hand-coded OMOP output | golden test of the claims ETL |

Synthetic data (CMS public use file), not real patients. Nothing under `data/` is committed.

## Orchestrated run (ADR-010)

These steps are nodes of the orchestrator's DAG (`docs/runbooks/orchestration.md`):

```powershell
.\.venv\Scripts\python.exe -m omop_lakehouse.orchestration backfill --sources etl_cms_de0 cms_desynpuf_sample1 --validate-specs
```

runs the fixture (steps 1, 2, 6, 7) and then Sample 1 (steps 3–5 and 8–16; before step 3, `validate_sources.py`
checks the landing files). The orchestrator stops WebAPI and ATLAS before Sample 1 and starts them again before step
14. It retries transient failures and stops at a failed gate; after a fix, `resume --run-id <id>` restarts from the
failed step. Two differences from the table:
- the constraints (step 10) run before the reconciliation (step 9), as in the MIMIC pipeline; neither step changes
  the data, so the results are the same;
- the results schema (step 11) is created with the CDM schemas before the build;
- step 14 runs as `setup_webapi.py --source SYNPUF wait counts verify`: the first registration of the source
  (`roles results source`) stays a one-time step by hand.

The table stays the reference for each step and for running one by hand.

## Prerequisites

| Prerequisite | Check |
| --- | --- |
| Landing files with SHA-256 manifest and Week 1 row counts (`scripts/fetch_sources.py`, `scripts/validate_sources.py`) | `docs/evidence/source_row_counts.md` (sections `cms_desynpuf_sample1`, `etl_cms_de0`) |
| Spark image | `docs/evidence/spark_smoke_test.md` |
| Memory for Sample 1 | Stop WebAPI and ATLAS first (`docker compose -f docker/compose.yaml --profile atlas stop ohdsi-atlas ohdsi-webapi`; without service names `stop` also stops `omop-postgres`); run Spark with `-e SPARK_DRIVER_MEMORY=4g -e SPARK_SHUFFLE_PARTITIONS=64 -e SPARK_MASTER=local[4]` (`sample1` below). The carrier files have 142 columns and 2.37 million rows each. The heap must stay well below the container's 6g limit: with 5g the JVM was killed on `carrier_claims_a` (2026-12-04, "Connection refused" for the tables after it); 4g with 64 shuffle partitions passed a synthetic table of the same size (2.4 million rows × 142 columns) in under 3 minutes on 2 cores |

## Run order

| # | Step | Command | Evidence | Gate |
| ---: | --- | --- | --- | --- |
| 1 | Bronze, fixture | `spark python3.11 -m omop_lakehouse.ingestion.bronze --source etl_cms_de0` | `bronze_etl_cms_de0.md` | 8/8 files; rows = Week 1 counts; SHA-256 = manifest |
| 2 | Silver, fixture | `spark python3.11 -m omop_lakehouse.silver.build --source etl_cms_de0` | `silver_etl_cms_de0.md` | silver + quarantine = bronze; quarantine ≤ 1% |
| 3 | Bronze, Sample 1 | `sample1 python3.11 -m omop_lakehouse.ingestion.bronze --source cms_desynpuf_sample1` | `bronze_cms_desynpuf_sample1.md` | 8/8 zips: zip SHA-256 = manifest, one CSV per zip (CRC-32 checked on extraction), rows = Week 1 counts |
| 4 | Silver, Sample 1 | `sample1 python3.11 -m omop_lakehouse.silver.build --source cms_desynpuf_sample1` | `silver_cms_desynpuf_sample1.md` | as step 2 |
| 5 | Mapping specs (when a spec changes) | `.\.venv\Scripts\python.exe scripts\validate_mapping_specs.py --source cms_desynpuf_sample1` | `mapping_specs_cms_desynpuf_sample1.md` | gates 1–4 PASS for the 16 specs (DDL, staging `src_cms`, vocabulary) |
| 6 | CDM build, fixture | `spark python3.11 -m omop_lakehouse.omop.claims_build --source etl_cms_de0 --schema cdm_synpuf_de0 --skip-database` | `omop_cdm_synpuf_de0.md` | every gate 0; Parquet only |
| 7 | Golden test | `spark python3.11 -m omop_lakehouse.quality.golden_cms --schema cdm_synpuf_de0` | `golden_etl_cms_de0.md` | every difference from the ETL-CMS expected output explained in `config/quality/golden_etl_cms_de0.yaml` |
| 8 | CDM build, Sample 1 | `sample1 python3.11 -m omop_lakehouse.omop.claims_build --source cms_desynpuf_sample1` | `omop_cdm_synpuf.md` | every gate 0; PostgreSQL rows = Parquet rows |
| 9 | Reconciliation | `sample1 python3.11 -m omop_lakehouse.quality.reconcile_cms --source cms_desynpuf_sample1` | `reconciliation_cms_desynpuf_sample1.md` | the claims ETL restated in SQL on `src_cms` + `vocab`: 0 rows differ in each of the 16 CDM tables; expected counts from Week 1; copies and reruns equal |
| 10 | Constraints | `.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step primary_keys --schema cdm_synpuf`, then `--step indices`, then `--step foreign_keys` | `cdm_ddl_execution_log.md` | each step `ran` (strict foreign keys: no orphan row) |
| 11 | Results schema | `.\.venv\Scripts\python.exe scripts\apply_cdm_ddl.py --step schemas` | `cdm_ddl_execution_log.md` | `results_synpuf` and `cdm_synpuf_load` present |
| 12 | Achilles | `docker compose -f docker/compose.yaml --profile hades run --rm hades Rscript ohdsi/achilles/run_achilles.R --cdm cdm_synpuf --results results_synpuf --vocab vocab` | `data/quality/cdm_synpuf/achilles/summary.json` | PASS line; no result row below the small-cell count 5 |
| 13 | DataQualityDashboard | `... Rscript ohdsi/dqd/run_dqd.R --cdm cdm_synpuf --results results_synpuf --vocab vocab`, then `spark python3.11 -m omop_lakehouse.quality.dqd_report --cdm cdm_synpuf` | `dqd_cdm_synpuf.md` | no check ends with an error; every failed check explained in `docs/quality/dqd_cdm_synpuf_review.md` |
| 14 | WebAPI source | `.\.venv\Scripts\python.exe scripts\setup_webapi.py --source SYNPUF roles results counts source verify` (WebAPI running, `docs/runbooks/atlas_webapi.md`) | `webapi_atlas_synpuf.md` | PASS: source `SYNPUF`, Achilles dashboard persons = SQL, record count = SQL, least privilege |
| 15 | T2DM cohort | `.\.venv\Scripts\python.exe scripts\cohorts.py --source SYNPUF generate check` | `cohort_t2dm_synpuf.md` | WebAPI's cohort = the SQL second implementation, 0 rows differ |
| 16 | RWE mart and report | `.\.venv\Scripts\python.exe scripts\rwe_t2dm.py --source SYNPUF build report` | `rwe_t2dm_synpuf.md` | every consistency check PASS; descriptive only, synthetic data; HbA1c not measurable (no CPT-4) |

Steps 9 to 13 read PostgreSQL heavily (63 million CDM rows): WebAPI and ATLAS stopped, nothing else running. The
reconciliation keeps its work tables (`src_cms.rc_*`, several GB) only while it runs. Once the constraints of step 10
exist, a rebuild (step 8) still swaps the content in one transaction, but the copy checks every foreign key and
maintains every index row by row. For a full rebuild of Sample 1, take the constraints off first, in reverse order
(`apply_cdm_ddl.py --step foreign_keys --schema cdm_synpuf --drop`, then `--step indices ... --drop`, then
`--step primary_keys ... --drop`), rebuild (step 8), then run step 10 again: built in bulk, the 23 primary keys, 49
indices and 156 strict foreign keys took 19 s, 105 s and 94 s on Sample 1 (2026-12-05), and every foreign key is
still validated against all rows.

The CDM build keeps key maps (desynpuf_id → person_id, visit key → visit_occurrence_id, care site, provider,
location) in `data/omop/<schema>/_keymaps/`: IDs stay the same on every rebuild and a new delivery gets new IDs after
the existing ones (ADR-007 CK-1). Deleting that folder renumbers everything; do it only together with the CDM.

Bronze reads a zip by extracting its single CSV to `data/bronze/<source>/_extract/` and deletes that copy after
the batch (also when the batch fails). A re-delivered file with a new SHA-256 becomes a new batch; an unchanged file
is skipped (ledger).

## What Silver checks (summary; the contract is `config/lakehouse/silver.yaml`)

| Table | Key | Quarantine | Warnings |
| --- | --- | --- | --- |
| `beneficiary_summary_2008` / `2009` / `2010` | `desynpuf_id` (one row per person and year) | invalid types, missing id, birth date or sex | sex, race and ESRD codes; death before birth; death outside the file's year; coverage months outside 0–12 |
| `inpatient_claims`, `outpatient_claims` | `clm_id`, `segment` | claim ends before it starts | no from date (ETL-CMS skips such claims); from date before 2008; inpatient: discharge before admission, admission ≠ from date |
| `carrier_claims_a`, `carrier_claims_b` | `clm_id` | claim ends before it starts | no from date; from date before 2008 |
| `prescription_drug_events` | `pde_id` | invalid types, missing ids | no service date; days supply or quantity ≤ 0; NDC not 11 characters |

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| CDM build FAIL: `no Silver snapshot` or `the published table is run …, the snapshot names run …` | Silver of this source last ran before Silver snapshots existed (2026-12-14), or a Silver run stopped between publishing its tables and committing the snapshot | run Silver again for every table of the source; `--allow-snapshot-mismatch` builds anyway and the evidence says so |
| Silver: tables `HELD` | another table of the run failed, or a parent was rebuilt without its children (`--tables`); nothing was published and the previous snapshot stays current | fix the failed table, or include the children named in the evidence, and run again |
| Bronze `expected exactly one CSV` | the zip holds more than one data file | check the download against the manifest; a different zip is a different source |
| Bronze `SHA-256 check: MISMATCH` | landing file changed since Week 1 | download again (`fetch_sources.py`); never edit landing files |
| Silver FAIL with `ConnectionRefusedError` on a carrier table and on every table after it | the Spark JVM was killed (heap + off-heap above the container's 6g, or the Docker VM out of memory) | the `sample1` settings above, WebAPI and ATLAS stopped; Silver re-reads Bronze, so just run step 4 again |
| Silver `java.lang.OutOfMemoryError: Java heap space` | heap too small for a task | raise `SPARK_SHUFFLE_PARTITIONS` (smaller tasks) before raising the heap |
| Silver FAIL, quarantine rate above 1% | a new rule or a new delivery | read the reasons in the evidence; change the rule only with a recorded reason |
| Reconciliation `could not resize shared memory segment ... No space left on device` | a Parallel Hash join keeps its hash table in `/dev/shm` (1 GB, `shm_size` in `docker/compose.yaml`); with `work_mem` 128MB the `rc_cv` joins needed more (2026-12-05) | fixed in `reconcile_cms.SESSION` (`work_mem` 64MB, `enable_parallel_hash` off: private hash tables that spill to temporary files); the work tables are dropped on failure, so run step 9 again |
