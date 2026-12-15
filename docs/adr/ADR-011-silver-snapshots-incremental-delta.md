# ADR-011: Silver snapshots and incremental Silver tables in Delta Lake

- Status: Proposed (2026-12-15), for the project owner's review. It records the design of commits `e8f3463` (Silver
  snapshots, 2026-12-14) and `7a5ee8a` (incremental Delta Lake tables, 2026-12-14), on `main` since PR #4
- Decided by: not recorded in the commits; the project owner confirms it in this review
- Roles: see `docs/project_roles.md`
- Addresses: audit findings H3 (full rebuilds only: no MERGE, no change capture, late corrections not handled), M1
  (replay and idempotency) and M2 (no snapshot consistency across Silver inputs)
- Runbook: none yet (see Consequences, not done)

## Context

- Every Silver table was rebuilt on every run from the latest Bronze batch of its table
  (`config/lakehouse/silver.yaml`). That fits the project's sources, which are delivered as full files (MIMIC-IV
  Demo, its FHIR version, CMS DE-SynPUF Sample 1). It does not fit a source that sends change sets: there was no
  MERGE, no change capture, and a late correction had no defined outcome (H3).
- Each Silver table was published on its own. A CDM build read the Silver tables that were current, with no record
  that they belonged together or that each table's reference checks ran against the parent versions the build read
  (M2).
- A Silver run had no run-level commit marker (M1, replay and idempotency).
- The AWS runtime is AWS Glue 5.1 (ADR-003, ADR-008). It ships Delta Lake 3.3.2, Apache Iceberg 1.10.0 and Apache
  Hudi 1.0.2 (AWS Glue 5.1 release notes).

## Options

The commits do not record which alternatives were compared. Apache Iceberg 1.10.0 and Apache Hudi 1.0.2 are the other
table formats that AWS Glue 5.1 ships.

## Decisions

| Id | Decision | Why |
| --- | --- | --- |
| SL-1 | A Silver run publishes the tables it selected only if every one passed, all together, then commits one snapshot manifest, `data/silver/<source>/_snapshots/<run id>.json`, and replaces `_snapshots/_current.json` atomically. If a table fails, nothing is published: the tables that passed are reported HELD, and the previous Silver and snapshot stay current | The snapshot is the run-level commit marker (M1); a failed run changes nothing that readers see |
| SL-2 | Per table the manifest records the format, version, fingerprint, rows, Bronze batches and `validated_against` (the parent versions its reference checks ran against). A snapshot is consistent when every table was checked against exactly the parent versions in the same snapshot. A partial run (`--tables`) carries the other tables over from the current snapshot; rebuilding a parent without its children is refused | Consistency of the Silver inputs is checked, not assumed (M2) |
| SL-3 | The CDM builds (MIMIC, FHIR, claims) read the tables of one snapshot: the current one, or the one named by `--silver-snapshot`. A published table that the snapshot does not name stops the build; `--allow-snapshot-mismatch` builds anyway and the evidence says so. The CDM lineage records the snapshot | A CDM can be traced to the Silver it was built from (M2) |
| SL-4 | Incremental is opt-in per table: a table listed under `incremental:` of its source, with `version_time` (`_extracted_at` or a date or timestamp column) and an optional `business_date`, is a Delta Lake table. Every other table stays a full-load Parquet table, unchanged | The current sources are full extracts; only a source that sends change sets needs a merge |
| SL-5 | Delta Lake 3.3.2: `delta-spark_2.12` and `delta-storage` (Apache-2.0), pinned by SHA-256 in `docker/spark/Dockerfile` and in the CI test job. A Spark session enables Delta when `OMOP_DELTA_JARS` is set (`common/spark.py`) | 3.3.2 is the Delta Lake version AWS Glue 5.1 ships (Context) |
| SL-6 | Each Bronze batch not yet in the table is merged with one MERGE, in ledger order. The batch is first checked like a full-load table (types, required columns, identical copies and key conflicts within the batch, references, rules, the quarantine rate gate). Survivorship per business key: the latest version time wins; with equal times, the later batch in the ledger wins. Each valid row is inserted (a new key; counted late-arriving when its business date is older than the newest one in the table), unchanged (same row hash: a replay), corrected (updated; the earlier version stays in the Delta history) or stale (an older version delivered late: not applied, kept in `data/silver/<source>/_superseded/<table>`). Delta's commit metrics must equal these counts | Corrections and late arrivals have a deterministic outcome, and every row is accounted for (H3) |
| SL-7 | Every write of a batch carries the Bronze batch id (`bronze_run_id`) as Delta commit metadata. A batch already in the table's history is skipped, and so are its quarantine and superseded appends. Delta 3.3.2 does not commit a MERGE or an append that changes no row, so such a batch is recorded with a table-property commit (`omop_lakehouse.last_bronze_run_id`) carrying the same metadata | A run that stopped part-way can run again without duplicates; a replay is recorded (M1) |
| SL-8 | The snapshot entry of a Delta table names its Delta version. Readers read that version (time travel) and check the snapshot's row count and fingerprint. A Delta table that merged in a run that is not published is reported HELD with its Delta version; readers keep the current snapshot's version | An older snapshot can be rebuilt for its Delta tables; an unpublished merge is invisible to readers |
| SL-9 | Bronze `deliveries:` sources (CSV): one folder per delivery with a `delivery.json` (`delivery_id`, `extracted_at` with a time zone, and per file the table, SHA-256 and rows, in place of the download manifest and the Week 1 counts). Deliveries are ingested in `delivery_id` order, one batch per file (`_run_id=<run id>-<delivery id>`); the ledger records `delivery_id` and `extracted_at` (UTC), the version time of incremental tables. A failed delivery holds the later deliveries of its table in that run | Change sets keep their order and their chain of custody |
| SL-10 | Local storage only: an S3 location raises `IncrementalError` | Delta Lake on S3 and AWS Glue is not built yet |

## Consequences

- New dependency: the two Delta Lake jars, in the Spark image and the CI test job.
- Behaviour change: Silver published before `e8f3463` has no snapshot, so each source's Silver must run once before
  its next CDM build. The orchestrated pipeline (ADR-010) runs Silver first.
- No source lists `incremental:` tables or `deliveries:` yet. The merge and the deliveries run in the tests only, on
  small synthetic claims.
- A full-load Parquet table keeps no history, so an older snapshot can be rebuilt for its Delta tables only.
- The reference checks of an incremental table run when a batch is merged, not again when its parent changes later.
- Tests:
  - `test_snapshot.py`, and snapshot cases in the Silver and CDM build tests;
  - `test_silver_incremental.py` (marker `delta`, 10 tests): initial load; second load; replay; correction; late
    arrival and an older version arriving late; failed run and recovery; snapshot mismatch; incremental result equal
    to a full load of the surviving rows; config checks; two deliveries through Bronze and Silver;
  - `test_bronze.py`: 10 delivery tests.
  - `delta` tests are skipped locally without `OMOP_DELTA_JARS` and are an error in CI (`tests/conftest.py`).
- Not done:
  - an incremental run on real data (DE-SynPUF);
  - a runbook;
  - an incremental CDM rebuild;
  - CDC deletes;
  - Delta Lake on S3 and AWS Glue.

## Validation

| When | Where | Result |
| --- | --- | --- |
| 2026-12-14, `e8f3463` | Linux sandbox; project machine (Windows 11, Spark container) | 298 passed; package coverage 90.17% (sandbox), 90.07% (project machine). Real data, `mimic_iv_demo` through the orchestrator: Silver 10/10 PASS, snapshot `20261214T113112Z-885c7c4c` committed with 10 tables; the CDM build read it as consistent, and every CDM fingerprint was unchanged except `cdm_source` (build date and commit). The FHIR CDM build without a Silver snapshot stopped in its inputs step |
| 2026-12-14, `7a5ee8a` | Linux sandbox with the Delta jars; project machine (Spark image rebuilt, both jars checked against their SHA-256 by the build) | 318 passed; package coverage 90.46% (sandbox), 90.37% (project machine). No run on real data |
| 2026-12-15, PR #4 (merged with `main`: PySpark 3.5.8) | GitHub Actions | 323 passed, 0 skipped, including the PostgreSQL and Delta Lake tests; package coverage 93.16% |
| 2026-12-15 | Project machine | Spark image `omop-spark:3.5.8-py3.11` rebuilt with the Delta jars; smoke test 5/5 (it does not exercise Delta) |
