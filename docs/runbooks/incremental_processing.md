# Runbook: incremental Silver tables (Delta Lake, ADR-011)

How Bronze deliveries are merged into Delta Lake Silver tables, how to run the demonstration on CMS DE-SynPUF claims,
and what to do when something fails. All commands: Windows PowerShell at the repository root. `spark` below is
`docker compose -f docker/compose.yaml --profile spark run --rm spark`.

## How it works

1. A source with `deliveries:` in `config/lakehouse/bronze.yaml` receives change sets: one folder per delivery under
   `data/landing/<source>/deliveries/<delivery id>/`, each with a `delivery.json`:

   ```json
   {"delivery_id": "D002", "extracted_at": "2010-01-31T00:00:00Z",
    "files": [{"path": "inpatient_claims.csv", "table": "inpatient_claims", "sha256": "<hex>", "rows": 208}]}
   ```

   Bronze checks each file's SHA-256 and row count against it, ingests deliveries in id order as one batch per file
   (`_run_id=<run id>-<delivery id>`) and records `delivery_id` and `extracted_at` (UTC) in the ledger. A file whose
   SHA-256 is already in the ledger is skipped. A delivery file must have rows: leave a table without changes out.
2. A table under `incremental:` of its source in `config/lakehouse/silver.yaml` is a Delta table. Each Silver run
   merges every Bronze batch of the table it has not merged yet, in ledger order. Each batch is checked like a
   full-load table; then each row is inserted, unchanged, corrected or stale (survivorship: the latest
   `extracted_at` wins; ADR-011 IS-6).
3. One Delta commit per batch, with the Bronze batch id and the counts in its metadata. That history is how a rerun
   knows which batches are merged.
4. The Silver snapshot names the Delta version; the CDM builds read that version.

To make a table incremental:

```yaml
  my_source:
    ...
    incremental:
      my_table: {version_time: _extracted_at, business_date: my_date_column}
```

`version_time` is `_extracted_at` (deliveries only) or a date/timestamp column of the table; `business_date` (optional)
is the date used to count late-arriving records. The table needs a `key`. Not for FHIR (adapter) sources.

## Prerequisites

| What | Check |
| --- | --- |
| Spark image with the Delta Lake jars (TASK 04) | `docker compose -f docker/compose.yaml --profile spark run --rm spark sh -c 'echo $OMOP_DELTA_JARS'` prints two jar paths |
| Sample 1 archives in `data/landing/cms_desynpuf_sample1/` (the demonstration reads them) | `pipeline_cms_desynpuf.md` step 1 |
| Vocabulary snapshot `data/silver/vocab/` (the CDM builds need it) | `docs/evidence/vocab_snapshot.md` PASS |

## Demonstration: CMS DE-SynPUF claims

`python3.11 -m omop_lakehouse.quality.incremental_demo make` writes deliveries made from the claims of 1,000 Sample 1
beneficiaries (the module docstring lists D001–D006: three yearly deliveries, a replay, corrections with held-back
2008 claims, and an older extract delivered last), the reference source `cms_inc_demo_ref` (one full delivery of
the original rows) and `data/landing/cms_inc_demo/expected.json` (the outcome every step must report).

| Step | Command | Expected |
| --- | --- | --- |
| 1. Deliveries D001–D003, Bronze, Silver | `spark sh -c "python3.11 -m omop_lakehouse.quality.incremental_demo make --upto D003 && python3.11 -m omop_lakehouse.ingestion.bronze --source cms_inc_demo && python3.11 -m omop_lakehouse.silver.build --source cms_inc_demo"` | Bronze 12 files ingested; Silver 8/8 PASS; inpatient and outpatient claims at Delta version 2 |
| 2. Deliveries D004–D006, Bronze, Silver (incremental tables only) | `spark sh -c "python3.11 -m omop_lakehouse.quality.incremental_demo make && python3.11 -m omop_lakehouse.ingestion.bronze --source cms_inc_demo && python3.11 -m omop_lakehouse.silver.build --source cms_inc_demo --tables inpatient_claims outpatient_claims"` | D004 outpatient skipped by Bronze (same SHA-256 as D003); D004 inpatient unchanged; D005 corrected and late; D006 stale; versions 5 and 4 |
| 3. The same again (nothing new) | `spark sh -c "python3.11 -m omop_lakehouse.ingestion.bronze --source cms_inc_demo && python3.11 -m omop_lakehouse.silver.build --source cms_inc_demo --tables inpatient_claims outpatient_claims"` | Bronze: every file skipped; Silver: "no new Bronze batch; table unchanged", same versions |
| 4. Reference source and both CDMs (Parquet only) | `spark sh -c "python3.11 -m omop_lakehouse.ingestion.bronze --source cms_inc_demo_ref && python3.11 -m omop_lakehouse.silver.build --source cms_inc_demo_ref && python3.11 -m omop_lakehouse.omop.claims_build --source cms_inc_demo --schema cdm_synpuf_inc --skip-database && python3.11 -m omop_lakehouse.omop.claims_build --source cms_inc_demo_ref --schema cdm_synpuf_inc_ref --skip-database"` | Silver 8/8 PASS; both builds PASS |
| 5. Check | `spark python3.11 -m omop_lakehouse.quality.incremental_demo check` | `PASS: 0 difference(s)`; evidence `docs/evidence/incremental_demo_cms.md` |

Steps 2 and 3 use `--tables` so that the full-load Parquet tables of step 1 stay published and the step 1 snapshot
can still be read as committed (step 5 reads every snapshot again). Without `--tables` the Parquet tables are
rebuilt with the same content under a new run id, and older snapshots can no longer be read.

Evidence written: `bronze_cms_inc_demo.md`, `silver_cms_inc_demo.md`, the same for `cms_inc_demo_ref`,
`omop_cdm_synpuf_inc.md`, `omop_cdm_synpuf_inc_ref.md` and `incremental_demo_cms.md`.

To start the demonstration again, delete `data/landing/cms_inc_demo*`, `data/bronze/cms_inc_demo*`,
`data/silver/cms_inc_demo*`, `data/quarantine/cms_inc_demo*` and `data/omop/cdm_synpuf_inc*` (all git-ignored).

## Looking at a Delta table

| Question | How |
| --- | --- |
| Which batches were merged, with what counts | The evidence of each Silver run (section "Incremental tables"); for the demonstration also `incremental_demo_cms.md`, read from the tables' `_delta_log`. In Spark: ``DESCRIBE HISTORY delta.`<path>` `` (column `userMetadata`) |
| The table as a snapshot saw it | `--silver-snapshot <id>` on the CDM build, or `spark.read.format("delta").option("versionAsOf", <version>)` |
| Versions that were not applied | `data/silver/<source>/_superseded/<table>` (Delta; `_reasons` = `stale_version`) |
| Rows that failed a check | `data/quarantine/<source>/<table>` (Delta for incremental tables) |

## Failures and recovery

| Symptom | Cause | What to do |
| --- | --- | --- |
| Bronze `SHA-256 check against delivery Dxxx (delivery.json): MISMATCH` | The file changed after `delivery.json` was written, or a copy was incomplete | Get the delivery again. The later deliveries of that table wait ("not ingested: delivery Dxxx of this table failed") |
| Bronze `extracted_at must be an ISO 8601 time with a zone` | `delivery.json` without a zone | Fix the delivery (the zone is part of the contract) |
| Bronze `... has no rows (leave a table without changes out of the delivery)` | A delivery file with a header only. Bronze stops the whole source at planning, so nothing of it is ingested | Leave that table out of `delivery.json` and the folder, then run Bronze again. The demo generator refuses to write such a file (`deliveries without rows`) |
| Silver FAIL on an incremental table, the others HELD | A batch failed a gate (quarantine rate, schema, Delta count check) | Read the note. Earlier batches of this run may already be merged (HELD: "merged into Delta version N"); readers keep the current snapshot. Fix the cause and run Silver again: merged batches are skipped, the quarantine is not appended twice |
| `the Delta history starts at version N, not 0` | Log entries expired (a table created without the ten-year retention, or `delta.logRetentionDuration` changed) | Do not merge into this table. Rebuild it from Bronze into a new path, or record the merged batches another way first (ADR-011 IS-11) |
| `Delta reports {...} for N inserted and M corrected rows` | Delta's MERGE metrics disagree with the classification | A defect: keep the table, report the run manifest; do not rerun until understood |
| CDM build `... Delta version N does not match the snapshot's rows and fingerprint` or `cannot be read` | The Delta table was changed outside the pipeline, or files were removed (`VACUUM`) | Restore the table files; never run `VACUUM` or edit `_delta_log` |
| `incremental (Delta Lake) tables are local only for now; not enabled on S3` | Silver on Glue with an incremental table | Local only (ADR-011 IS-10) |

Never delete a delivery folder that Bronze has ingested, and never edit `_delta_log`: the ledger, the Delta history
and the snapshots refer to each other.
