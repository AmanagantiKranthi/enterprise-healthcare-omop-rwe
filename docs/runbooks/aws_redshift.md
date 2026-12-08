# Runbook: the Gold warehouse on Amazon Redshift Serverless

Decisions: ADR-008 AW-10. Infrastructure: `infra/terraform/envs/dev/redshift.tf`. Run from the repository root in
PowerShell, as the deployer (`student01`), with the local PostgreSQL container running (`docker start
omop-postgres`): every step is checked against the local build. `py` = `.\.venv\Scripts\python.exe`.

Prerequisites: the Terraform stack applied (namespace and workgroup `omop-lakehouse-dev`); the CDM published on S3 by
the Glue runs (`aws_glue.md`); the Athena bundle in `vocab/<release>/` (git-ignored, licensed); the local cohort
generations and marts (`scripts/cohorts.py`, `scripts/rwe_t2dm.py`).

| # | Step | Command | Check |
| ---: | --- | --- | --- |
| 1 | Vocabulary | `py scripts\aws_redshift.py vocab --release athena_v20260829_onc` | `PASS` for `vocabulary`, `concept`, `concept_ancestor`: Redshift rows = data lines of the file |
| 2 | CDM | `py scripts\aws_redshift.py cdm --schema cdm_mimic` (claims: `--schema cdm_synpuf`) | `PASS` per table: Redshift rows = local PostgreSQL rows |
| 3 | Cohort and Gold mart | `py scripts\aws_redshift.py gold --source MIMIC` (claims: `--source SYNPUF`) | cohort 9/9 and mart 81/81 aggregates equal to PostgreSQL; one row per person |
| 4 | Cost | `py scripts\aws_redshift.py usage` | RPU-seconds and USD per day |

Every step can be run again: a table is dropped, created and loaded in one transaction (Data API batch), and the
cohort and mart rows of the cohort definition are replaced. Evidence: `docs/evidence/aws/redshift_*.md`.

How the loads work:

- Vocabulary: each Athena file is split into gzip parts of 5 million lines (header in each part; `mtime` 0, so the
  same file gives the same bytes and a second upload is skipped), uploaded to
  `s3://<cdm bucket>/vocabulary/athena/<release>/<table>/` with S3-verified SHA-256, and loaded with
  `COPY ... MANIFEST GZIP DELIMITER '\t' IGNOREHEADER 1 DATEFORMAT 'YYYYMMDD' EMPTYASNULL TRUNCATECOLUMNS`. The local
  PostgreSQL copy is checked first for values longer than the Redshift column in bytes (none in release
  `athena_v20260829_onc`).
- CDM: the run folder named by each table's `_current.json` pointer, through a manifest of its `.parquet` files
  (`s3://<cdm bucket>/_redshift/manifests/`), so no other file in the folder is read. Tables with FLOAT columns load
  through a NUMERIC(38,10) staging table (the Parquet type) and an INSERT.
- Gold: `sql/cohorts/t2dm_check.sql` writes the cohort into `results.cohort` / `results_synpuf.cohort` with the WebAPI
  cohort definition id; `sql/gold/rwe_t2dm_redshift.sql` builds `gold.t2dm_patient` / `gold.t2dm_patient_synpuf`.
  A change to the mart's logic goes into both Gold SQL files; step 3 shows whether they still agree.

Ad hoc queries: Redshift console, Query Editor v2, workgroup `omop-lakehouse-dev`, "AWS Secrets Manager" with the
secret `redshift!omop-lakehouse-dev-omop_admin` (as the deployer), or the Data API
(`aws redshift-data execute-statement --workgroup-name omop-lakehouse-dev --database omop --secret-arn <arn> --sql ...`).

## Troubleshooting

| Symptom | Cause | Action |
| --- | --- | --- |
| `CreateNamespace`: KMS `InvalidArnException` for `AWSServiceRoleForRedshift` | first Redshift resource in the account: the service-linked role was created in the same call and was not yet visible to KMS | apply the plan again after a few minutes, or create the role first (`aws iam create-service-linked-role --aws-service-name redshift.amazonaws.com`) |
| No output for a while | the workgroup is starting, or a COPY is running | the script prints the statement status every 30 s and cancels it after 30 minutes; `aws redshift-data list-statements --status ALL --max-items 5` shows recent statements |
| `Redshift error: FAILED ... COPY` | type or length mismatch, missing file | `SELECT * FROM sys_load_error_detail ORDER BY start_time DESC LIMIT 20` |
| Queries refused with a usage-limit message | the daily limit of 8 RPU-hours was reached | wait for the next day (UTC), or raise `amount` in `redshift.tf` after checking the cost |
| `gold`: aggregates differ | the two Gold SQL files no longer agree, or the CDM differs | run step 2 again (rows), then compare the two SQL files |

## Cost

4 RPU = USD 1.71 per hour of query time in `ap-south-1`; nothing while idle. The first full run (both sources,
vocabulary, cohorts, marts) used 2,880 RPU-seconds (USD 0.34). Managed storage USD 0.0261 per GB-month; the secret
USD 0.40 per month. `terraform destroy` deletes the namespace with its data and the secret.
