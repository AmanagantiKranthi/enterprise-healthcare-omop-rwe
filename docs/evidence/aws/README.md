# Evidence from AWS runs

Written by `scripts/aws_glue.py` (ADR-008 AW-12).

- `upload_<source>.md`: what `upload` sent to S3, every file with an S3-verified SHA-256.
- `silver_<source>.md`, `omop_<schema>.md`: the evidence the Glue job wrote, copied from
  `s3://<artifacts bucket>/runs/<job run id>/evidence/`. The same writer makes the local evidence, so phrases such as
  "the Parquet files stay local" and the `data/_runs/` manifest path describe the Glue driver's disk: on AWS the tables
  are in the `silver` and `cdm` buckets, and the run manifest and log are under `runs/<job run id>/_runs/` (copied to
  the git-ignored `logs/glue_runs/`).
- `redshift_vocab.md`, `redshift_cdm_<schema>.md`, `redshift_gold[_synpuf].md`, `redshift_usage.md`: written by
  `scripts/aws_redshift.py` (ADR-008 AW-10): rows loaded into Redshift against the Athena files and the local
  PostgreSQL tables, the cohort and mart comparisons (aggregates compared, never shown), and the RPU-seconds charged.
- `monitoring.md`: written by `scripts/aws_monitoring_check.py`: the alert path (subscription, trail delivery, the
  deployed filter and rule patterns against sample events, alarm actions).
- `iam_review.md`, `cost.md`: written by `scripts/aws_review.py`: IAM Access Analyzer findings for every project
  policy and what each service role may do; cost per service and record type for the month so far.
- `glue_runs.md`: every job run, failed ones included, with time, DPU-seconds, cost and the fingerprint comparison
  with the local evidence of the same step.

The SynPUF OMOP run of 2026-12-08 08:21 shows 7/16 equal fingerprints: it ran before the local key maps were on S3,
so visits and care sites got new IDs (row counts were equal in every table). The run at 08:36, after
`scripts/aws_glue.py keymaps --schema cdm_synpuf`, is the one that counts (15/16; ADR-008 AW-12).
