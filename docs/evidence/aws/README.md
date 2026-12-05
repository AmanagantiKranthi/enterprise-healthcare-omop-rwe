# Evidence from AWS runs

Written by `scripts/aws_glue.py` (ADR-008 AW-12).

- `upload_<source>.md`: what `upload` sent to S3, every file with an S3-verified SHA-256.
- `silver_<source>.md`, `omop_<schema>.md`: the evidence the Glue job wrote, copied from
  `s3://<artifacts bucket>/runs/<job run id>/evidence/`. The same writer makes the local evidence, so phrases such as
  "the Parquet files stay local" and the `data/_runs/` manifest path describe the Glue driver's disk: on AWS the tables
  are in the `silver` and `cdm` buckets, and the run manifest and log are under `runs/<job run id>/_runs/` (copied to
  the git-ignored `logs/glue_runs/`).
- `glue_runs.md`: every job run, failed ones included, with time, DPU-seconds, cost and the fingerprint comparison
  with the local evidence of the same step.
