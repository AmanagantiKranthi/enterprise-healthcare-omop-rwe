# Runbook: the pipeline on AWS Glue

Decisions: ADR-008 (AW-9 Glue 5.1 Flex, AW-12 storage and publishing). Infrastructure: `infra/terraform/envs/dev`
(`glue.tf`). Run from the repository root in PowerShell, as the deployer (`student01`). `py` =
`.\.venv\Scripts\python.exe`.

Prerequisites: the local pipeline has produced Bronze, the vocabulary snapshot and, for claims, the key maps
(`pipeline_mimic_iv_demo.md`, `pipeline_cms_desynpuf.md`); the code to deploy is committed.

| # | Step | Command | Check |
| ---: | --- | --- | --- |
| 1 | Deploy the code | `py scripts\aws_glue.py deploy` | `bundle omop_bundle-<hash>.zip … from <commit>`; refuses uncommitted code |
| 2 | Upload a source | `py scripts\aws_glue.py upload --source mimic_iv_demo` | `docs/evidence/aws/upload_<source>.md`; files already on S3 with the same SHA-256 are skipped |
| 3 | Key maps (claims, first run on a new platform) | `py scripts\aws_glue.py keymaps --schema cdm_synpuf` | `published as run=local-<hash>`; without it the build numbers visits and care sites afresh |
| 4 | Silver | `py scripts\aws_glue.py run --step silver --source mimic_iv_demo` | `SUCCEEDED`; fingerprints vs local all equal |
| 5 | OMOP CDM | `py scripts\aws_glue.py run --step omop --source mimic_iv_demo` (claims: `--step omop_claims --source cms_desynpuf_sample1`) | `SUCCEEDED`; all equal except `cdm_source` |

SynPUF Sample 1 settings: `--workers 10 --shuffle-partitions 144 --timeout 90` (Silver) and `--timeout 120` (OMOP).
MIMIC: the defaults (2 workers, 8 partitions, 60 minutes).

Each run appends a line to `docs/evidence/aws/glue_runs.md` (seconds, DPU-seconds, cost) and copies the job's
evidence to `docs/evidence/aws/`; the job's manifest and log go to the git-ignored `logs/glue_runs/<job run id>/`.

## Troubleshooting

| Symptom | Cause | Action |
| --- | --- | --- |
| `argument --JOB_RUN_ID: conflicting option string` | the entry script asked `getResolvedOptions` for a reserved Glue argument | fixed in `86e3d75`; do not add `JOB_RUN_ID`, `JOB_ID` or `SECURITY_CONFIGURATION` to its list |
| `ConcurrentRunsExceededException` | the job allows one run; Glue frees the slot shortly after a run ends | `run` retries every 20 s for 5 minutes |
| CDM row counts equal, fingerprints differ in visit and event tables | key maps missing on S3 | step 3, then step 5 again |
| Run fails with "executor termination" | Flex capacity was reclaimed | run again; for a deadline, switch the job to the standard execution class (USD 0.44 instead of 0.29 per DPU-hour) |
