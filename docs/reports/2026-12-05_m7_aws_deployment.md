# Milestone 7 report: AWS deployment — Terraform foundation, Glue pipeline, Redshift Gold warehouse, alerts and review

| Item | Value |
| --- | --- |
| Period | 2026-12-05 to 2026-12-13, Phase D (Milestone 7; called Week 7 in older documents) |
| Roles | Claude (AI assistant) wrote the Terraform, code and documents and made the ADR-008 decisions under the project owner's blanket approval of 2026-12-05; every apply followed a Terraform plan and a cost estimate that Claude checked; no item-by-item owner review is recorded. The owner holds the AWS account and handled every sign-in, MFA device and credential. See `docs/project_roles.md` |
| Repository | `enterprise-healthcare-omop-rwe`, branch `main` |
| Commits | `cbcffa2` (Task 2); `aa1b717` (prices); `a70b579`, `7370976`, `86e3d75`, `c5ce2c2`, `4090824`, `ef6e06d` (Task 3); `15da5a6` (Task 4); `bebd92c`, `aceb3b3`, `aaf6147`, `87cdacd` (Task 5), plus the commit that adds this report |
| Status | Tasks 1–5 complete. Deployed on AWS in `ap-south-1` with Terraform: 69 resources (foundation 48, Glue 4, Redshift 6, alerts 11). The local platform stays the reference; AWS runs the same code. |
| Data on AWS | MIMIC-IV Demo 2.2 and CMS DE-SynPUF Sample 1 (raw, Bronze, Silver, CDM), the vocabulary tables the jobs read, in private buckets and Redshift (ADR-008 AW-8) |
| Spend | USD 2.67 for the month to 2026-12-13 (USD 2.26 usage + USD 0.41 GST); Redshift on the Serverless free trial |

Every number in this report is copied from a committed evidence file under `docs/evidence/` (AWS: `docs/evidence/aws/`).

## 1. Summary

- Infrastructure as code: one Terraform stack (`infra/terraform/envs/dev`, module `secure_bucket`), remote state in
  S3 with a lock file, every apply from a saved, reviewed plan; an IAM model in which the deployer can manage only
  the project's own roles (ADR-008 AW-2).
- The pipeline on AWS Glue 5.1 Flex runs the same `omop_lakehouse` code as the local Spark container; one storage
  module switches between local folders and S3 run folders with a `_current.json` pointer. Both sources give the
  local fingerprints in every table but `cdm_source`, which names the commit by design.
- A Redshift Serverless Gold warehouse (4 RPU, private, Data API only) holds the vocabulary tables the Gold SQL
  needs, both CDMs, the T2DM cohort and the Gold marts; every load and the marts equal the local PostgreSQL build.
- Alerts for root use, failed Glue runs and Redshift compute, tested with sample events and by a real root sign-in;
  all 16 project policies pass IAM Access Analyzer; the deployer now signs in with MFA.

## 2. Delivery by task

| Task | Delivered | Gate | Commits | Evidence |
| --- | --- | --- | --- | --- |
| 1. Account and access | IAM group `omop-lakehouse-deployers` (`PowerUserAccess` + inline `omop-lakehouse-iam`), Billing access for IAM, pre-existing resources listed and left alone | Access Analyzer: 0 findings on the inline policy; deployer checks 5/5 | `cbcffa2` | `docs/evidence/aws_foundation.md`, ADR-008 AW-2 |
| 2. Foundation | KMS keys `data` and `audit`, 6 buckets, multi-region trail, USD 20 budget; state moved to S3 | Plan 48 to add, reviewed; after apply: trail logging, rotation on, SSE-S3 upload denied, default upload SSE-KMS, plan "No changes" | `cbcffa2`, `aa1b717` | `aws_foundation.md`, `aws_prices_ap_south_1.md` |
| 3. Pipeline on Glue | `common/lake.py`; Glue job, role and catalog database; `scripts/aws_glue.py` (deploy, upload, keymaps, run) | Local rebuild unchanged after the refactor (Silver 10/10, CDM 11/12); MIMIC Silver 10/10, CDM 11/12; SynPUF Silver 8/8, CDM 15/16 | `a70b579`, `7370976`, `86e3d75`, `c5ce2c2`, `4090824`, `ef6e06d` | `docs/evidence/aws/glue_runs.md`, `upload_*.md`, `silver_*.md`, `omop_cdm_*.md` |
| 4. Redshift Gold | `redshift.tf`; `scripts/aws_redshift.py` (vocab, cdm, gold, usage); `sql/gold/rwe_t2dm_redshift.sql` | Rows = source in every table (3 vocabulary, 12 MIMIC, 16 SynPUF); cohort 9/9 and mart 81/81 aggregates = PostgreSQL on both sources | `15da5a6` | `docs/evidence/aws/redshift_*.md`, `docs/runbooks/aws_redshift.md` |
| 5. Alerts and review | `monitoring.tf`; `scripts/aws_monitoring_check.py`; `scripts/aws_review.py` (iam, cost); deployer MFA | Alert checks 15/15; live root alarm; Access Analyzer 0 findings on 16 policies | `bebd92c`, `aceb3b3`, `aaf6147`, `87cdacd` | `monitoring.md`, `iam_review.md`, `cost.md` |

## 3. Key results

| Area | Result |
| --- | --- |
| Foundation | 48 resources; trail logging with no delivery error; key rotation on (365 days); an upload asking for SSE-S3 refused by the bucket policy; an upload without a header stored with SSE-KMS and the data key |
| Glue, MIMIC demo | 2 G.1X Flex workers: Silver 207 s (10/10 fingerprints), OMOP 455 s (11/12, `cdm_source` by design) |
| Glue, SynPUF Sample 1 | 10 workers, 144 shuffle partitions: Silver 818 s (8/8), OMOP 642 s (15/16) after the key maps were moved; the first OMOP run without them gave 7/16 with equal row counts |
| Glue cost | USD 1.83 at list price for all runs, failed and repeated ones included; Cost Explorer: USD 1.65 for Glue to 2026-12-13 |
| Redshift vocabulary | `concept` 6,745,525, `concept_ancestor` 82,386,198 (14 s from 17 gzip parts), `vocabulary` 63 rows = the Athena files; no value longer than its column in bytes |
| Redshift CDM | MIMIC 12/12 and SynPUF 16/16 tables, rows = local PostgreSQL (SynPUF `condition_occurrence` 16,092,043 rows in 21 s); 4 tables through a NUMERIC(38,10) staging table |
| Redshift Gold | Cohort 29 (MIMIC) and 67,667 (SynPUF) persons, 9/9 aggregates = the WebAPI generation; marts 81/81 aggregates = PostgreSQL, one row per person; SynPUF mart 39 s at 4 RPU |
| Redshift cost | 2,880 RPU-seconds (USD 0.34 at list price) for all loads and marts; paid by the Serverless free trial (USD 299.33 of 300 left on 2026-12-13) |
| Alerts | 15/15 checks: subscription confirmed, trail delivering to CloudWatch Logs, deployed filter and rule patterns tested on 9 sample events, both alarms notify the topic, test e-mail received; real root sign-ins on 2026-12-13 → ALARM at 01:51 UTC → e-mail; SNS 5 delivered, 0 failed |
| Policy review | 16 policies (deployer group, 3 roles' trust and inline policies, 6 buckets, 2 keys, topic): 0 findings after fixing a redundant log ARN and a condition operator |
| Spend to 2026-12-13 | Glue 1.65, KMS 0.45, S3 0.12, Secrets Manager 0.05, tax 0.41 = USD 2.67; CloudWatch within the always-free tier |

## 4. Decisions

| Id | Decision | Where |
| --- | --- | --- |
| D-1 | Region `ap-south-1`; prefix `omop-lakehouse-dev-`; tags on everything; resources without the prefix are never touched | ADR-008 AW-1, AW-11 |
| D-2 | Deployer group with `PowerUserAccess` + IAM limited to `/omop-lakehouse/` roles and `PassRole` of those roles only | AW-2 |
| D-3 | Two customer managed keys (data, audit); SSE-KMS with Bucket Keys; TLS-only and KMS-only bucket policies | AW-4, AW-5 |
| D-4 | Glue 5.1 Flex, the runtime of the local container; Glue 6 / Spark 4 deferred until a Spark 4.1 image and tests exist | AW-9, ADR-003 |
| D-5 | Bronze stays local and is uploaded; Silver and OMOP run on Glue; S3 run folders with a `_current.json` pointer instead of a rename | AW-12 |
| D-6 | Key maps are state: they move with the CDM to a new platform | ADR-007 CK-1 note, AW-12 |
| D-7 | Redshift Serverless 4/4 RPU, private, Data API with the managed secret, daily usage limit; official OHDSI Redshift DDL; vocabulary limited to the tables the Gold SQL reads | AW-10 |
| D-8 | Alerts through one SNS topic; topic not KMS-encrypted (alarms and EventBridge cannot use the AWS managed SNS key; metadata only) | ADR-008 consequences, `monitoring.tf` |
| D-9 | Keep the stack until the end of Week 8 for interview preparation, then destroy | ADR-008 consequences |

## 5. Problems and fixes

| Problem | Cause | Fix |
| --- | --- | --- |
| `-backend-config=backend.tfbackend` read wrongly | Windows PowerShell 5.1 splits the argument at the dot | Quote the whole argument |
| State upload refused by the bucket policy | The S3 backend with `encrypt = true` alone asks for SSE-S3 | `kms_key_id` in the backend configuration |
| Glue: `argument --JOB_RUN_ID: conflicting option string` | `getResolvedOptions` reserves it | Read it from the resolved arguments without asking for it (`86e3d75`) |
| Glue: `ConcurrentRunsExceededException` | One run at a time; the slot frees a little after a run ends | `run` retries every 20 s |
| SynPUF OMOP on Glue: 7/16 fingerprints, row counts equal | The run started without the local key maps, so visits and care sites got new IDs | `scripts/aws_glue.py keymaps`; rerun 15/16 |
| Redshift `CreateNamespace`: KMS `InvalidArnException` | The call created the Redshift service-linked role and asked KMS for a grant before the role was visible | Apply the same plan again; documented as an account prerequisite |
| Parquet decimal(38,10) vs official Redshift DDL FLOAT | The lake keeps the PostgreSQL DDL types | NUMERIC(38,10) staging table and INSERT for the 4 affected tables |
| A bare `NUMERIC` in the Redshift mart would round HbA1c 7.2 to 7 | Redshift's default precision is (18,0) | `double precision` for the HbA1c columns |
| First alert subscription never active | SNS deletes unconfirmed subscriptions after 48 hours | Apply again, confirm at once; documented in the Terraform README |
| Access Analyzer: `REDUNDANT_RESOURCE`, `TYPE_MISMATCH` | A log ARN covered by another; `ArnEquals` on a string condition key | Removed the ARN; `StringEquals` |
| No Redshift line in Cost Explorer or on the bill | The Serverless free trial pays for the usage | Recorded; list price kept in the evidence |
| `student01` could not assign its own MFA device | The deployer may not manage IAM users (by design) | Assigned by the root user once |

## 6. Limits

- Not a HIPAA compliance claim: no BAA, risk analysis or review; the data are open or synthetic
  (`docs/security/security_and_privacy.md`).
- The deployer uses a long-lived access key and `PowerUserAccess`; S3 data events are not recorded.
- Bronze ingestion, Achilles, DataQualityDashboard and WebAPI/ATLAS stay local; on Redshift the cohort comes from the
  project's second implementation of the definition, not from WebAPI's own SQL (follow-up: SqlRender for Redshift).
- One environment (`dev`), one region, no backup plan beyond bucket versioning and Redshift's recovery points.

## 7. Next

Week 8 (Phase E): security and privacy documentation, interview preparation on the live stack, the final report,
then `terraform destroy` (`docs/runbooks/aws_teardown.md`).
