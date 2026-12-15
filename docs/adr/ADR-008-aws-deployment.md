# ADR-008: AWS deployment — account, identity, encryption, storage, audit and cost guardrails

- Status: AW-1 to AW-9 and AW-11 Accepted (2026-12-05); AW-12 Accepted 2026-12-08 (both sources verified on
  Glue); AW-10 Accepted 2026-12-08 (CDM and Gold marts verified on Redshift). Closes the open item of ADR-003
  (Glue 5.1 vs 6.0). The stack was removed on 2026-12-15 (see Consequences, teardown done).
- Roles: see `docs/project_roles.md`
- Scope: Milestone 7, Phase D (2026-12-05 to 2026-12-13; called Week 7 in older documents). The local platform
  (Milestones 1–6) stays the reference; AWS runs the same code.

## Context

- Account: the project owner's personal AWS account. It already holds 3 S3 buckets, 2 Glue databases, 1 budget and
  an IAM group `dataengineeringstudents` that belong to other work. On 2026-12-05 it had no CloudTrail trail and no
  Redshift Serverless workgroup (AWS CLI `describe-trails`: 0, `list-workgroups`: 0).
- Deployer: IAM user `student01`, AWS CLI 2.43.0 with a long-lived access key on the developer machine,
  Terraform 1.17.2. Until 2026-12-05 `student01` could not use IAM, Redshift Serverless, CloudTrail or Budgets.
- Data: MIMIC-IV Clinical Database Demo 2.2 (open access), CMS DE-SynPUF Sample 1 (synthetic public use file),
  the Athena vocabulary bundle `athena_v20260829_onc` (no CPT-4), and the CDMs built from them (ADR-002, ADR-007).

## Decisions

| Id | Topic | Decision | Why |
| --- | --- | --- | --- |
| AW-1 | Region | `ap-south-1` (Mumbai) for every regional resource | Closest region to the owner; AWS Glue 6.0 is available in every Glue region and Redshift Serverless offers the 4-RPU minimum in Mumbai (announced 2025-06-30) |
| AW-2 | Identity | Deploy as `student01` through group `omop-lakehouse-deployers`: AWS managed `PowerUserAccess` + inline policy `omop-lakehouse-iam` (below). Service roles live under the IAM path `/omop-lakehouse/`. Root only for account-level tasks | `PowerUserAccess` allows every service but IAM, Organizations and Account management, and already includes `iam:CreateServiceLinkedRole`; the inline policy adds IAM management of the project's own roles and policies only and `iam:PassRole` of those roles only, so the deployer cannot change other IAM users, roles or policies |
| AW-3 | Infrastructure as code | Terraform ≥ 1.10, provider `hashicorp/aws ~> 6.0` with the committed lock file; `infra/terraform/modules/` + `infra/terraform/envs/dev/`; `allowed_account_ids` set; `default_tags`; every apply runs a saved, reviewed plan; local state until the foundation exists, then the `tfstate` bucket with S3 native locking (`use_lockfile`) | Reproducible, reviewable changes; a plan against the wrong account fails; the state bucket cannot hold its own creation state |
| AW-4 | Encryption | Two customer managed KMS keys: `alias/omop-lakehouse-dev-data` (data, artifact and state buckets; later Glue and Redshift) and `alias/omop-lakehouse-dev-audit` (CloudTrail logs). Automatic rotation on, 7-day deletion window. Key policies delegate to IAM (account statement); the audit key also lets CloudTrail generate data keys for this trail only (`aws:SourceArn`). Buckets use SSE-KMS with S3 Bucket Keys | Separate keys separate who can read data from who can read the audit trail; Bucket Keys cut KMS requests; customer managed keys give key policies and CloudTrail records of key use |
| AW-5 | Storage | One bucket per layer: `bronze` (source files + ingestion manifests), `silver` (cleaned Parquet), `cdm` (OMOP CDM and vocabulary Parquet), `artifacts` (job code, wheels, Spark temporary files), `tfstate`, `audit`. Name `omop-lakehouse-dev-<layer>-<account-id>`. Every bucket (module `secure_bucket`): ACLs disabled, public access blocked, versioning, SSE-KMS, TLS-only, uploads asking for a non-KMS encryption denied (not on `audit`, see AW-6), noncurrent versions deleted after 30 days, incomplete multipart uploads aborted after 7 days. Object keys keep the local relative paths, so the code switches by root (`data/...` → `s3://...`) | Layer boundaries become access boundaries (a job role gets only the buckets it needs); the same code runs locally and on AWS |
| AW-6 | Audit | One multi-region trail `omop-lakehouse-dev-trail`: management events (read and write) of every region, global service events, log file integrity validation, SSE-KMS with the audit key, logs kept 365 days. S3 data events are not recorded (see Consequences). The audit bucket does not deny non-KMS uploads: CloudTrail's documentation differs on whether digest files are written with SSE-S3 when the trail uses SSE-KMS, and such a deny would stop digest delivery (observed result recorded after the first digest file) | First trail in the account, so the first copy of management events is free; validation makes log tampering detectable |
| AW-7 | Cost guardrails | Account-wide monthly cost budget `omop-lakehouse-dev-monthly-cost`, e-mail alerts at 50 %, 80 % and 100 % of actual cost and at 100 % of forecast (no budget actions). IAM access to the Billing console activated (root, 2026-12-05) so the deployer can read Budgets and Cost Explorer. Redshift: base and maximum capacity 4 RPU and a daily RPU-hour usage limit. Glue: smallest worker count, job timeouts, one concurrent run. Show the plan and a cost estimate before every apply; `terraform destroy` at the end of Week 7 | Budgets without actions are free; an account-wide budget also catches untagged or forgotten resources; Redshift and Glue are the only services here that can cost more than a few dollars |
| AW-8 | Data in the cloud | Allowed: MIMIC-IV Demo raw files and its CDM; DE-SynPUF Sample 1 raw files and its CDM; the vocabulary tables of the Athena bundle (the snapshot the builds read), in the private `silver` and `cdm` buckets only. Not allowed: full MIMIC-IV (no credentialed access, ADR-002), CPT-4 (no UMLS licence), any public bucket or share. Exported reports keep the small-cell suppression of ADR-006 | Open-access and synthetic data only; vocabulary content stays private to the account that downloaded it |
| AW-9 | Glue version | AWS Glue 5.1 (Spark 3.5.6, Python 3.11, Scala 2.12, Java 17), Flex execution class for batch jobs | It is the runtime of the local Docker image (ADR-003), so the tested code is the deployed code. Since 2026-12-15 the image runs the PySpark 3.5.8 patch release for a security fix; Glue 5.1 runs 3.5.6 (ADR-003, update 2026-12-15). Glue 6.0 (Spark 4.1.1, Python 3.13, Scala 2.13) costs 30 % less per DPU-hour (Mumbai: 0.308 vs 0.44; Glue 5.x Flex: 0.29) and Glue 6.1 runs Spark 4.1.3 and Python 3.14, but Spark 4 changes behaviour; moving needs a Spark 4.1 local image and the golden and reconciliation tests first (follow-up) |
| AW-10 | Gold warehouse | Amazon Redshift Serverless (`redshift.tf`): namespace `omop-lakehouse-dev`, database `omop`, encrypted with the data key; admin password managed by Redshift in AWS Secrets Manager, encrypted with the data key (no password in Terraform state or in scripts); workgroup with base and maximum capacity 4 RPU, not publicly accessible, in the account's default VPC subnets (three AZs, looked up by Terraform, no IDs committed) with its own security group without inbound rules, no enhanced VPC routing; daily usage limit of 8 RPU-hours (USD 3.42) that turns user queries off; connection and user logs to CloudWatch Logs. Access only through the Redshift Data API with the admin secret. `COPY` through the namespace's default role `/omop-lakehouse/omop-lakehouse-dev-redshift-copy` (read `cdm` and `silver`, decrypt with the data key). Contents (`scripts/aws_redshift.py`): the vocabulary tables the Gold SQL reads (`concept`, `concept_ancestor`, and `vocabulary` for the release) from the Athena files, every CDM table the Glue build published, the T2DM cohort and the Gold marts; tables from the official OHDSI Redshift DDL and primary keys | Pay per second of query time; the 4-RPU minimum keeps a demo warehouse cheap; the Data API needs no network path into the VPC, so nothing listens on the internet |
| AW-11 | Naming and tags | Prefix `omop-lakehouse-dev-`; tags `Project`, `Environment`, `ManagedBy`, `Repository` on everything, `Layer` and `DataClassification` on buckets. Resources without the prefix are never imported, changed or deleted | The account holds other work; the prefix and tags make ownership and cost attribution clear |
| AW-12 | Pipeline on Glue | Bronze ingestion stays the tested local job (zip archives, SHA-256 against the download manifests, ledger); its outputs (landing files as published, Bronze Parquet, `_ledger.jsonl`, manifests) and the vocabulary snapshot (Parquet + `_snapshot.json`) are uploaded to S3 with SHA-256 checks. Silver and OMOP run as Glue 5.1 Flex jobs with `--skip-database`. One module `common/storage.py` gives the jobs a local or an `s3://` root per layer; locally it keeps today's folder-rename publish. On S3 a run writes `<table>/run=<run id>/`, then one `_current.json` pointer per table (a single PUT) names the published run and the Glue Data Catalog table location follows it; the previous run is kept for rollback. Code and `config/` ship as `--extra-py-files` / `--extra-files`; evidence and run manifests go to `artifacts/runs/<run id>/` and are downloaded into `docs/evidence/` | S3 has no rename, so the local swap cannot be atomic there; a pointer written last is. Moving only the transformation layers keeps the change to working code small, and the local rebuild must give the same fingerprints before and after the refactor. Done when the S3 output's fingerprints equal the local Parquet per table (MIMIC demo first, then SynPUF Sample 1) |

Inline policy `omop-lakehouse-iam` on group `omop-lakehouse-deployers` (account ID replaced by `<account-id>`):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ManageProjectRolesAndPolicies",
      "Effect": "Allow",
      "Action": [
        "iam:CreateRole", "iam:DeleteRole", "iam:GetRole", "iam:UpdateRole", "iam:UpdateAssumeRolePolicy",
        "iam:TagRole", "iam:UntagRole", "iam:PutRolePolicy", "iam:GetRolePolicy", "iam:DeleteRolePolicy",
        "iam:ListRolePolicies", "iam:AttachRolePolicy", "iam:DetachRolePolicy", "iam:ListAttachedRolePolicies",
        "iam:ListInstanceProfilesForRole", "iam:CreatePolicy", "iam:DeletePolicy", "iam:GetPolicy",
        "iam:GetPolicyVersion", "iam:ListPolicyVersions", "iam:CreatePolicyVersion", "iam:DeletePolicyVersion",
        "iam:TagPolicy", "iam:UntagPolicy"
      ],
      "Resource": [
        "arn:aws:iam::<account-id>:role/omop-lakehouse/*",
        "arn:aws:iam::<account-id>:policy/omop-lakehouse/*"
      ]
    },
    {
      "Sid": "PassOnlyProjectRoles",
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": "arn:aws:iam::<account-id>:role/omop-lakehouse/*"
    },
    {
      "Sid": "ReadIam",
      "Effect": "Allow",
      "Action": ["iam:Get*", "iam:List*"],
      "Resource": "*"
    }
  ]
}
```

IAM Access Analyzer policy validation in the console: 0 security findings, 0 errors, 0 warnings. A first draft had a
fourth statement allowing `iam:CreateServiceLinkedRole` on any service-linked role; Access Analyzer warned about the
wildcard, and `PowerUserAccess` already grants the action, so it was removed.

## Cost estimate: foundation (before the first apply)

| Item | Basis | Estimate per month |
| --- | --- | ---: |
| 2 KMS keys | USD 1 per key-month, prorated hourly; the first and second rotation each add USD 1 (first rotation after one year) | USD 2.00 |
| KMS requests | 20,000 requests per month free across regions; S3 Bucket Keys | ~USD 0 |
| CloudTrail | First copy of management events in each region free | USD 0 |
| Audit bucket | Small compressed log files: PUT requests and storage | < USD 1 (estimate, checked in Cost Explorer after a week) |
| Data buckets | Empty until the uploads of Task 3 | ~USD 0 |
| Budget | Budgets without actions are free | USD 0 |
| Total | | about USD 2–3 |

## Prices and estimate: Glue and Redshift (2026-12-05)

`ap-south-1` on-demand prices from the AWS Price List API (`scripts/aws_price_list.py`,
`docs/evidence/aws_prices_ap_south_1.md`):

| Item | USD |
| --- | ---: |
| Glue ETL, Glue 5.x, standard | 0.44 per DPU-hour |
| Glue ETL, Glue 5.x, Flex execution class | 0.29 per DPU-hour |
| Glue ETL, Glue 6.0+, standard / Flex | 0.308 / 0.203 per DPU-hour |
| Glue Data Catalog | 1 per 100,000 objects-month; 1 per million requests |
| Redshift Serverless compute | 0.4275 per RPU-hour (4 RPU: 1.71 per hour of query time) |
| Redshift managed storage | 0.0261 per GB-month |
| S3 Standard storage; PUT/LIST; GET | 0.025 per GB-month; 0.005 per 1,000; 0.004 per 10,000 |
| Secrets Manager | 0.40 per secret-month |
| CloudWatch alarm; log ingestion | 0.10 per alarm-month; 0.67 per GB |

Estimate for the rest of Week 7, from the local run times of 2026-12-04/05 (SynPUF Sample 1: Bronze 229 s, Silver
621 s, OMOP 1,063 s; MIMIC demo: about 3 minutes in all) and the assumption that 4 G.1X workers (4 DPU) take about as
long as the local container:

| Item | Basis | USD |
| --- | --- | ---: |
| Glue, SynPUF Sample 1, one full run | 4 DPU × ~35 min ≈ 2.3 DPU-hours × 0.29 (Flex) | ~0.70 |
| Glue, MIMIC demo, one full run | 3 jobs, 1-minute minimum each, 4 DPU | ~0.10 |
| Glue, reruns while debugging | three times the two lines above | ~2.40 |
| Redshift Serverless | ~2 hours of query time at 4 RPU (COPY, checks, marts) | ~3.40 |
| S3 storage and requests | ~5 GB for the rest of the month; a few thousand PUTs | < 0.20 |
| Secrets Manager, CloudWatch alarms | one secret, a few alarms, prorated | < 1.00 |
| Total | in addition to the foundation (about USD 2–3 per month) | about 8 |

The USD 20 budget alerts at USD 10, 16 and 20. Glue 5.1 with the Flex execution class costs less per DPU-hour than
Glue 6.0 standard, so the price does not argue for an early Spark 4 migration (AW-9).

## Consequences

- These are HIPAA-aligned technical safeguards (encryption, least privilege, audit logging). They are not a HIPAA
  compliance claim: no Business Associate Agreement, no risk assessment, no formal review.
- Known gaps, accepted for a demo with open and synthetic data: the deployer uses a long-lived access key (production:
  IAM Identity Center with short-lived credentials); `student01` signs in to the console with a virtual MFA device since 2026-12-13 (assigned by the root user: the deployer may not manage IAM users, AW-2; the CLI key is not MFA-bound); S3 data events are not
  recorded, so object reads are not audited (production with PHI: read and write data events on `bronze`, `silver`
  and `cdm`). Closed: CloudTrail goes to CloudWatch Logs for the root-usage alarm (Task 5, below).
- `student01` is also in the pre-existing group `dataengineeringstudents`; its permissions are outside this project.
- The account ID stays out of committed files: Terraform takes it from the git-ignored `terraform.tfvars` and
  `backend.tfbackend`; documents write `<account-id>`.
- Activating IAM access to Billing applies to the whole account: any IAM identity whose policies allow billing
  actions can now open the Billing and Cost Management pages.
- AW-12, MIMIC demo (2026-12-05): Silver and the OMOP build ran on Glue 5.1 Flex with 2 G.1X workers (207 s and 455 s); every Silver table (10/10) and every CDM table but `cdm_source` (11/12, its ETL reference names the commit) has the local fingerprint. The first run failed at start (the entry script asked `getResolvedOptions` for Glue's reserved `JOB_RUN_ID`) and the second start was refused for a short while after the previous run ended (one run at a time); both fixed. Glue charges: USD 0.13. Locally the OMOP build takes 93 s: the Glue time is mostly start-up and S3 round trips, which matter less for SynPUF.
- AW-12, SynPUF Sample 1 (2026-12-08): 10 G.1X Flex workers, 144 shuffle partitions; Silver 818 s (8/8 fingerprints
  equal), OMOP 645 s. The first OMOP run had the local row count in all 16 tables but only 7 equal fingerprints: it
  started without the persistent key maps (ADR-007 CK-1), so care sites and visits were numbered afresh. The local
  maps also hold keys that no longer occur (3 care sites and 7,681 visits from the visit spec before CV-3 1.1.0), and
  CK-1 never reuses an ID, so the local IDs cannot be recomputed from the data alone. Key maps are state: a new
  platform starts from the existing maps (`scripts/aws_glue.py keymaps`). With them the rerun gave 15/16
  (`cdm_source` differs by design). Glue charges for Week 7 so far: USD 1.83, failed and repeated runs included.
- AW-10, Redshift (2026-12-08): the first `CreateNamespace` failed with KMS `InvalidArnException` for
  `AWSServiceRoleForRedshift`: the call created the Redshift service-linked role (the account's first Redshift
  resource) and asked KMS for a grant on the data key for the managed secret before the new role was visible. The same
  plan applied a few minutes later. A new account: create the role first
  (`aws iam create-service-linked-role --aws-service-name redshift.amazonaws.com`) or apply again.
- AW-10, loads (2026-12-08, `docs/evidence/aws/redshift_*.md`): vocabulary 3 tables, Redshift rows = data lines of the
  Athena files (`concept_ancestor` 82,386,198 rows in 14 s from 17 gzip parts through a manifest); no value longer than
  its Redshift VARCHAR (Redshift counts bytes, PostgreSQL characters). CDM: 12 MIMIC and 16 SynPUF tables, Redshift
  rows = local PostgreSQL rows in every table. The Parquet keeps the PostgreSQL DDL's NUMERIC columns as
  decimal(38,10) and the official Redshift DDL declares them FLOAT; instead of relying on COPY to convert, the four
  tables with such columns load through a NUMERIC(38,10) staging table and an INSERT. Foreign keys are not created
  (informational in Redshift, and they would name vocabulary tables that are not loaded). Not loaded:
  `concept_relationship`, `concept_synonym`, `drug_strength` and the small vocabulary tables; the Gold SQL does not
  read them.
- AW-10, Gold (2026-12-08): the T2DM cohort generated on Redshift with the project's second implementation
  (`sql/cohorts/t2dm_check.sql`) equals the WebAPI generation in PostgreSQL on 9/9 aggregates, and the Redshift mart
  (`sql/gold/rwe_t2dm_redshift.sql`, a dialect port of `sql/gold/rwe_t2dm.sql`) equals the PostgreSQL mart on 81/81
  column aggregates, on both sources (29 and 67,667 persons; SynPUF mart 39 s at 4 RPU). Follow-up: WebAPI's own
  cohort SQL translated by SqlRender for Redshift, through a WebAPI source on Redshift.
- AW-10, cost (2026-12-08): `SYS_SERVERLESS_USAGE` reports 2,880 RPU-seconds (0.80 RPU-hours, USD 0.34) for all
  loads and both marts, against the estimate of about USD 3.40; plus the secret (USD 0.40 per month, prorated) and
  managed storage.
- Alerts (Task 5, `monitoring.tf`, applied 2026-12-08): SNS topic `omop-lakehouse-dev-alerts` e-mailed to the budget
  recipient, fed by (1) a metric filter and alarm on the trail's CloudWatch Logs group for root use (CIS AWS
  Foundations, Security Hub CloudWatch.1 pattern; log group encrypted with the audit key, 30 days), (2) an EventBridge
  rule for Glue job runs ending FAILED, TIMEOUT or ERROR, (3) an alarm when Redshift computes more than 1 RPU-hour in
  30 minutes (warns before the daily usage limit stops queries). The topic is not KMS-encrypted: alarms and EventBridge
  cannot publish under the AWS managed SNS key, and the messages carry event metadata only. Checked 2026-12-13 with
  `scripts/aws_monitoring_check.py` (`docs/evidence/aws/monitoring.md`): the deployed filter and rule patterns tested
  against sample events (CloudWatch Logs `TestMetricFilter`, EventBridge `TestEventPattern`), all 15 checks pass, and
  a test alarm (`SetAlarmState`) reached the inbox. Live test the same morning: two real root console sign-ins
  (01:48 and 01:59 UTC); the filter counted their events, the root alarm went to ALARM at 01:51 UTC and its e-mail
  arrived, and it returned to OK at 02:21 UTC (`scripts/aws_monitoring_check.py --live`; SNS: 5 notifications
  delivered, 0 failed). An alarm e-mails on each change to ALARM, so the second sign-in, inside the same ALARM period,
  sent no second e-mail. The first e-mail subscription was never confirmed and SNS deleted
  it after 48 hours; `terraform apply` created it again. Cost: list price about USD 0.60 per month (2 alarms, 1
  custom metric, log ingestion); in this account all of it falls in the CloudWatch always-free tier (Free Tier API,
  2026-12-13: 0.26 of 10 alarm-months, 0.08 of 5 GB log ingestion).
- Policy review (Task 5, 2026-12-13, `scripts/aws_review.py iam`, `docs/evidence/aws/iam_review.md`): IAM Access
  Analyzer `ValidatePolicy` on all 16 policies the project wrote (deployer group, the three service roles' trust and
  inline policies, six bucket policies, two key policies, the topic policy): no errors or security warnings. Its two
  remaining findings were fixed: a redundant log ARN in the Glue role (`REDUNDANT_RESOURCE`) and `ArnEquals` on the
  string key `kms:EncryptionContext:aws:logs:arn` in the audit key policy (`TYPE_MISMATCH`, now `StringEquals`); the
  trail kept delivering to CloudWatch Logs after the change. The deployer's `PowerUserAccess` stays the known gap of
  AW-2.
- Cost to 2026-12-13 (`scripts/aws_review.py cost`, `docs/evidence/aws/cost.md`, whole account): USD 2.26 usage +
  USD 0.41 tax (GST) = USD 2.67; Glue 1.65, KMS 0.45, S3 0.12, Secrets Manager 0.05. Cost Explorer, the December bill
  (9 services) and the Free Tier API show no Redshift line, although `SYS_SERVERLESS_USAGE` measured 2,880
  RPU-seconds (USD 0.34 at list price) on 2026-12-08. Resolved in the Redshift console the same day: the account
  is on the Redshift Serverless free trial (USD 300 of credits, expiring 2027-03-08; USD 299.33 left on 2026-12-13),
  which pays for the usage before it reaches the bill. The cost evidence of this project therefore shows Redshift at
  USD 0; at list price it was about USD 0.34 compute plus storage. The console also lists a service-managed
  `express-default` workgroup (the "express configuration" AWS introduced on 2026-12-01, billed per query, nothing
  while idle); the project did not create it and does not manage it.
- Budget alert e-mail: AWS Budgets requires recipients added on or after 2026-09-30 to verify their address before
  alerts are delivered. The recipient was verified on 2026-12-05 (Budgets console: "1/1 email verified", 4 alerts).
  The account also holds an older budget `AWS-Lakehouse-Monthly-Limit` (USD 5) that this project does not manage.
- Teardown: KMS keys scheduled for deletion are not charged; buckets holding objects are kept unless
  `force_destroy_buckets = true`. Decision 2026-12-13 (project owner): keep the stack until the end of Week 8, for
  interview preparation on the live system (about USD 3 per month: two KMS keys, the secret, storage), then
  `terraform destroy` and delete the Redshift log groups `/aws/redshift/omop-lakehouse-dev/*`, which Redshift created
  outside Terraform (`docs/runbooks/aws_teardown.md`). This replaces the "destroy at the end of Week 7" of AW-7.
- Teardown done on 2026-12-15 (`docs/runbooks/aws_teardown.md`): last evidence committed first (`cd96e77`: USD 2.96
  for the month to 2026-12-15, of which Glue 1.65; Redshift 3,120 RPU-seconds in all, paid by the free trial); state
  moved to a local file; `force_destroy` set on the six buckets; the last `terraform destroy` removed 69 resources
  (the state held 69 managed resources before and 0 after). The destroy ran three times: the first at 14:45–14:47
  IST; then step 3 of the runbook was run twice more on the empty state, which created the stack again (KMS keys
  created at 15:24 and 18:25 IST), and each time it was destroyed again (by 15:30 and 18:30). The runbook now stops
  step 3 on an empty state. Final checks (18:55 IST): no bucket, Redshift workgroup, KMS alias or Redshift log group
  left; the six project KMS keys (two per stack) are `PendingDeletion` until 2026-12-22 and not charged. What stays
  is listed in the runbook. The evidence
  under `docs/evidence/aws/` stays as the record of the deployment. A last Cost Explorer check follows after
  2026-12-16, because Cost Explorer can be a day behind.

## References

- AWS Glue versions: https://docs.aws.amazon.com/glue/latest/dg/release-notes.html; Glue 6.0 and 6.1 migration
  guides: https://docs.aws.amazon.com/glue/latest/dg/migrating-version-60.html,
  https://docs.aws.amazon.com/glue/latest/dg/migrating-version-61.html
- Redshift Serverless 4-RPU minimum (Mumbai among the regions):
  https://aws.amazon.com/about-aws/whats-new/2025/06/amazon-redshift-serverless-4-rpu-capacity-option
- Usage limits and max capacity: https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-billing-on-demand.html;
  base capacity values: https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-capacity.html
- COPY from Parquet (column order, manifests): https://docs.aws.amazon.com/redshift/latest/dg/copy-usage_notes-copy-from-columnar.html
- IAM role trust for Redshift Serverless (both service principals):
  https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-security-other-services.html
- Pricing: https://aws.amazon.com/kms/pricing/, https://aws.amazon.com/cloudtrail/pricing/,
  https://aws.amazon.com/aws-cost-management/aws-budgets/pricing
- Unconfirmed SNS subscriptions deleted after 48 hours:
  https://aws.amazon.com/about-aws/whats-new/2023/05/amazon-sns-automatic-deletion-unconfirmed-subscriptions
- Billing console access for IAM: https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/control-access-billing.html
