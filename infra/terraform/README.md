# Terraform: AWS infrastructure

Decisions: `docs/adr/ADR-008-aws-deployment.md`. Region `ap-south-1`. Every resource name starts with
`omop-lakehouse-`; the stack never reads or changes the account's other resources.

## Layout

| Path | Contents |
| --- | --- |
| `modules/secure_bucket/` | One private S3 bucket: ACLs disabled, public access blocked, versioning, SSE-KMS with S3 Bucket Keys, TLS-only policy, non-KMS uploads denied (switchable; off for `audit`), lifecycle |
| `envs/dev/` | The `dev` stack. Foundation (Week 7 Task 2): KMS keys `data` and `audit`, buckets `bronze`, `silver`, `cdm`, `artifacts`, `tfstate`, `audit`, the CloudTrail trail and the monthly budget. `glue.tf` (Task 3): the Glue job `omop-lakehouse-dev-step` (Glue 5.1, Flex, G.1X), its role under `/omop-lakehouse/` (reads Bronze; writes Silver, CDM, artifacts) and the catalog database. `redshift.tf` (Task 4): Redshift Serverless namespace and workgroup `omop-lakehouse-dev` (4 RPU base and maximum, private, default VPC subnets, security group without inbound rules, daily usage limit 8 RPU-hours), the admin secret managed by Redshift, and the COPY role under `/omop-lakehouse/`. `monitoring.tf` (Task 5): SNS topic `omop-lakehouse-dev-alerts` (e-mail), CloudTrail to CloudWatch Logs with the root-usage metric filter and alarm, an EventBridge rule for failed Glue runs, a Redshift compute alarm |

## Who runs it

IAM user in group `omop-lakehouse-deployers` (`PowerUserAccess` + inline policy `omop-lakehouse-iam`, ADR-008 AW-2),
through the AWS CLI profile on the developer machine. Never the root user. Credentials stay in the AWS CLI
configuration, never in this repository.

## Inputs

`envs/dev/terraform.tfvars` (git-ignored; copy `terraform.tfvars.example`): `account_id`, `budget_limit_usd`,
`budget_alert_emails`. `provider "aws"` sets `allowed_account_ids`, so a plan against another account fails.

`envs/dev/backend.tfbackend` (git-ignored; copy `backend.tfbackend.example`): state bucket, key, region, data KMS key,
`use_lockfile = true`.

## Commands (PowerShell, from `infra/terraform/envs/dev`)

| Step | Command | Changes AWS |
| --- | --- | --- |
| Format check | `terraform fmt -check -recursive ..\..` | No |
| Providers and backend | `terraform init -backend-config=backend.tfbackend` | No |
| Static checks | `terraform validate` | No |
| Plan, saved | `terraform plan -out foundation.tfplan` | No |
| Apply the reviewed plan | `terraform apply foundation.tfplan` | Yes, only after the plan is reviewed |

Windows PowerShell 5.1 splits an argument such as `-backend-config=backend.tfbackend` at the dot; quote it:
`"-backend-config=backend.tfbackend"`.

`.terraform.lock.hcl` is committed (pins the provider build); `*.tfplan`, `*.tfstate` and `terraform.tfvars` are
git-ignored.

## Account prerequisite: Redshift service-linked role

In an account that has never used Redshift, the first apply of `redshift.tf` can fail at the namespace with KMS
`InvalidArnException` for `AWSServiceRoleForRedshift`: Redshift creates the role in that call but asks KMS for a grant
before the role is visible. Apply the same plan again a few minutes later, or create the role first with
`aws iam create-service-linked-role --aws-service-name redshift.amazonaws.com` (allowed by `PowerUserAccess`).

## State

The first apply ran with local state, because this stack creates the bucket that holds the state. The state then
moved to the `tfstate` bucket (key `envs/dev/terraform.tfstate`) with
`terraform init -migrate-state -force-copy -backend-config=backend.tfbackend`. The S3 backend locks with a `.tflock`
object (`use_lockfile = true`; no DynamoDB table). `kms_key_id` must name the data key: with `encrypt = true` alone the
backend asks for SSE-S3, which the bucket policy denies.

## Alert e-mail

After an apply that creates the e-mail subscription, open "AWS Notification - Subscription Confirmation" (sender
`no-reply@sns.amazonaws.com`) and confirm within 48 hours: SNS deletes unconfirmed subscriptions after that, and the
next `terraform plan` shows the subscription to be created again. Check the whole alert path with
`scripts/aws_monitoring_check.py` (`--send-test` sends one test alarm e-mail).

## Teardown

`terraform destroy` removes everything this stack created. Buckets that still hold objects are kept unless
`force_destroy_buckets = true` is set for the final teardown. KMS keys go into a 7-day deletion window; a key
pending deletion is not charged.
