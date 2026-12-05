# AWS foundation (Week 7 Task 2)

Recorded by hand from the PowerShell output of 2026-12-05 (IST). Deployer `student01` (group
`omop-lakehouse-deployers`), Terraform 1.17.2, provider `hashicorp/aws` 6.75.0, region `ap-south-1`. The account ID
is shown as `<account-id>`. Full plan and apply logs are kept locally in the git-ignored `logs/` folder.

## Before the first apply

| Check | Result |
| --- | --- |
| Deployer access (AWS CLI as `student01`) | 5/5 OK: `redshift-serverless list-workgroups` 0, `cloudtrail describe-trails` 0, `budgets describe-budgets` 1 (pre-existing, not managed here), groups `omop-lakehouse-deployers` and `dataengineeringstudents`, group policy `PowerUserAccess` |
| IAM Access Analyzer validation of `omop-lakehouse-iam` | 0 security findings, 0 errors, 0 warnings |
| `terraform fmt -check -recursive` | exit 0 |
| `terraform validate` | Success |
| `terraform plan -out foundation.tfplan` | `Plan: 48 to add, 0 to change, 0 to destroy.` Reviewed: resource names, KMS key policies, bucket controls, trail and budget settings |

After the review the non-KMS upload deny was switched off for the audit bucket only (ADR-008 AW-6). The plan was made
again; the apply ran only because its summary matched the reviewed one exactly.

## Apply

`terraform apply foundation.tfplan`: `Apply complete! Resources: 48 added, 0 changed, 0 destroyed.` (exit 0).

## Checks after the apply

| Check | Expected | Result |
| --- | --- | --- |
| CloudTrail `get-trail-status` | logging, no delivery error | `IsLogging` true; first delivery 2026-12-05 15:35:06 +05:30; `LatestDeliveryError` null; `LatestDigestDeliveryError` null |
| KMS rotation, data key / audit key | enabled | True, 365 days / True, 365 days |
| Default encryption, `bronze` | SSE-KMS with Bucket Key | `aws:kms`, `True` |
| Public access block, `bronze` | all four on | `True True True True` |
| Bucket policy, `bronze` | two deny statements | `DenyInsecureTransport DenyNonKmsEncryptionHeader` |
| Budget | USD 20 per month, alerts by e-mail | `20.0 USD MONTHLY`; console: 4 alerts, 1/1 e-mail verified |
| Upload asking for SSE-S3 (`--sse AES256`) | denied | `AccessDenied` "with an explicit deny in a resource-based policy", exit 1 |
| Upload without an encryption header | stored with SSE-KMS and the data key | exit 0; `aws:kms`, data key `key/8c1e9657-…`, Bucket Key `True`. The test object (one line, no data) was removed; its noncurrent version expires after 30 days |
| `terraform plan -detailed-exitcode` | no changes | `No changes.`, exit 0 |

## State migration to S3

| Step | Result |
| --- | --- |
| `terraform init -migrate-state -force-copy "-backend-config=backend.tfbackend"` | `Successfully configured the backend "s3"!`, exit 0. A first try without quotes failed ("No positional arguments are expected"): Windows PowerShell 5.1 splits `-backend-config=backend.tfbackend` at the dot |
| State object | `envs/dev/terraform.tfstate`, 147,234 bytes, `aws:kms` with the data key |
| `terraform plan -detailed-exitcode` from the remote state | `No changes.`, exit 0 |
| Local files | `terraform.tfstate` (emptied by the migration, 0 bytes) and `terraform.tfstate.backup` (serial 61, same lineage as the pre-migration copy) moved to `logs/` |

## Still to record

- Encryption of the first CloudTrail digest file (decides whether the audit bucket could keep the non-KMS deny).
- Cost Explorer for the foundation after a few days, against the estimate in ADR-008 (about USD 2–3 per month).
