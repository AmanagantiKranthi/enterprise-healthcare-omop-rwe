# Runbook: tear down the AWS deployment

Decision: keep the stack until the end of Week 8, then remove it (ADR-008, consequences, 2026-12-13). Run from the
repository root in PowerShell as the deployer (`student01`). `py` = `.\.venv\Scripts\python.exe`. Everything the
project needs to rebuild is in Git (code, Terraform, runbooks) or local (`data/`, `vocab/`); the data on AWS is a copy.

What goes: every resource in `infra/terraform/envs/dev` (69 on 2026-12-13: foundation 48, Glue 4, Redshift 6,
alerts 11) and the objects in the six buckets, **including the CloudTrail logs in `audit`**. What stays: the IAM group
`omop-lakehouse-deployers` and its inline policy (created in the console, not by Terraform), `student01` and its MFA
device, the pre-existing resources of other work, and the service-managed Redshift `express-default` workgroup.

## 1. Last evidence

| # | Step | Command | Check |
| ---: | --- | --- | --- |
| 1 | Cost for the month | `py scripts\aws_review.py cost` | `docs/evidence/aws/cost.md` |
| 2 | Redshift usage | `py scripts\aws_redshift.py usage` | `docs/evidence/aws/redshift_usage.md` |
| 3 | Commit the evidence | `git add docs/evidence/aws` and commit | clean `git status` |

Keep a copy of the CloudTrail logs only if they are needed later: `aws s3 sync s3://<audit bucket>/cloudtrail
logs\cloudtrail` (git-ignored `logs/`).

## 2. Move the Terraform state off S3

The state lives in the `tfstate` bucket, which the stack itself deletes. Move it to a local file first
(`*.tfstate` is git-ignored).

```powershell
Set-Location infra\terraform\envs\dev
Set-Content -Path backend_override.tf -Value @('terraform {', '  backend "local" {}', '}') -Encoding ascii
terraform init -migrate-state -force-copy
terraform plan -no-color | Select-String -Pattern 'No changes|Plan:'
```

Check: `Successfully configured the backend "local"`, a `terraform.tfstate` file in the folder, and `No changes.`
The file needs three lines: Terraform rejects a nested block written on one line (`Argument definition required`).
`backend_override.tf` is git-ignored (`*_override.tf`); delete it after the teardown.

## 3. Destroy

A bucket is emptied on destroy only if `force_destroy` is already true **in the state**; passing the variable to the
destroy alone is not enough. So first an in-place update of the six buckets, then the destroy.

```powershell
if (-not (terraform state list)) { throw "The state is empty: the stack is already destroyed. Do not run step 3." }
terraform plan -var "force_destroy_buckets=true" -no-color -out force.tfplan | Select-String -Pattern '^\s+# |^Plan:'
terraform apply -no-color force.tfplan
terraform plan -destroy -var "force_destroy_buckets=true" -no-color -out destroy.tfplan | Select-String -Pattern '^Plan:'
terraform apply -no-color destroy.tfplan | Where-Object { $_ -notmatch 'Still destroying' }
```

Checks: the first plan updates only the six buckets in place (`Plan: 0 to add, 6 to change, 0 to destroy.`); the
destroy plan reads `Plan: 0 to add, 0 to change, 69 to destroy.` (or the number of resources in the state, nothing
outside the stack). Expected at the end: `Destroy complete! Resources: 69 destroyed.` The two KMS keys enter their
7-day deletion window (not charged); the Redshift admin secret goes with the namespace.

Run step 3 once. On an empty state the first plan adds the whole stack instead (`Plan: 69 to add`), and applying it
creates the stack again: on 2026-12-15 that happened twice before this guard was added, and each time the stack had
to be destroyed again (ADR-008, consequences).

## 4. Outside Terraform

| What | Command | Note |
| --- | --- | --- |
| Redshift log groups (created by Redshift) | `aws logs delete-log-group --log-group-name /aws/redshift/omop-lakehouse-dev/connectionlog` and `.../userlog` | Not in the state |
| Glue log groups `/aws-glue/jobs/*` | — | Shared by every Glue job in the account: leave them |
| Deployer IAM group, `student01` | — | Keep while the account is used; delete the access key when the project ends |

## 5. Check nothing is left

```powershell
aws resourcegroupstaggingapi get-resources --tag-filters Key=Project,Values=omop-lakehouse --query "ResourceTagMappingList[].ResourceARN" --output text
aws s3 ls | Select-String omop-lakehouse
aws redshift-serverless list-workgroups --query "workgroups[].workgroupName" --output text
aws kms list-aliases --query "Aliases[?starts_with(AliasName, 'alias/omop-lakehouse')].AliasName" --output text
```

Expected: only the two KMS keys (pending deletion) in the first list, nothing in the others (`express-default` may
appear in the workgroup list: service-managed, not ours). A last Cost Explorer check a day later should show no new
charges apart from what was used before the teardown.

## 6. Record

Write the date, the destroy summary and the final cost into ADR-008 (consequences) and the README status, and say
in the README evidence table that AWS was deployed and then removed; the evidence files stay.
