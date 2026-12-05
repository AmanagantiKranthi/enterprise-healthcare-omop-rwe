locals {
  name_prefix = "${var.project}-${var.environment}"

  tags = {
    Project     = var.project
    Environment = var.environment
    ManagedBy   = "terraform"
    Repository  = var.repository
  }

  # Bucket names carry the account ID: S3 names are global, and the suffix makes them unique and easy to trace.
  buckets = {
    bronze    = { name = "${local.name_prefix}-bronze-${var.account_id}", classification = "source-data" }
    silver    = { name = "${local.name_prefix}-silver-${var.account_id}", classification = "source-data" }
    cdm       = { name = "${local.name_prefix}-cdm-${var.account_id}", classification = "omop-cdm" }
    artifacts = { name = "${local.name_prefix}-artifacts-${var.account_id}", classification = "code-and-temp" }
    tfstate   = { name = "${local.name_prefix}-tfstate-${var.account_id}", classification = "terraform-state" }
  }

  audit_bucket_name = "${local.name_prefix}-audit-${var.account_id}"
  trail_name        = "${local.name_prefix}-trail"

  # Built from names, not resource attributes: the audit key policy and the audit bucket policy both need the
  # trail ARN before the trail exists.
  trail_arn = "arn:${data.aws_partition.current.partition}:cloudtrail:${var.region}:${var.account_id}:trail/${local.trail_name}"
}

data "aws_partition" "current" {}
