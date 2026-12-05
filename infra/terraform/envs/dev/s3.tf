# Data, artifact and state buckets (ADR-008 AW-5), all with the data key.
module "bucket" {
  source   = "../../modules/secure_bucket"
  for_each = local.buckets

  bucket_name   = each.value.name
  kms_key_arn   = aws_kms_key.data.arn
  force_destroy = var.force_destroy_buckets
  tags          = { Layer = each.key, DataClassification = each.value.classification }
}

# Audit bucket: CloudTrail log files, encrypted with the audit key, expired after the retention period.
# The non-KMS upload deny is off here: CloudTrail documentation differs on whether digest files are written with
# SSE-S3 even when the trail uses SSE-KMS, and a deny would stop digest delivery. Only CloudTrail writes here.
data "aws_iam_policy_document" "audit_bucket_cloudtrail" {
  statement {
    sid       = "CloudTrailChecksBucketAcl"
    effect    = "Allow"
    actions   = ["s3:GetBucketAcl"]
    resources = ["arn:${data.aws_partition.current.partition}:s3:::${local.audit_bucket_name}"]

    principals {
      type        = "Service"
      identifiers = ["cloudtrail.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceArn"
      values   = [local.trail_arn]
    }
  }

  statement {
    sid       = "CloudTrailWritesLogFiles"
    effect    = "Allow"
    actions   = ["s3:PutObject"]
    resources = ["arn:${data.aws_partition.current.partition}:s3:::${local.audit_bucket_name}/cloudtrail/AWSLogs/${var.account_id}/*"]

    principals {
      type        = "Service"
      identifiers = ["cloudtrail.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "s3:x-amz-acl"
      values   = ["bucket-owner-full-control"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceArn"
      values   = [local.trail_arn]
    }
  }
}

module "audit_bucket" {
  source = "../../modules/secure_bucket"

  bucket_name                     = local.audit_bucket_name
  kms_key_arn                     = aws_kms_key.audit.arn
  current_version_expiration_days = var.audit_log_retention_days
  deny_non_kms_encryption_header  = false
  force_destroy                   = var.force_destroy_buckets
  additional_policy_json          = data.aws_iam_policy_document.audit_bucket_cloudtrail.json
  tags                            = { Layer = "audit", DataClassification = "audit-log" }
}
