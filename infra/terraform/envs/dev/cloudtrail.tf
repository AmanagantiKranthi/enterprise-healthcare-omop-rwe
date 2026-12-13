# Account audit trail (ADR-008 AW-6): management events of every region, log file integrity validation,
# SSE-KMS with the audit key. The first copy of management events in each region is free.
resource "aws_cloudtrail" "main" {
  name                          = local.trail_name
  s3_bucket_name                = module.audit_bucket.id
  s3_key_prefix                 = "cloudtrail"
  is_multi_region_trail         = true
  include_global_service_events = true
  enable_log_file_validation    = true
  kms_key_id                    = aws_kms_key.audit.arn

  # Also to CloudWatch Logs, for the root-usage alarm (monitoring.tf). CloudTrail needs the ":*" suffix.
  cloud_watch_logs_group_arn = "${aws_cloudwatch_log_group.trail.arn}:*"
  cloud_watch_logs_role_arn  = aws_iam_role.trail_logs.arn

  event_selector {
    read_write_type           = "All"
    include_management_events = true
  }

  # The bucket policy and the key policy must allow CloudTrail before the trail is created.
  depends_on = [module.audit_bucket, aws_iam_role_policy.trail_logs]
}
