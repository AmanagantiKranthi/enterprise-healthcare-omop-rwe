output "bucket_names" {
  description = "Data, artifact and state buckets by layer."
  value       = { for k, b in module.bucket : k => b.id }
}

output "audit_bucket_name" {
  description = "CloudTrail log bucket."
  value       = module.audit_bucket.id
}

output "data_kms_key_arn" {
  description = "Customer managed key for data."
  value       = aws_kms_key.data.arn
}

output "audit_kms_key_arn" {
  description = "Customer managed key for audit logs."
  value       = aws_kms_key.audit.arn
}

output "cloudtrail_arn" {
  description = "Account audit trail."
  value       = aws_cloudtrail.main.arn
}

output "budget_name" {
  description = "Monthly cost budget."
  value       = aws_budgets_budget.monthly.name
}
