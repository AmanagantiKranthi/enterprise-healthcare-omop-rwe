variable "account_id" {
  description = "AWS account the stack may run in (provider allowed_account_ids)."
  type        = string

  validation {
    condition     = can(regex("^[0-9]{12}$", var.account_id))
    error_message = "account_id must be a 12-digit AWS account ID."
  }
}

variable "region" {
  description = "Region of the regional resources (ADR-008 AW-1)."
  type        = string
  default     = "ap-south-1"
}

variable "project" {
  description = "Project prefix of every resource name (ADR-008 AW-11)."
  type        = string
  default     = "omop-lakehouse"
}

variable "environment" {
  description = "Environment name."
  type        = string
  default     = "dev"
}

variable "repository" {
  description = "Source repository, written to the Repository tag."
  type        = string
  default     = "github.com/AmanagantiKranthi/enterprise-healthcare-omop-rwe"
}

variable "budget_limit_usd" {
  description = "Monthly cost budget for the whole account, in USD (ADR-008 AW-7)."
  type        = number

  validation {
    condition     = var.budget_limit_usd > 0
    error_message = "budget_limit_usd must be positive."
  }
}

variable "budget_alert_emails" {
  description = "Email addresses notified by the budget alerts."
  type        = list(string)

  validation {
    condition     = length(var.budget_alert_emails) > 0
    error_message = "At least one budget alert email is needed."
  }
}

variable "audit_log_retention_days" {
  description = "Days CloudTrail log files are kept in the audit bucket."
  type        = number
  default     = 365
}

variable "kms_deletion_window_days" {
  description = "Waiting period before a scheduled KMS key deletion takes effect (7-30 days)."
  type        = number
  default     = 7
}

variable "force_destroy_buckets" {
  description = "Let terraform destroy delete buckets that still hold objects. Set true only for the final teardown."
  type        = bool
  default     = false
}
