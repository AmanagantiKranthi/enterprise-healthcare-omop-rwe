variable "bucket_name" {
  description = "Globally unique bucket name."
  type        = string
}

variable "kms_key_arn" {
  description = "Customer managed KMS key used for default encryption (SSE-KMS with S3 Bucket Keys)."
  type        = string
}

variable "noncurrent_version_expiration_days" {
  description = "Days after which noncurrent object versions are deleted."
  type        = number
  default     = 30
}

variable "current_version_expiration_days" {
  description = "Days after which current object versions expire. null keeps objects until they are deleted."
  type        = number
  default     = null
}

variable "force_destroy" {
  description = "Allow terraform destroy to delete a bucket that still holds objects. Keep false unless the data is disposable."
  type        = bool
  default     = false
}

variable "deny_non_kms_encryption_header" {
  description = "Deny uploads whose encryption header asks for anything but SSE-KMS. Off only for buckets written by an AWS service that sets its own header."
  type        = bool
  default     = true
}

variable "additional_policy_json" {
  description = "Extra bucket policy statements (JSON policy document), merged with the module's deny statements."
  type        = string
  default     = null
}

variable "tags" {
  description = "Tags for the bucket, added to the provider default tags."
  type        = map(string)
  default     = {}
}
