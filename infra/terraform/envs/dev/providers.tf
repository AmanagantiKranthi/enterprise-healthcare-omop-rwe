provider "aws" {
  region = var.region

  # Refuses to plan or apply in any other account (protects the account's other workloads and other accounts).
  allowed_account_ids = [var.account_id]

  default_tags {
    tags = local.tags
  }
}
