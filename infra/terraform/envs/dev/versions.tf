terraform {
  # 1.10+ is needed later for the S3 backend's native state locking (use_lockfile).
  required_version = ">= 1.10.0, < 2.0.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # State lives in the tfstate bucket (moved there after the first apply created it). Partial configuration:
  # the values are in backend.tfbackend (git-ignored; see backend.tfbackend.example and infra/terraform/README.md).
  backend "s3" {}
}
