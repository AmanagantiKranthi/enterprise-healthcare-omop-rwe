# Amazon Redshift Serverless (ADR-008 AW-10): the Gold warehouse. Not reachable from the internet: queries go
# through the Redshift Data API. Base and maximum capacity are set explicitly (the service default base is 128 RPU).
# Trust policy as documented for Redshift Serverless (both service principals); the role can only be attached by
# someone allowed to pass it (AW-2), and it can only read the cdm and silver buckets.

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }

  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

resource "aws_security_group" "redshift" {
  name        = "${local.name_prefix}-redshift"
  description = "Redshift Serverless workgroup: no inbound rules, access is through the Redshift Data API"
  vpc_id      = data.aws_vpc.default.id

  egress {
    description = "HTTPS to AWS service endpoints"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

data "aws_iam_policy_document" "redshift_assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["redshift.amazonaws.com", "redshift-serverless.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "redshift_copy" {
  name               = "${local.name_prefix}-redshift-copy"
  path               = "/omop-lakehouse/"
  description        = "Redshift COPY: reads the published CDM and vocabulary Parquet"
  assume_role_policy = data.aws_iam_policy_document.redshift_assume.json
}

data "aws_iam_policy_document" "redshift_copy" {
  statement {
    sid       = "ListCdmAndSilver"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [module.bucket["cdm"].arn, module.bucket["silver"].arn]
  }

  statement {
    sid       = "ReadCdmAndSilver"
    actions   = ["s3:GetObject"]
    resources = ["${module.bucket["cdm"].arn}/*", "${module.bucket["silver"].arn}/*"]
  }

  statement {
    sid       = "DecryptWithDataKey"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [aws_kms_key.data.arn]
  }
}

resource "aws_iam_role_policy" "redshift_copy" {
  name   = "${local.name_prefix}-redshift-copy"
  role   = aws_iam_role.redshift_copy.id
  policy = data.aws_iam_policy_document.redshift_copy.json
}

resource "aws_redshiftserverless_namespace" "gold" {
  namespace_name                   = local.name_prefix
  db_name                          = "omop"
  admin_username                   = "omop_admin"
  manage_admin_password            = true
  admin_password_secret_kms_key_id = aws_kms_key.data.arn
  kms_key_id                       = aws_kms_key.data.arn
  iam_roles                        = [aws_iam_role.redshift_copy.arn]
  default_iam_role_arn             = aws_iam_role.redshift_copy.arn
  log_exports                      = ["connectionlog", "userlog"]

  depends_on = [aws_iam_role_policy.redshift_copy]
}

resource "aws_redshiftserverless_workgroup" "gold" {
  workgroup_name       = local.name_prefix
  namespace_name       = aws_redshiftserverless_namespace.gold.namespace_name
  base_capacity        = 4
  max_capacity         = 4
  publicly_accessible  = false
  enhanced_vpc_routing = false
  subnet_ids           = data.aws_subnets.default.ids
  security_group_ids   = [aws_security_group.redshift.id]
}

# Cost guardrail (AW-7): at most 8 RPU-hours a day (USD 3.42 in ap-south-1); past it, user queries are turned off.
resource "aws_redshiftserverless_usage_limit" "daily_compute" {
  resource_arn  = aws_redshiftserverless_workgroup.gold.arn
  usage_type    = "serverless-compute"
  amount        = 8
  period        = "daily"
  breach_action = "deactivate"
}
