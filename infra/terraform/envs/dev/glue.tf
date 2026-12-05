# AWS Glue (ADR-008 AW-12): one job that runs any pipeline step, its role and the catalog database.
# scripts/aws_glue.py uploads the code and starts runs; this file only defines what runs and with which rights.

resource "aws_glue_catalog_database" "lake" {
  name        = replace(local.name_prefix, "-", "_")
  description = "Silver and OMOP CDM tables published by the Glue jobs; each table points at its published run"
}

data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [var.account_id]
    }
  }
}

resource "aws_iam_role" "glue_job" {
  name                 = "${local.name_prefix}-glue-job"
  path                 = "/omop-lakehouse/"
  description          = "Glue job role: reads Bronze, writes Silver, CDM and job artifacts"
  assume_role_policy   = data.aws_iam_policy_document.glue_assume.json
  max_session_duration = 3600
}

locals {
  glue_write_buckets = ["silver", "cdm", "artifacts"]
  glue_catalog_arns = [
    "arn:${data.aws_partition.current.partition}:glue:${var.region}:${var.account_id}:catalog",
    "arn:${data.aws_partition.current.partition}:glue:${var.region}:${var.account_id}:database/${aws_glue_catalog_database.lake.name}",
    "arn:${data.aws_partition.current.partition}:glue:${var.region}:${var.account_id}:table/${aws_glue_catalog_database.lake.name}/*",
  ]
  glue_log_arns = [
    "arn:${data.aws_partition.current.partition}:logs:${var.region}:${var.account_id}:log-group:/aws-glue/*",
    "arn:${data.aws_partition.current.partition}:logs:${var.region}:${var.account_id}:log-group:/aws-glue/*:*",
  ]
}

data "aws_iam_policy_document" "glue_job" {
  statement {
    sid       = "ListProjectBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [for k in concat(["bronze"], local.glue_write_buckets) : module.bucket[k].arn]
  }

  statement {
    sid       = "ReadBronze"
    actions   = ["s3:GetObject"]
    resources = ["${module.bucket["bronze"].arn}/*"]
  }

  statement {
    sid       = "ReadWriteSilverCdmArtifacts"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = [for k in local.glue_write_buckets : "${module.bucket[k].arn}/*"]
  }

  statement {
    sid       = "UseDataKey"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
    resources = [aws_kms_key.data.arn]
  }

  statement {
    sid       = "ProjectCatalogTables"
    actions   = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable"]
    resources = local.glue_catalog_arns
  }

  statement {
    sid       = "JobLogs"
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
    resources = local.glue_log_arns
  }

  statement {
    sid       = "JobMetrics"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]

    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = ["Glue"]
    }
  }
}

resource "aws_iam_role_policy" "glue_job" {
  name   = "${local.name_prefix}-glue-job"
  role   = aws_iam_role.glue_job.id
  policy = data.aws_iam_policy_document.glue_job.json
}

resource "aws_glue_job" "step" {
  name              = "${local.name_prefix}-step"
  description       = "One omop_lakehouse step (silver, omop, omop_claims) on S3; started by scripts/aws_glue.py run"
  role_arn          = aws_iam_role.glue_job.arn
  glue_version      = "5.1"
  worker_type       = "G.1X"
  number_of_workers = 2
  execution_class   = "FLEX"
  timeout           = 60
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${module.bucket["artifacts"].id}/code/run_step.py"
    python_version  = "3"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--additional-python-modules"        = "PyYAML==6.0.2"
    "--TempDir"                          = "s3://${module.bucket["artifacts"].id}/glue-temp/"
    "--enable-continuous-cloudwatch-log" = "true"
    "--s3_prefix"                        = local.name_prefix
    "--s3_suffix"                        = var.account_id
    "--catalog_database"                 = aws_glue_catalog_database.lake.name
  }

  depends_on = [aws_iam_role_policy.glue_job]
}
