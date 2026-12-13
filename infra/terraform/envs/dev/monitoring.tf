# Alerts (Week 7 Task 5): one SNS topic, e-mailed to the budget recipients, for three events that need a person:
#   - the root user is used (CIS AWS Foundations / Security Hub CloudWatch.1: log metric filter + alarm on the trail),
#   - a Glue job run ends FAILED, TIMEOUT or ERROR (EventBridge rule; Glue job state changes are free events),
#   - Redshift Serverless computes more than 1 RPU-hour within 30 minutes (about 15 minutes of continuous queries at
#     4 RPU; the daily usage limit of 8 RPU-hours stops queries, this alarm says so early).
# The topic is not KMS-encrypted: CloudWatch alarms and EventBridge cannot publish to a topic under the AWS managed
# SNS key, and the messages carry event metadata only (names, states, counts), no data.

locals {
  trail_log_group_name = "/aws/cloudtrail/${local.trail_name}"
  # Built from names: the audit key policy needs it before the log group exists.
  trail_log_group_arn = "arn:${data.aws_partition.current.partition}:logs:${var.region}:${var.account_id}:log-group:${local.trail_log_group_name}"
}

resource "aws_sns_topic" "alerts" {
  name = "${local.name_prefix}-alerts"
}

data "aws_iam_policy_document" "alerts" {
  statement {
    sid       = "AccountManagesTopic"
    resources = [aws_sns_topic.alerts.arn]

    actions = [
      "SNS:GetTopicAttributes", "SNS:SetTopicAttributes", "SNS:AddPermission", "SNS:RemovePermission",
      "SNS:DeleteTopic", "SNS:Subscribe", "SNS:ListSubscriptionsByTopic", "SNS:Publish",
    ]

    principals {
      type        = "AWS"
      identifiers = ["arn:${data.aws_partition.current.partition}:iam::${var.account_id}:root"]
    }
  }

  statement {
    sid       = "ProjectAlarmsPublish"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]

    principals {
      type        = "Service"
      identifiers = ["cloudwatch.amazonaws.com"]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:${data.aws_partition.current.partition}:cloudwatch:${var.region}:${var.account_id}:alarm:${local.name_prefix}-*"]
    }
  }

  statement {
    sid       = "GlueFailureRulePublishes"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]

    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }

    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [aws_cloudwatch_event_rule.glue_failed.arn]
    }
  }
}

resource "aws_sns_topic_policy" "alerts" {
  arn    = aws_sns_topic.alerts.arn
  policy = data.aws_iam_policy_document.alerts.json
}

# Each recipient gets a confirmation e-mail from AWS; nothing is delivered until the link in it is opened.
resource "aws_sns_topic_subscription" "alerts_email" {
  for_each = toset(var.budget_alert_emails)

  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = each.value
}

# CloudTrail -> CloudWatch Logs (the trail also keeps writing to the audit bucket), encrypted with the audit key.
resource "aws_cloudwatch_log_group" "trail" {
  name              = local.trail_log_group_name
  retention_in_days = 30
  kms_key_id        = aws_kms_key.audit.arn
}

data "aws_iam_policy_document" "trail_logs_assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["cloudtrail.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "trail_logs" {
  name               = "${local.name_prefix}-trail-logs"
  path               = "/omop-lakehouse/"
  description        = "CloudTrail writes the trail's events to its CloudWatch Logs group"
  assume_role_policy = data.aws_iam_policy_document.trail_logs_assume.json
}

data "aws_iam_policy_document" "trail_logs" {
  statement {
    sid       = "WriteTrailLogStreams"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.trail.arn}:log-stream:*"]
  }
}

resource "aws_iam_role_policy" "trail_logs" {
  name   = "${local.name_prefix}-trail-logs"
  role   = aws_iam_role.trail_logs.id
  policy = data.aws_iam_policy_document.trail_logs.json
}

resource "aws_cloudwatch_log_metric_filter" "root_usage" {
  name           = "${local.name_prefix}-root-usage"
  log_group_name = aws_cloudwatch_log_group.trail.name
  pattern        = "{ $.userIdentity.type = \"Root\" && $.userIdentity.invokedBy NOT EXISTS && $.eventType != \"AwsServiceEvent\" }"

  metric_transformation {
    name      = "RootAccountUsage"
    namespace = "OmopLakehouse/Security"
    value     = "1"
  }
}

resource "aws_cloudwatch_metric_alarm" "root_usage" {
  alarm_name          = "${local.name_prefix}-root-usage"
  alarm_description   = "The root user signed in or called an API (CIS AWS Foundations; Security Hub CloudWatch.1)"
  namespace           = "OmopLakehouse/Security"
  metric_name         = "RootAccountUsage"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_event_rule" "glue_failed" {
  name        = "${local.name_prefix}-glue-failed"
  description = "A run of the project's Glue job ended FAILED, TIMEOUT or ERROR"

  event_pattern = jsonencode({
    source        = ["aws.glue"]
    "detail-type" = ["Glue Job State Change"]
    detail = {
      jobName = [aws_glue_job.step.name]
      state   = ["FAILED", "TIMEOUT", "ERROR"]
    }
  })
}

resource "aws_cloudwatch_event_target" "glue_failed" {
  rule = aws_cloudwatch_event_rule.glue_failed.name
  arn  = aws_sns_topic.alerts.arn

  input_transformer {
    input_paths = {
      job     = "$.detail.jobName"
      run     = "$.detail.jobRunId"
      state   = "$.detail.state"
      message = "$.detail.message"
    }
    input_template = "\"Glue job <job> run <run> ended <state>: <message>\""
  }
}

# ComputeSeconds = RPU-seconds used in the last 30 minutes (AWS/Redshift-Serverless, dimension Workgroup).
resource "aws_cloudwatch_metric_alarm" "redshift_compute" {
  alarm_name          = "${local.name_prefix}-redshift-compute"
  alarm_description   = "Redshift Serverless used more than 1 RPU-hour (USD 0.43) within 30 minutes"
  namespace           = "AWS/Redshift-Serverless"
  metric_name         = "ComputeSeconds"
  dimensions          = { Workgroup = aws_redshiftserverless_workgroup.gold.workgroup_name }
  statistic           = "Maximum"
  period              = 1800
  evaluation_periods  = 1
  threshold           = 3600
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}
