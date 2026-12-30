terraform {
  required_version = ">= 1.9"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = {
      purpose = var.purpose_tag
    }
  }
}

data "aws_caller_identity" "current" {}

locals {
  account_id = data.aws_caller_identity.current.account_id
  partition  = data.aws_partition.current.partition
  # Visibility must cover the worst case of one batch: 6 x (timeout + batch window) (AWS guidance for SQS event sources).
  queue_visibility_s = 6 * (var.lambda_timeout_s + var.batch_window_s)
  # The most a file takes to use up its receives and reach the DLQ.
  give_up_s     = local.max_receives * local.queue_visibility_s
  max_receives  = 5
  alarm_actions = var.alarm_sns_topic_arn == null ? [] : [var.alarm_sns_topic_arn]
  glue_database = var.glue_database
  table_name    = coalesce(var.table_name, var.log_source)
  fn_name       = "${var.name_prefix}ingest"
  # Known before the trail exists, so the bucket policy can reference it without a dependency cycle.
  trail_arn = "arn:${local.partition}:cloudtrail:${var.region}:${local.account_id}:trail/${var.name_prefix}trail"

  # Source bucket: created by this stack, or an existing one that this stack only reads.
  create_bucket      = var.source_bucket == null
  source_bucket_name = coalesce(var.source_bucket, one(aws_s3_bucket.logs[*].id))
  source_bucket_arn  = coalesce(one(aws_s3_bucket.logs[*].arn), "arn:${local.partition}:s3:::${var.source_bucket == null ? "" : var.source_bucket}")

  # Which mechanism delivers the object events. A created bucket always uses S3 notifications.
  # aws_s3_bucket_notification REPLACES every notification on a bucket, so it is only managed here
  # when this stack owns the bucket or the user picked "s3".
  s3_notify   = local.create_bucket || var.source_events == "s3"
  sns_mode    = var.source_events == "sns"
  events_mode = var.source_events == "eventbridge"
}

data "aws_partition" "current" {}

# ---------------------------------------------------------------- buckets

# The logs (source), only when floe creates it (source_bucket = null).
resource "aws_s3_bucket" "logs" {
  count = local.create_bucket ? 1 : 0
  # AWS WAF only writes to buckets with this start.
  bucket        = "${var.log_source == "waf" ? "aws-waf-logs-" : ""}${var.name_prefix}logs-${local.account_id}-${var.region}"
  force_destroy = var.force_destroy
}

resource "aws_s3_bucket_public_access_block" "logs" {
  count                   = local.create_bucket ? 1 : 0
  bucket                  = aws_s3_bucket.logs[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Iceberg warehouse (separate bucket, same account). Also receives Athena results under athena-results/.
resource "aws_s3_bucket" "warehouse" {
  bucket        = "${var.name_prefix}warehouse-${local.account_id}-${var.region}"
  force_destroy = var.force_destroy
}

resource "aws_s3_bucket_public_access_block" "warehouse" {
  bucket                  = aws_s3_bucket.warehouse.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# CloudTrail needs to read the bucket ACL and write under AWSLogs/<account>/.
data "aws_iam_policy_document" "logs_bucket" {
  count = var.create_trail ? 1 : 0

  statement {
    sid       = "AWSCloudTrailAclCheck"
    actions   = ["s3:GetBucketAcl"]
    resources = [aws_s3_bucket.logs[0].arn]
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
    sid       = "AWSCloudTrailWrite"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.logs[0].arn}/AWSLogs/${local.account_id}/*"]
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

resource "aws_s3_bucket_policy" "logs" {
  count  = var.create_trail ? 1 : 0
  bucket = aws_s3_bucket.logs[0].id
  policy = data.aws_iam_policy_document.logs_bucket[0].json
}

# ---------------------------------------------------------------- CloudTrail

resource "aws_cloudtrail" "this" {
  count                         = var.create_trail ? 1 : 0
  name                          = "${var.name_prefix}trail"
  s3_bucket_name                = aws_s3_bucket.logs[0].id
  is_multi_region_trail         = var.trail_multi_region
  include_global_service_events = var.trail_multi_region
  enable_log_file_validation    = true # Proves later that nobody changed a file. floe skips the digests.

  event_selector {
    read_write_type           = "All"
    include_management_events = true
  }

  depends_on = [aws_s3_bucket_policy.logs]
}

# ---------------------------------------------------------------- GuardDuty

# The region's detector. GuardDuty has one per region and account.
data "aws_guardduty_detector" "this" {
  count = var.create_guardduty_export ? 1 : 0
}

locals {
  # Only this detector can write to the bucket and use the key.
  guardduty_condition = var.create_guardduty_export ? {
    "aws:SourceAccount" = local.account_id
    "aws:SourceArn"     = "arn:${local.partition}:guardduty:${var.region}:${local.account_id}:detector/${data.aws_guardduty_detector.this[0].id}"
  } : {}
}

data "aws_iam_policy_document" "guardduty_bucket" {
  count = var.create_guardduty_export ? 1 : 0

  dynamic "statement" {
    for_each = {
      "s3:GetBucketLocation" = aws_s3_bucket.logs[0].arn
      "s3:PutObject"         = "${aws_s3_bucket.logs[0].arn}/*"
    }
    content {
      actions   = [statement.key]
      resources = [statement.value]
      principals {
        type        = "Service"
        identifiers = ["guardduty.amazonaws.com"]
      }
      dynamic "condition" {
        for_each = local.guardduty_condition
        content {
          test     = "StringEquals"
          variable = condition.key
          values   = [condition.value]
        }
      }
    }
  }
}

resource "aws_s3_bucket_policy" "guardduty" {
  count  = var.create_guardduty_export ? 1 : 0
  bucket = aws_s3_bucket.logs[0].id
  policy = data.aws_iam_policy_document.guardduty_bucket[0].json
}

data "aws_iam_policy_document" "guardduty_key" {
  count = var.create_guardduty_export ? 1 : 0

  statement {
    sid       = "Account"
    actions   = ["kms:*"]
    resources = ["*"]
    principals {
      type        = "AWS"
      identifiers = ["arn:${local.partition}:iam::${local.account_id}:root"]
    }
  }

  statement {
    sid       = "GuardDutyEncrypt"
    actions   = ["kms:GenerateDataKey"]
    resources = ["*"]
    principals {
      type        = "Service"
      identifiers = ["guardduty.amazonaws.com"]
    }
    dynamic "condition" {
      for_each = local.guardduty_condition
      content {
        test     = "StringEquals"
        variable = condition.key
        values   = [condition.value]
      }
    }
  }
}

# Without this key nobody can read the exported files again: AWS waits 30 days before it deletes it.
resource "aws_kms_key" "guardduty" {
  count       = var.create_guardduty_export ? 1 : 0
  description = "${var.name_prefix}: GuardDuty findings exported to S3"
  policy      = data.aws_iam_policy_document.guardduty_key[0].json
}

resource "aws_guardduty_publishing_destination" "this" {
  count           = var.create_guardduty_export ? 1 : 0
  detector_id     = data.aws_guardduty_detector.this[0].id
  destination_arn = aws_s3_bucket.logs[0].arn
  kms_key_arn     = aws_kms_key.guardduty[0].arn
  # The queue hears about the first file too.
  depends_on = [aws_s3_bucket_policy.guardduty, aws_s3_bucket_notification.source]
}

# ---------------------------------------------------------------- who writes to the bucket floe creates

# Flow logs that floe makes, and the load balancers, web ACLs, DNS query logs and buckets of this account,
# which are yours: they only need to be told the name of the bucket.
locals {
  log_writers = {
    vpcflow = { service = "delivery.logs.amazonaws.com", source = "logs:${var.region}:${local.account_id}:*" }
    # The logs of a CloudFront web ACL come from us-east-1.
    waf = { service = "delivery.logs.amazonaws.com", source = "logs:*:${local.account_id}:*" }
    dns = { service = "delivery.logs.amazonaws.com", source = "logs:${var.region}:${local.account_id}:*" }
    # The ARN of a bucket has no account: that is another condition.
    s3access = { service = "logging.s3.amazonaws.com", source = null }
    alb      = { service = "logdelivery.elasticloadbalancing.amazonaws.com", source = "elasticloadbalancing:${var.region}:${local.account_id}:loadbalancer/*" }
  }
  log_writer = (
    local.create_bucket && (local.create_flow_logs || contains(["alb", "waf", "dns", "s3access"], var.log_source))
    ? { (var.log_source) = local.log_writers[var.log_source] } : {}
  )
}

data "aws_iam_policy_document" "writer_bucket" {
  for_each = local.log_writer

  dynamic "statement" {
    for_each = merge(
      { "s3:PutObject" = "${aws_s3_bucket.logs[0].arn}/AWSLogs/${local.account_id}/*" },
      contains(["alb", "s3access"], each.key) ? {} : { "s3:GetBucketAcl" = aws_s3_bucket.logs[0].arn },
    )
    content {
      actions   = [statement.key]
      resources = [statement.value]
      principals {
        type        = "Service"
        identifiers = [each.value.service]
      }
      condition {
        test     = each.value.source == null ? "StringEquals" : "ArnLike"
        variable = each.value.source == null ? "aws:SourceAccount" : "aws:SourceArn"
        values   = [each.value.source == null ? local.account_id : "arn:${local.partition}:${each.value.source}"]
      }
    }
  }
}

resource "aws_s3_bucket_policy" "writer" {
  for_each = local.log_writer
  bucket   = aws_s3_bucket.logs[0].id
  policy   = data.aws_iam_policy_document.writer_bucket[each.key].json
}

# ---------------------------------------------------------------- VPC Flow Logs

locals {
  create_flow_logs = length(var.flow_log_vpc_ids) > 0
  # Every field that has a column in the table.
  flow_log_fields = [
    "version", "account-id", "interface-id", "srcaddr", "dstaddr", "srcport",
    "dstport", "protocol", "packets", "bytes", "start", "end",
    "action", "log-status", "vpc-id", "subnet-id", "instance-id", "tcp-flags",
    "type", "pkt-srcaddr", "pkt-dstaddr", "region", "az-id", "sublocation-type",
    "sublocation-id", "pkt-src-aws-service", "pkt-dst-aws-service", "flow-direction", "traffic-path", "reject-reason",
  ]
}

resource "aws_flow_log" "this" {
  for_each             = var.flow_log_vpc_ids
  vpc_id               = each.value
  traffic_type         = "ALL"
  log_destination_type = "s3"
  log_destination      = aws_s3_bucket.logs[0].arn
  log_format           = join(" ", [for f in local.flow_log_fields : format("$%s", "{${f}}")])
  # The queue hears about the first file too.
  depends_on = [aws_s3_bucket_policy.writer, aws_s3_bucket_notification.source]
}

# ---------------------------------------------------------------- queue

resource "aws_sqs_queue" "dlq" {
  name                      = "${var.name_prefix}ingest-dlq"
  message_retention_seconds = 1209600
}

# Any message in the DLQ is a failed object: alarm on the first one. The daily retry empties the DLQ while
# it tries them again, so the alarm looks back for longer than that takes: OK means they were ingested.
resource "aws_cloudwatch_metric_alarm" "dlq_not_empty" {
  alarm_name          = "${var.name_prefix}ingest-dlq-not-empty"
  alarm_description   = "floe ingest DLQ has messages: log files that could not be ingested. The Lambda's log says why. floe tries them again every day, and this alarm stays on until they are in the table. See deploy/terraform/README.md."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  statistic           = "Maximum"
  dimensions          = { QueueName = aws_sqs_queue.dlq.name }
  period              = 300
  evaluation_periods  = min(288, ceil((local.give_up_s + 1800) / 300)) # 288: AWS allows one day.
  datapoints_to_alarm = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.alarm_actions
  ok_actions          = local.alarm_actions
}

# No logs arrive: the trail was stopped, or the bucket's events no longer reach the queue. CloudTrail
# delivers every few minutes, and floe's own activity makes events even in an idle account, though only in
# the 3 or 4 hours when its daily jobs run. The daily reconcile also sends the files that were not
# notified, all in the same hour. So: at most 2 hours with messages in the last 24. A flow log delivers all
# day while there is a network interface, used or not. A day without findings, or without
# requests to a load balancer, can be normal: no alarm for those.
resource "aws_cloudwatch_metric_alarm" "no_logs" {
  count               = var.no_logs_alarm_enabled && contains(["cloudtrail", "vpcflow"], var.log_source) ? 1 : 0
  alarm_name          = "${var.name_prefix}no-logs"
  alarm_description   = "floe got almost no log files in the last 24 hours. Check that the trail or the flow log is on and that the bucket's object events reach the queue."
  namespace           = "AWS/SQS"
  metric_name         = "NumberOfMessagesSent"
  statistic           = "Sum"
  dimensions          = { QueueName = aws_sqs_queue.ingest.name }
  period              = 3600
  evaluation_periods  = 24
  datapoints_to_alarm = 22
  comparison_operator = "LessThanThreshold"
  threshold           = 1
  # The queue reports zeros while the Lambda polls it. No data at all is a stack younger than a day.
  treat_missing_data = "notBreaching"
  alarm_actions      = local.alarm_actions
  ok_actions         = local.alarm_actions
}

# Files wait and nobody takes them: the Lambda is throttled, or its trigger is off. SQS deletes them after 4
# days. A file that fails is waiting too, for up to give_up_s.
resource "aws_cloudwatch_metric_alarm" "queue_stuck" {
  alarm_name          = "${var.name_prefix}ingest-stuck"
  alarm_description   = "Log files wait in floe's queue for too long. Check that the Lambda runs: throttling (account concurrency), or a disabled SQS trigger."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateAgeOfOldestMessage"
  statistic           = "Maximum"
  dimensions          = { QueueName = aws_sqs_queue.ingest.name }
  period              = 300
  evaluation_periods  = 3
  comparison_operator = "GreaterThanThreshold"
  threshold           = local.give_up_s + 3600
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.alarm_actions
  ok_actions          = local.alarm_actions
}

resource "aws_sqs_queue" "ingest" {
  name                       = "${var.name_prefix}ingest"
  visibility_timeout_seconds = local.queue_visibility_s
  message_retention_seconds  = 345600
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq.arn
    maxReceiveCount     = local.max_receives
  })
}

# Backfill queue: floe backfill sends synthetic notifications here. Its own event source mapping
# caps it at 2 Lambdas, so a backfill cannot starve live ingestion. Shares the DLQ. The queue and its
# mapping exist together or not at all: a queue without a consumer would accept a backfill and stall.
resource "aws_sqs_queue" "backfill" {
  count                      = var.backfill_enabled ? 1 : 0
  name                       = "${var.name_prefix}backfill"
  visibility_timeout_seconds = local.queue_visibility_s
  message_retention_seconds  = 345600
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq.arn
    maxReceiveCount     = local.max_receives
  })
}

# One policy for every mode: only the statements for the chosen mode are rendered.
data "aws_iam_policy_document" "queue" {
  dynamic "statement" {
    for_each = local.s3_notify ? [1] : []
    content {
      sid       = "S3Notifications"
      actions   = ["sqs:SendMessage"]
      resources = [aws_sqs_queue.ingest.arn]
      principals {
        type        = "Service"
        identifiers = ["s3.amazonaws.com"]
      }
      condition {
        test     = "ArnEquals"
        variable = "aws:SourceArn"
        values   = [local.source_bucket_arn]
      }
    }
  }

  dynamic "statement" {
    for_each = local.sns_mode ? [1] : []
    content {
      sid       = "SnsSubscription"
      actions   = ["sqs:SendMessage"]
      resources = [aws_sqs_queue.ingest.arn]
      principals {
        type        = "Service"
        identifiers = ["sns.amazonaws.com"]
      }
      condition {
        test     = "ArnEquals"
        variable = "aws:SourceArn"
        values   = [var.source_sns_topic_arn]
      }
    }
  }

  dynamic "statement" {
    for_each = local.events_mode ? [1] : []
    content {
      sid       = "EventBridgeRule"
      actions   = ["sqs:SendMessage"]
      resources = [aws_sqs_queue.ingest.arn]
      principals {
        type        = "Service"
        identifiers = ["events.amazonaws.com"]
      }
      condition {
        test     = "ArnEquals"
        variable = "aws:SourceArn"
        values   = [aws_cloudwatch_event_rule.source[0].arn]
      }
    }
  }
}

resource "aws_sqs_queue_policy" "ingest" {
  queue_url = aws_sqs_queue.ingest.id
  policy    = data.aws_iam_policy_document.queue.json
}

# Created bucket, or an existing one with source_events = "s3": Terraform owns its notifications.
resource "aws_s3_bucket_notification" "source" {
  count  = local.s3_notify ? 1 : 0
  bucket = local.source_bucket_name
  queue {
    queue_arn     = aws_sqs_queue.ingest.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = var.source_prefix
  }
  depends_on = [aws_sqs_queue_policy.ingest]
}

# Earlier versions named this resource `logs` and had no count. Without this block, an upgrade
# plans a destroy of the old address and a create of the new one on the same bucket, and the
# destroy can run last and remove the notification the create just wrote.
moved {
  from = aws_s3_bucket_notification.logs
  to   = aws_s3_bucket_notification.source[0]
}

# Existing bucket, source_events = "sns": the bucket's notifications go to a topic you own, and
# that topic delivers the raw S3 notification to the queue. The bucket is not touched.
resource "aws_sns_topic_subscription" "source" {
  count                = local.sns_mode ? 1 : 0
  topic_arn            = var.source_sns_topic_arn
  protocol             = "sqs"
  endpoint             = aws_sqs_queue.ingest.arn
  raw_message_delivery = true
  depends_on           = [aws_sqs_queue_policy.ingest]
}

# Existing bucket, source_events = "eventbridge": an EventBridge rule on the bucket and prefix.
# The bucket's notifications are not touched, but EventBridge must be enabled on the bucket (README).
resource "aws_cloudwatch_event_rule" "source" {
  count = local.events_mode ? 1 : 0
  name  = "${var.name_prefix}ingest-source"
  event_pattern = jsonencode({
    source        = ["aws.s3"]
    "detail-type" = ["Object Created"]
    detail = {
      bucket = { name = [var.source_bucket] }
      object = { key = [{ prefix = var.source_prefix }] }
    }
  })
}

resource "aws_cloudwatch_event_target" "source" {
  count = local.events_mode ? 1 : 0
  rule  = aws_cloudwatch_event_rule.source[0].name
  arn   = aws_sqs_queue.ingest.arn
}

# ---------------------------------------------------------------- ledger

resource "aws_dynamodb_table" "ledger" {
  name         = "${var.name_prefix}ledger"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"

  attribute {
    name = "pk"
    type = "S"
  }

  # Ledger entries never expire (see docs/compaction.md). Set explicitly: omitting the block
  # would leave TTL as it is on tables that already exist.
  ttl {
    attribute_name = "ttl"
    enabled        = false
  }
}

# ---------------------------------------------------------------- catalog

resource "aws_glue_catalog_database" "floe" {
  name         = local.glue_database
  location_uri = "s3://${aws_s3_bucket.warehouse.id}/warehouse"
}

# ---------------------------------------------------------------- lambda

data "aws_iam_policy_document" "assume_lambda" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "lambda" {
  name               = "${var.name_prefix}lambda"
  assume_role_policy = data.aws_iam_policy_document.assume_lambda.json
}

data "aws_iam_policy_document" "lambda" {
  statement {
    sid       = "Logs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.lambda.arn}:*"]
  }

  statement {
    sid       = "ReadQueue"
    actions   = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes", "sqs:ChangeMessageVisibility"]
    resources = concat([aws_sqs_queue.ingest.arn], aws_sqs_queue.backfill[*].arn)
  }

  # Source objects. For an existing bucket in another account this must be paired with a bucket
  # policy in that account (output source_bucket_policy_statement).
  statement {
    sid       = "ReadSourceObjects"
    actions   = ["s3:GetObject"]
    resources = ["${local.source_bucket_arn}/${var.source_prefix}*"]
  }

  dynamic "statement" {
    for_each = var.source_kms_key_arn != null || var.create_guardduty_export ? [1] : []
    content {
      sid       = "ReadSourceKey"
      actions   = ["kms:Decrypt"]
      resources = compact([var.source_kms_key_arn, one(aws_kms_key.guardduty[*].arn)])
    }
  }

  statement {
    # DeleteObject: iceberg-rust removes the Parquet it just wrote when it has no rows (a log file with no events).
    sid       = "Warehouse"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.warehouse.arn}/warehouse/*"]
  }

  statement {
    sid       = "WarehouseList"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.warehouse.arn]
  }

  statement {
    sid       = "Ledger"
    actions   = concat(["dynamodb:UpdateItem", "dynamodb:GetItem"], var.reconcile_enabled ? ["dynamodb:BatchGetItem"] : [])
    resources = [aws_dynamodb_table.ledger.arn]
  }

  # Reconcile: list the source objects and queue the ones that were never notified. A bucket in
  # another account also needs output source_bucket_list_policy_statement in its policy.
  dynamic "statement" {
    for_each = var.reconcile_enabled ? [1] : []
    content {
      sid       = "ListSource"
      actions   = ["s3:ListBucket"]
      resources = [local.source_bucket_arn]
      condition {
        test     = "StringLike"
        variable = "s3:prefix"
        values   = ["${var.source_prefix}*"]
      }
    }
  }

  dynamic "statement" {
    for_each = var.reconcile_enabled ? [1] : []
    content {
      sid       = "SendMissed"
      actions   = ["sqs:SendMessage"]
      resources = [aws_sqs_queue.ingest.arn]
    }
  }

  # The daily retry of the failed files: SQS moves them with the caller's permissions.
  dynamic "statement" {
    for_each = var.reconcile_enabled ? [1] : []
    content {
      sid       = "RetryFailed"
      actions   = ["sqs:StartMessageMoveTask", "sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"]
      resources = [aws_sqs_queue.dlq.arn]
    }
  }

  # Glue Iceberg catalog: the table is created by the function on first run.
  statement {
    sid = "GlueCatalog"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:GetTables",
    ]
    resources = [
      "arn:${local.partition}:glue:${var.region}:${local.account_id}:catalog",
      aws_glue_catalog_database.floe.arn,
      "arn:${local.partition}:glue:${var.region}:${local.account_id}:table/${local.glue_database}/*",
    ]
  }
}

resource "aws_iam_role_policy" "lambda" {
  name   = "${var.name_prefix}lambda"
  role   = aws_iam_role.lambda.id
  policy = data.aws_iam_policy_document.lambda.json
}

resource "aws_cloudwatch_log_group" "lambda" {
  name              = "/aws/lambda/${local.fn_name}"
  retention_in_days = var.log_retention_days
}

resource "aws_lambda_function" "ingest" {
  function_name    = local.fn_name
  role             = aws_iam_role.lambda.arn
  runtime          = "provided.al2023"
  handler          = "bootstrap"
  architectures    = ["arm64"]
  filename         = var.lambda_zip_path
  source_code_hash = filebase64sha256(var.lambda_zip_path)
  memory_size      = var.lambda_memory_mb
  timeout          = var.lambda_timeout_s

  environment {
    variables = {
      FLOE_CATALOG      = "glue"
      FLOE_WAREHOUSE    = "s3://${aws_s3_bucket.warehouse.id}/warehouse"
      FLOE_NAMESPACE    = local.glue_database
      FLOE_SOURCE       = var.log_source
      FLOE_TABLE        = local.table_name
      FLOE_LEDGER       = "dynamodb"
      FLOE_LEDGER_TABLE = aws_dynamodb_table.ledger.name

      FLOE_CUSTOM_METRICS       = tostring(var.custom_metrics_enabled)
      FLOE_FULL_DUPLICATE_CHECK = tostring(var.full_duplicate_check)
      FLOE_MERGE_BELOW_KB       = tostring(var.merge_objects_below_kb)
    }
  }

  depends_on = [aws_cloudwatch_log_group.lambda, aws_iam_role_policy.lambda]
}

resource "aws_lambda_event_source_mapping" "ingest" {
  event_source_arn                   = aws_sqs_queue.ingest.arn
  function_name                      = aws_lambda_function.ingest.arn
  batch_size                         = var.batch_size
  maximum_batching_window_in_seconds = var.batch_window_s
  function_response_types            = ["ReportBatchItemFailures"]

  # Few writers on one table: commit contention, not throughput, is the limit (docs/benchmark.md).
  scaling_config {
    maximum_concurrency = var.max_concurrency
  }
}

# Backfill: the same Lambda, capped at the AWS minimum of 2 so a backfill cannot take all writers.
resource "aws_lambda_event_source_mapping" "backfill" {
  count                              = var.backfill_enabled ? 1 : 0
  event_source_arn                   = aws_sqs_queue.backfill[0].arn
  function_name                      = aws_lambda_function.ingest.arn
  batch_size                         = var.batch_size
  maximum_batching_window_in_seconds = var.batch_window_s
  function_response_types            = ["ReportBatchItemFailures"]

  scaling_config {
    maximum_concurrency = 2
  }
}

# ---------------------------------------------------------------- daily jobs

# Their own group, because CloudWatch counts the schedules that could not start per group.
resource "aws_scheduler_schedule_group" "floe" {
  name = "${var.name_prefix}daily"
}

# A schedule that cannot start its job leaves no other trace: no invocation, no query, no error.
resource "aws_cloudwatch_metric_alarm" "schedule_failed" {
  alarm_name          = "${var.name_prefix}schedule-failed"
  alarm_description   = "One of floe's daily jobs could not be started. Check the roles that EventBridge Scheduler uses."
  namespace           = "AWS/Scheduler"
  metric_name         = "InvocationDroppedCount"
  statistic           = "Sum"
  dimensions          = { ScheduleGroup = aws_scheduler_schedule_group.floe.name }
  period              = 3600
  evaluation_periods  = local.daily_job_hours
  datapoints_to_alarm = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.alarm_actions
  ok_actions          = local.alarm_actions
}

# ---------------------------------------------------------------- reconcile (scheduled)

# S3 can miss notifications, above all in the minutes after they are configured, and never resends
# them. Once a day the same Lambda lists the last days of the bucket and queues what the ledger does
# not know (docs/design.md 8.9).
resource "aws_scheduler_schedule" "reconcile" {
  count                        = var.reconcile_enabled ? 1 : 0
  group_name                   = aws_scheduler_schedule_group.floe.name
  name                         = "${var.name_prefix}reconcile"
  schedule_expression          = var.reconcile_schedule
  schedule_expression_timezone = "UTC"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_lambda_function.ingest.arn
    role_arn = aws_iam_role.reconcile[0].arn
    input = jsonencode({
      reconcile = {
        bucket        = local.source_bucket_name
        prefix        = var.source_prefix
        lookback_days = var.reconcile_lookback_days
        queue_url     = aws_sqs_queue.ingest.id
        retry_failed = {
          dlq_arn   = aws_sqs_queue.dlq.arn
          queue_arn = aws_sqs_queue.ingest.arn
        }
      }
    })
    # Retries of the delivery. A run that fails is retried by Lambda (two more times).
    retry_policy {
      maximum_retry_attempts = 3
    }
  }

  depends_on = [aws_iam_role_policy.reconcile]
}

resource "aws_iam_role" "reconcile" {
  count              = var.reconcile_enabled ? 1 : 0
  name               = "${var.name_prefix}reconcile"
  assume_role_policy = data.aws_iam_policy_document.assume_scheduler[0].json
}

data "aws_iam_policy_document" "reconcile" {
  count = var.reconcile_enabled ? 1 : 0
  statement {
    sid       = "InvokeIngest"
    actions   = ["lambda:InvokeFunction"]
    resources = [aws_lambda_function.ingest.arn]
  }
}

resource "aws_iam_role_policy" "reconcile" {
  count  = var.reconcile_enabled ? 1 : 0
  name   = "${var.name_prefix}reconcile"
  role   = aws_iam_role.reconcile[0].id
  policy = data.aws_iam_policy_document.reconcile[0].json
}

# A reconcile run that fails leaves no message in the DLQ, so it needs its own alarm. It also sees an ingest
# invocation that crashes or times out.
resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  alarm_name          = "${var.name_prefix}ingest-errors"
  alarm_description   = "A floe Lambda invocation failed: a reconcile run that could not check everything, or an ingest batch that crashed or timed out. See the log group."
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  statistic           = "Sum"
  dimensions          = { FunctionName = aws_lambda_function.ingest.function_name }
  period              = 300
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.alarm_actions
  ok_actions          = local.alarm_actions
}

# Only with reconcile until 0.2.
moved {
  from = aws_cloudwatch_metric_alarm.lambda_errors[0]
  to   = aws_cloudwatch_metric_alarm.lambda_errors
}

# ---------------------------------------------------------------- maintenance (Athena, scheduled)

# Snapshot expiration and orphan removal run as Athena queries on a schedule. floe creates the Iceberg
# table at runtime, so a Glue table optimizer cannot be declared here (see docs/compaction.md).
resource "aws_athena_workgroup" "maintenance" {
  count         = var.maintenance_enabled ? 1 : 0
  name          = "${var.name_prefix}maintenance"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration = true
    engine_version {
      selected_engine_version = "Athena engine version 3"
    }
    result_configuration {
      output_location = "s3://${aws_s3_bucket.warehouse.id}/athena-results/"
    }
  }
}

# The scheduled statements run in a workgroup of their own: people query in the one above, and their typos
# are not failed maintenance.
resource "aws_athena_workgroup" "scheduled" {
  count         = var.maintenance_enabled ? 1 : 0
  name          = "${var.name_prefix}maintenance-jobs"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    engine_version {
      selected_engine_version = "Athena engine version 3"
    }
    result_configuration {
      output_location = "s3://${aws_s3_bucket.warehouse.id}/athena-results/"
    }
  }
}

# One per kind of statement, because CloudWatch counts them apart: VACUUM is DML; OPTIMIZE and the retention
# setting are DDL (seen in AWS). On for as long as the last run of a daily statement is a failed one, and a bit more so it does not go off
# and on between two that fail.
resource "aws_cloudwatch_metric_alarm" "maintenance_failed" {
  for_each            = toset(var.maintenance_enabled ? ["DDL", "DML"] : [])
  alarm_name          = "${var.name_prefix}maintenance-failed-${lower(each.key)}"
  alarm_description   = "floe's daily maintenance failed (VACUUM, OPTIMIZE or the retention setting). No event is lost, but storage and query cost grow until it works. See the query history of the Athena workgroup ${aws_athena_workgroup.scheduled[0].name}."
  namespace           = "AWS/Athena"
  metric_name         = "TotalExecutionTime"
  statistic           = "SampleCount"
  dimensions          = { WorkGroup = aws_athena_workgroup.scheduled[0].name, QueryState = "FAILED", QueryType = each.key }
  period              = 3600
  evaluation_periods  = local.daily_job_hours
  datapoints_to_alarm = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.alarm_actions
  ok_actions          = local.alarm_actions
}

data "aws_iam_policy_document" "assume_scheduler" {
  count = var.maintenance_enabled || var.reconcile_enabled ? 1 : 0
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  count              = var.maintenance_enabled ? 1 : 0
  name               = "${var.name_prefix}maintenance"
  assume_role_policy = data.aws_iam_policy_document.assume_scheduler[0].json
}

data "aws_iam_policy_document" "scheduler" {
  count = var.maintenance_enabled ? 1 : 0

  statement {
    sid       = "AthenaStart"
    actions   = ["athena:StartQueryExecution", "athena:GetQueryExecution"]
    resources = [aws_athena_workgroup.scheduled[0].arn]
  }

  # Athena runs the maintenance statement with the caller's identity, so it needs the table.
  statement {
    sid = "GlueTable"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:UpdateTable",
    ]
    resources = [
      "arn:${local.partition}:glue:${var.region}:${local.account_id}:catalog",
      aws_glue_catalog_database.floe.arn,
      "arn:${local.partition}:glue:${var.region}:${local.account_id}:table/${local.glue_database}/${local.table_name}",
    ]
  }

  statement {
    sid       = "WarehouseData"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.warehouse.arn}/warehouse/*"]
  }

  statement {
    sid       = "WarehouseList"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.warehouse.arn]
  }

  statement {
    sid       = "AthenaResults"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"]
    resources = ["${aws_s3_bucket.warehouse.arn}/athena-results/*"]
  }
}

resource "aws_iam_role_policy" "scheduler" {
  count  = var.maintenance_enabled ? 1 : 0
  name   = "${var.name_prefix}maintenance"
  role   = aws_iam_role.scheduler[0].id
  policy = data.aws_iam_policy_document.scheduler[0].json
}

locals {
  maintenance_table = "${local.glue_database}.${local.table_name}"
  # Hours that the alarm of a daily job looks back.
  daily_job_hours = 26
  # Retention is a table property read by VACUUM; set it right before each VACUUM.
  maintenance_jobs = var.maintenance_enabled ? {
    retention = {
      schedule = var.retention_schedule
      sql      = "ALTER TABLE ${local.maintenance_table} SET TBLPROPERTIES ('vacuum_max_snapshot_age_seconds'='${var.snapshot_retention_s}')"
    }
    vacuum = {
      schedule = var.vacuum_schedule
      sql      = "VACUUM ${local.maintenance_table}"
    }
    optimize = {
      schedule = var.optimize_schedule
      sql      = "OPTIMIZE ${local.maintenance_table} REWRITE DATA USING BIN_PACK"
    }
  } : {}
}

resource "aws_scheduler_schedule" "maintenance" {
  for_each                     = local.maintenance_jobs
  name                         = "${var.name_prefix}maintenance-${each.key}"
  group_name                   = aws_scheduler_schedule_group.floe.name
  schedule_expression          = each.value.schedule
  schedule_expression_timezone = "UTC"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = "arn:${local.partition}:scheduler:::aws-sdk:athena:startQueryExecution"
    role_arn = aws_iam_role.scheduler[0].arn
    input = jsonencode({
      QueryString           = each.value.sql
      WorkGroup             = aws_athena_workgroup.scheduled[0].name
      QueryExecutionContext = { Database = local.glue_database }
    })
    retry_policy {
      maximum_retry_attempts = 0
    }
  }
}
