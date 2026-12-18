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
  glue_database      = var.glue_database
  fn_name            = "${var.name_prefix}ingest"
  # Known before the trail exists, so the bucket policy can reference it without a dependency cycle.
  trail_arn = "arn:${local.partition}:cloudtrail:${var.region}:${local.account_id}:trail/${var.name_prefix}trail"
}

data "aws_partition" "current" {}

# ---------------------------------------------------------------- buckets

# CloudTrail logs (source). force_destroy so the e2e run can always be torn down.
resource "aws_s3_bucket" "logs" {
  bucket        = "${var.name_prefix}logs-${local.account_id}-${var.region}"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "logs" {
  bucket                  = aws_s3_bucket.logs.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Iceberg warehouse (separate bucket, same account). Also receives Athena results under athena-results/.
resource "aws_s3_bucket" "warehouse" {
  bucket        = "${var.name_prefix}warehouse-${local.account_id}-${var.region}"
  force_destroy = true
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
    resources = [aws_s3_bucket.logs.arn]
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
    resources = ["${aws_s3_bucket.logs.arn}/AWSLogs/${local.account_id}/*"]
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
  bucket = aws_s3_bucket.logs.id
  policy = data.aws_iam_policy_document.logs_bucket[0].json
}

# ---------------------------------------------------------------- CloudTrail

resource "aws_cloudtrail" "this" {
  count                         = var.create_trail ? 1 : 0
  name                          = "${var.name_prefix}trail"
  s3_bucket_name                = aws_s3_bucket.logs.id
  is_multi_region_trail         = false
  include_global_service_events = false
  enable_log_file_validation    = false

  event_selector {
    read_write_type           = "All"
    include_management_events = true
  }

  depends_on = [aws_s3_bucket_policy.logs]
}

# ---------------------------------------------------------------- queue

resource "aws_sqs_queue" "dlq" {
  name                      = "${var.name_prefix}ingest-dlq"
  message_retention_seconds = 1209600
}

# Any message in the DLQ is a failed object: alarm on the first one. Not exercised in AWS yet.
resource "aws_cloudwatch_metric_alarm" "dlq_not_empty" {
  alarm_name          = "${var.name_prefix}ingest-dlq-not-empty"
  alarm_description   = "floe ingest DLQ has messages: failed S3 objects. Redrive: see deploy/terraform/README.md."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  statistic           = "Maximum"
  dimensions          = { QueueName = aws_sqs_queue.dlq.name }
  period              = 300
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "notBreaching"
  alarm_actions       = var.alarm_sns_topic_arn == null ? [] : [var.alarm_sns_topic_arn]
  ok_actions          = var.alarm_sns_topic_arn == null ? [] : [var.alarm_sns_topic_arn]
}

resource "aws_sqs_queue" "ingest" {
  name                       = "${var.name_prefix}ingest"
  visibility_timeout_seconds = local.queue_visibility_s
  message_retention_seconds  = 345600
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq.arn
    maxReceiveCount     = 5
  })
}

data "aws_iam_policy_document" "queue" {
  statement {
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
      values   = [aws_s3_bucket.logs.arn]
    }
  }
}

resource "aws_sqs_queue_policy" "ingest" {
  queue_url = aws_sqs_queue.ingest.id
  policy    = data.aws_iam_policy_document.queue.json
}

resource "aws_s3_bucket_notification" "logs" {
  bucket = aws_s3_bucket.logs.id
  queue {
    queue_arn     = aws_sqs_queue.ingest.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "AWSLogs/"
  }
  depends_on = [aws_sqs_queue_policy.ingest]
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
    resources = [aws_sqs_queue.ingest.arn]
  }

  statement {
    sid       = "ReadSourceObjects"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.logs.arn}/AWSLogs/*"]
  }

  statement {
    sid       = "Warehouse"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.warehouse.arn}/*"]
  }

  statement {
    sid       = "WarehouseList"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.warehouse.arn]
  }

  statement {
    sid       = "Ledger"
    actions   = ["dynamodb:UpdateItem", "dynamodb:GetItem"]
    resources = [aws_dynamodb_table.ledger.arn]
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
      FLOE_TABLE        = var.table_name
      FLOE_LEDGER       = "dynamodb"
      FLOE_LEDGER_TABLE = aws_dynamodb_table.ledger.name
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

data "aws_iam_policy_document" "assume_scheduler" {
  count = var.maintenance_enabled ? 1 : 0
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
    resources = [aws_athena_workgroup.maintenance[0].arn]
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
      "arn:${local.partition}:glue:${var.region}:${local.account_id}:table/${local.glue_database}/${var.table_name}",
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
  maintenance_table = "${local.glue_database}.${var.table_name}"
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
      WorkGroup             = aws_athena_workgroup.maintenance[0].name
      QueryExecutionContext = { Database = local.glue_database }
    })
    retry_policy {
      maximum_retry_attempts = 0
    }
  }
}
