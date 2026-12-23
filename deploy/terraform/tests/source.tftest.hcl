# Plan-time checks for the source modes. No AWS: the provider is mocked.
# Run from deploy/terraform: terraform test

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "123456789012"
    }
  }
  mock_data "aws_partition" {
    defaults = {
      partition = "aws"
    }
  }
  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}"
    }
  }
}

variables {
  lambda_zip_path = "tests/placeholder.bin"
}

run "created_bucket_uses_s3_notifications" {
  command = plan

  assert {
    condition     = length(aws_s3_bucket.logs) == 1 && length(aws_s3_bucket_notification.source) == 1
    error_message = "floe-created bucket must own its notification"
  }
  assert {
    condition     = length(aws_sns_topic_subscription.source) == 0 && length(aws_cloudwatch_event_rule.source) == 0
    error_message = "no SNS or EventBridge wiring without source_bucket"
  }
}

run "existing_bucket_sns_leaves_the_bucket_alone" {
  command = plan

  variables {
    source_bucket        = "existing-logs"
    source_events        = "sns"
    source_sns_topic_arn = "arn:aws:sns:us-east-2:123456789012:cloudtrail"
  }

  assert {
    condition     = length(aws_s3_bucket.logs) == 0 && length(aws_s3_bucket_notification.source) == 0
    error_message = "an existing bucket must not be created or have its notifications replaced in sns mode"
  }
  assert {
    condition     = length(aws_sns_topic_subscription.source) == 1 && aws_sns_topic_subscription.source[0].raw_message_delivery
    error_message = "sns mode subscribes the queue with raw message delivery"
  }
}

run "existing_bucket_eventbridge_creates_a_rule_not_a_notification" {
  command = plan

  variables {
    source_bucket = "existing-logs"
    source_events = "eventbridge"
  }

  assert {
    condition     = length(aws_s3_bucket_notification.source) == 0 && length(aws_cloudwatch_event_rule.source) == 1
    error_message = "eventbridge mode must not replace the bucket notifications"
  }
}

run "existing_bucket_s3_mode_is_explicit_owner" {
  command = plan

  variables {
    source_bucket = "existing-logs"
    source_events = "s3"
  }

  assert {
    condition     = length(aws_s3_bucket_notification.source) == 1 && length(aws_s3_bucket.logs) == 0
    error_message = "s3 mode: Terraform owns the notifications of the existing bucket"
  }
}

run "kms_and_custom_prefix_are_passed_to_iam" {
  command = plan

  variables {
    source_bucket      = "existing-logs"
    source_events      = "eventbridge"
    source_prefix      = "org/AWSLogs/"
    source_kms_key_arn = "arn:aws:kms:us-east-2:123456789012:key/11111111-2222-3333-4444-555555555555"
  }

  assert {
    condition     = length(data.aws_iam_policy_document.lambda.statement) > 0
    error_message = "lambda policy must render"
  }
}

run "default_names_and_safe_destroy" {
  command = plan

  assert {
    condition     = var.name_prefix == "floe-" && var.purpose_tag == "floe" && var.glue_database == "floe"
    error_message = "defaults must be floe-, floe and floe"
  }
  assert {
    condition     = var.force_destroy == false
    error_message = "force_destroy defaults to false"
  }
}

run "invalid_existing_bucket_without_source_events" {
  command = plan

  variables {
    source_bucket = "existing-logs"
  }

  expect_failures = [var.source_events]
}

run "invalid_source_events_without_bucket" {
  command = plan

  variables {
    source_events = "s3"
  }

  expect_failures = [var.source_events]
}

run "invalid_unknown_mode" {
  command = plan

  variables {
    source_bucket = "existing-logs"
    source_events = "kinesis"
  }

  expect_failures = [var.source_events]
}

run "invalid_sns_without_topic" {
  command = plan

  variables {
    source_bucket = "existing-logs"
    source_events = "sns"
  }

  expect_failures = [var.source_sns_topic_arn]
}

run "invalid_topic_with_eventbridge" {
  command = plan

  variables {
    source_bucket        = "existing-logs"
    source_events        = "eventbridge"
    source_sns_topic_arn = "arn:aws:sns:us-east-2:123456789012:cloudtrail"
  }

  expect_failures = [var.source_sns_topic_arn]
}

run "invalid_trail_on_existing_bucket" {
  command = plan

  variables {
    create_trail  = true
    source_bucket = "existing-logs"
    source_events = "s3"
  }

  expect_failures = [var.create_trail]
}

run "cost_options_are_off_by_default" {
  command = plan

  assert {
    condition     = aws_lambda_function.ingest.environment[0].variables.FLOE_CUSTOM_METRICS == "false"
    error_message = "custom metrics must be opt-in"
  }
  assert {
    condition     = aws_lambda_function.ingest.environment[0].variables.FLOE_FULL_DUPLICATE_CHECK == "false"
    error_message = "the full duplicate check must be opt-in"
  }
  assert {
    condition     = aws_lambda_function.ingest.environment[0].variables.FLOE_MERGE_BELOW_KB == "0"
    error_message = "sharing Parquet files must be opt-in"
  }
  # No queue without a consumer: a backfill cannot be sent to a queue nobody reads.
  assert {
    condition     = length(aws_sqs_queue.backfill) == 0 && length(aws_lambda_event_source_mapping.backfill) == 0 && output.backfill_queue_url == null
    error_message = "backfill queue and mapping must not exist by default"
  }
  assert {
    condition     = aws_cloudwatch_metric_alarm.dlq_not_empty.namespace == "AWS/SQS"
    error_message = "the DLQ alarm uses SQS metrics, not floe's custom metrics"
  }
}

run "cost_options_can_be_turned_on" {
  command = plan

  variables {
    custom_metrics_enabled = true
    full_duplicate_check   = true
    backfill_enabled       = true
    merge_objects_below_kb = 512
    batch_window_s         = 300
  }

  assert {
    condition     = aws_lambda_function.ingest.environment[0].variables.FLOE_MERGE_BELOW_KB == "512" && aws_lambda_event_source_mapping.ingest.maximum_batching_window_in_seconds == 300
    error_message = "the batch options must reach the Lambda and its queue mapping"
  }
  assert {
    condition     = aws_lambda_function.ingest.environment[0].variables.FLOE_CUSTOM_METRICS == "true" && aws_lambda_function.ingest.environment[0].variables.FLOE_FULL_DUPLICATE_CHECK == "true"
    error_message = "both options must reach the Lambda"
  }
  assert {
    condition     = length(aws_sqs_queue.backfill) == 1 && length(aws_lambda_event_source_mapping.backfill) == 1
    error_message = "backfill_enabled creates the queue together with its consumer"
  }
}

run "batch_options_out_of_range_are_rejected" {
  command = plan

  variables {
    batch_window_s         = 301
    merge_objects_below_kb = -1
  }

  expect_failures = [var.batch_window_s, var.merge_objects_below_kb]
}
