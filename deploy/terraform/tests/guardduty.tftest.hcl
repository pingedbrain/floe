# Plan-time checks for log_source = "guardduty". No AWS: the provider is mocked.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
  mock_data "aws_guardduty_detector" {
    defaults = { id = "dddddddddddddddddddddddddddddddd" }
  }
}

variables {
  lambda_zip_path = "tests/placeholder.bin"
  log_source      = "guardduty"
  name_prefix     = "floe-gd-"
  glue_database   = "floe_guardduty"
}

run "the_table_is_guardduty_everywhere" {
  command = plan

  assert {
    condition     = aws_lambda_function.ingest.environment[0].variables["FLOE_SOURCE"] == "guardduty" && aws_lambda_function.ingest.environment[0].variables["FLOE_TABLE"] == "guardduty"
    error_message = "the Lambda must read GuardDuty files into the guardduty table"
  }
  assert {
    condition     = strcontains(aws_scheduler_schedule.maintenance["vacuum"].target[0].input, "VACUUM floe_guardduty.guardduty")
    error_message = "maintenance must run on the same table"
  }
  assert {
    condition     = length(aws_cloudwatch_metric_alarm.no_logs) == 0
    error_message = "days without findings are normal: no alarm for them"
  }
  assert {
    condition     = length(aws_kms_key.guardduty) == 0 && length(aws_guardduty_publishing_destination.this) == 0
    error_message = "GuardDuty is not touched unless create_guardduty_export is set"
  }
}

run "the_export_can_be_created" {
  command = plan

  variables {
    create_guardduty_export = true
  }

  assert {
    condition     = length(aws_guardduty_publishing_destination.this) == 1 && length(aws_kms_key.guardduty) == 1 && length(aws_s3_bucket_policy.guardduty) == 1
    error_message = "the export needs a destination, a key and a bucket policy"
  }
  assert {
    condition     = alltrue([for s in data.aws_iam_policy_document.guardduty_bucket[0].statement : length(s.condition) == 2])
    error_message = "only this account's detector may write to the bucket"
  }
  assert {
    condition     = contains([for s in data.aws_iam_policy_document.lambda.statement : s.sid], "ReadSourceKey")
    error_message = "the Lambda must be able to decrypt the findings"
  }
}

run "the_export_needs_the_bucket_floe_creates" {
  command = plan

  variables {
    create_guardduty_export = true
    source_bucket           = "existing-logs"
    source_events           = "eventbridge"
  }

  expect_failures = [var.create_guardduty_export]
}

run "a_trail_is_not_for_guardduty" {
  command = plan

  variables {
    create_trail = true
  }

  expect_failures = [var.create_trail]
}

run "cloudtrail_stays_as_it_was" {
  command = plan

  variables {
    log_source    = "cloudtrail"
    name_prefix   = "floe-"
    glue_database = "floe"
  }

  assert {
    condition     = aws_lambda_function.ingest.environment[0].variables["FLOE_TABLE"] == "cloudtrail" && length(aws_cloudwatch_metric_alarm.no_logs) == 1
    error_message = "the default stack keeps its table and its alarm"
  }
}

run "another_source_is_refused" {
  command = plan

  variables {
    log_source = "vpcflow"
  }

  expect_failures = [var.log_source]
}
