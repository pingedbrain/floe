# Plan-time checks for log_source = "vpcflow". No AWS: the provider is mocked.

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
}

variables {
  lambda_zip_path = "tests/placeholder.bin"
  log_source      = "vpcflow"
  name_prefix     = "floe-vpc-"
  glue_database   = "floe_vpcflow"
}

run "no_flow_log_unless_asked" {
  command = plan

  assert {
    condition     = aws_lambda_function.ingest.environment[0].variables["FLOE_SOURCE"] == "vpcflow" && aws_lambda_function.ingest.environment[0].variables["FLOE_TABLE"] == "vpcflow"
    error_message = "the Lambda must read flow logs into the vpcflow table"
  }
  assert {
    condition     = length(aws_flow_log.this) == 0 && length(aws_s3_bucket_policy.flow_logs) == 0
    error_message = "no VPC is touched unless flow_log_vpc_ids is set"
  }
  assert {
    condition     = length(aws_cloudwatch_metric_alarm.no_logs) == 1
    error_message = "a flow log delivers all day: its silence is an alarm"
  }
}

run "a_flow_log_per_vpc" {
  command = plan

  variables {
    flow_log_vpc_ids = ["vpc-1", "vpc-2"]
  }

  assert {
    condition     = length(aws_flow_log.this) == 2 && length(aws_s3_bucket_policy.flow_logs) == 1
    error_message = "one flow log per VPC, and the bucket lets them write"
  }
  assert {
    condition     = startswith(aws_flow_log.this["vpc-1"].log_format, "$${version} $${account-id} ") && strcontains(aws_flow_log.this["vpc-1"].log_format, " $${start} ")
    error_message = "the format is a list of AWS field names, with the start that floe needs"
  }
  assert {
    condition     = alltrue([for s in data.aws_iam_policy_document.flow_logs_bucket[0].statement : length(s.condition) == 2])
    error_message = "only this account may write to the bucket"
  }
}

run "a_flow_log_needs_the_bucket_floe_creates" {
  command = plan

  variables {
    flow_log_vpc_ids = ["vpc-1"]
    source_bucket    = "existing-logs"
    source_events    = "eventbridge"
  }

  expect_failures = [var.flow_log_vpc_ids]
}

run "a_flow_log_is_not_for_cloudtrail" {
  command = plan

  variables {
    log_source       = "cloudtrail"
    flow_log_vpc_ids = ["vpc-1"]
  }

  expect_failures = [var.flow_log_vpc_ids]
}
