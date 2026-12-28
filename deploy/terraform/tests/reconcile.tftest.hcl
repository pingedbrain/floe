# The daily check for objects S3 never notified. No AWS: the provider is mocked. `apply` on the mock,
# because the payload and the policies need ids that a plan does not know.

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
  mock_resource "aws_sqs_queue" {
    defaults = {
      id  = "https://sqs.us-east-2.amazonaws.com/123456789012/floe-ingest"
      arn = "arn:aws:sqs:us-east-2:123456789012:floe-ingest"
    }
  }
  mock_resource "aws_dynamodb_table" {
    defaults = {
      arn = "arn:aws:dynamodb:us-east-2:123456789012:table/floe-ledger"
    }
  }
  mock_resource "aws_lambda_function" {
    defaults = {
      arn = "arn:aws:lambda:us-east-2:123456789012:function:floe-ingest"
    }
  }
  mock_resource "aws_iam_role" {
    defaults = {
      arn = "arn:aws:iam::123456789012:role/floe-role"
    }
  }
  mock_resource "aws_s3_bucket" {
    defaults = {
      id  = "floe-bucket"
      arn = "arn:aws:s3:::floe-bucket"
    }
  }
  mock_resource "aws_cloudwatch_event_rule" {
    defaults = {
      arn = "arn:aws:events:us-east-2:123456789012:rule/floe-ingest-source"
    }
  }
}

variables {
  lambda_zip_path = "tests/placeholder.bin"
}

run "on_by_default_and_invokes_the_ingest_lambda" {
  command = apply

  assert {
    condition     = aws_scheduler_schedule.reconcile[0].target[0].arn == aws_lambda_function.ingest.arn
    error_message = "the schedule invokes the ingest Lambda"
  }
  # The field names are the ones crates/floe/src/reconcile.rs accepts; unknown ones are rejected.
  assert {
    condition = jsondecode(aws_scheduler_schedule.reconcile[0].target[0].input) == {
      reconcile = {
        bucket        = "floe-bucket"
        prefix        = "AWSLogs/"
        lookback_days = 2
        queue_url     = "https://sqs.us-east-2.amazonaws.com/123456789012/floe-ingest"
        retry_failed = {
          dlq_arn   = "arn:aws:sqs:us-east-2:123456789012:floe-ingest"
          queue_arn = "arn:aws:sqs:us-east-2:123456789012:floe-ingest"
        }
      }
    }
    error_message = "payload must ask for a reconcile of the source bucket into the ingest queue"
  }
  assert {
    condition     = one([for s in data.aws_iam_policy_document.reconcile[0].statement : s if contains(s.actions, "lambda:InvokeFunction")]).resources == toset([aws_lambda_function.ingest.arn]) && length(data.aws_iam_policy_document.reconcile[0].statement) == 1
    error_message = "the scheduler role may invoke only the ingest Lambda"
  }
  assert {
    condition     = aws_cloudwatch_metric_alarm.lambda_errors.metric_name == "Errors" && aws_cloudwatch_metric_alarm.lambda_errors.dimensions.FunctionName == aws_lambda_function.ingest.function_name
    error_message = "a failed run must raise an alarm"
  }
}

run "least_extra_permissions_on_an_existing_bucket" {
  command = apply

  variables {
    source_bucket = "existing-logs"
    source_events = "eventbridge"
    source_prefix = "org/AWSLogs/"
  }

  assert {
    condition = one([for s in data.aws_iam_policy_document.lambda.statement : s if s.sid == "ListSource"]) != null && alltrue([
      for s in data.aws_iam_policy_document.lambda.statement : s.actions == toset(["s3:ListBucket"]) && s.resources == toset(["arn:aws:s3:::existing-logs"]) && one(s.condition).variable == "s3:prefix" && one(s.condition).values == tolist(["org/AWSLogs/*"])
      if s.sid == "ListSource"
    ])
    error_message = "listing is limited to the source prefix"
  }
  assert {
    condition     = one([for s in data.aws_iam_policy_document.lambda.statement : s.resources if contains(s.actions, "sqs:SendMessage")]) == toset([aws_sqs_queue.ingest.arn])
    error_message = "the Lambda may send only to the ingest queue"
  }
  assert {
    condition     = contains(one([for s in data.aws_iam_policy_document.lambda.statement : s.actions if s.sid == "Ledger"]), "dynamodb:BatchGetItem")
    error_message = "the Lambda must read the ledger in batches"
  }
  assert {
    condition     = jsondecode(output.source_bucket_list_policy_statement).Condition.StringLike["s3:prefix"] == "org/AWSLogs/*"
    error_message = "the owner of a bucket in another account needs the list statement too"
  }
}

run "off_removes_the_schedule_and_the_permissions" {
  command = apply

  variables {
    reconcile_enabled = false
  }

  assert {
    condition     = length(aws_scheduler_schedule.reconcile) == 0 && length(aws_iam_role.reconcile) == 0 && output.source_bucket_list_policy_statement == null
    error_message = "nothing of reconcile may stay when it is off"
  }
  assert {
    condition     = aws_cloudwatch_metric_alarm.lambda_errors.metric_name == "Errors"
    error_message = "an ingest that crashes must raise an alarm without reconcile too"
  }
  assert {
    condition = alltrue([
      for s in data.aws_iam_policy_document.lambda.statement : s.sid != "ListSource" && !contains(s.actions, "sqs:SendMessage") && !contains(s.actions, "sqs:StartMessageMoveTask") && !contains(s.actions, "dynamodb:BatchGetItem")
    ])
    error_message = "no extra permission when reconcile is off"
  }
}

run "maintenance_and_reconcile_are_independent" {
  command = apply

  variables {
    reconcile_enabled   = false
    maintenance_enabled = true
  }

  assert {
    condition     = length(aws_iam_role.scheduler) == 1 && length(aws_scheduler_schedule.maintenance) == 3
    error_message = "maintenance does not depend on reconcile"
  }
}

run "invalid_lookback" {
  command = plan

  variables {
    reconcile_lookback_days = -1
  }

  expect_failures = [var.reconcile_lookback_days]
}

run "the_lambda_writes_only_the_warehouse_prefix" {
  command = apply

  variables {
    source_bucket = null
    source_events = null
    create_trail  = true
  }

  assert {
    condition     = endswith(one(one([for s in data.aws_iam_policy_document.lambda.statement : s.resources if s.sid == "Warehouse"])), "/warehouse/*")
    error_message = "The Lambda may write outside warehouse/."
  }
  assert {
    condition     = length([for s in data.aws_iam_policy_document.lambda.statement : s if contains(s.actions, "s3:PutObject") || contains(s.actions, "s3:DeleteObject")]) == 1
    error_message = "Only the Warehouse statement may write or delete objects."
  }
  assert {
    condition     = aws_cloudtrail.this[0].enable_log_file_validation
    error_message = "The trail that floe creates must sign its files."
  }
}
