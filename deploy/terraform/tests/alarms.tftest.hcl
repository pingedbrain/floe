# Nothing may fail in silence: every alarm exists by default and reaches the topic. No AWS.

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
  lambda_zip_path     = "tests/placeholder.bin"
  alarm_sns_topic_arn = "arn:aws:sns:us-east-2:123456789012:my-topic"
}

run "every_alarm_notifies_when_it_starts_and_when_it_ends" {
  command = plan

  assert {
    condition = alltrue([
      for a in concat(
        [
          aws_cloudwatch_metric_alarm.dlq_not_empty,
          aws_cloudwatch_metric_alarm.lambda_errors,
          aws_cloudwatch_metric_alarm.queue_stuck,
          aws_cloudwatch_metric_alarm.schedule_failed,
        ],
        aws_cloudwatch_metric_alarm.no_logs[*],
        values(aws_cloudwatch_metric_alarm.maintenance_failed),
      ) : a.alarm_actions == toset([var.alarm_sns_topic_arn]) && a.ok_actions == toset([var.alarm_sns_topic_arn])
    ])
    error_message = "an alarm does not reach the topic"
  }
  assert {
    condition     = length(aws_cloudwatch_metric_alarm.no_logs) == 1 && join(",", keys(aws_cloudwatch_metric_alarm.maintenance_failed)) == "DDL,DML"
    error_message = "the alarms for no logs, VACUUM (DML) and OPTIMIZE (DDL) are on by default"
  }
}

run "the_failed_files_alarm_outlasts_a_retry" {
  command = plan

  # 5 receives of 6 x (300 + 30) s.
  assert {
    condition     = aws_cloudwatch_metric_alarm.dlq_not_empty.evaluation_periods * 300 > 5 * aws_sqs_queue.ingest.visibility_timeout_seconds && aws_cloudwatch_metric_alarm.dlq_not_empty.datapoints_to_alarm == 1
    error_message = "the alarm would say OK while the daily retry is still failing"
  }
  assert {
    condition     = aws_cloudwatch_metric_alarm.queue_stuck.threshold > 5 * aws_sqs_queue.ingest.visibility_timeout_seconds
    error_message = "one file that fails must not look like a stuck queue"
  }
}

run "the_longest_settings_stay_within_what_cloudwatch_allows" {
  command = plan

  variables {
    lambda_timeout_s = 900
    batch_window_s   = 300
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.dlq_not_empty.evaluation_periods <= 288
    error_message = "an alarm with 5-minute periods looks back one day at most"
  }
}

run "scheduled_statements_do_not_share_the_workgroup_with_people" {
  command = plan

  assert {
    condition = alltrue([
      for s in aws_scheduler_schedule.maintenance : jsondecode(s.target[0].input).WorkGroup == "floe-maintenance-jobs" && s.group_name == "floe-daily"
    ]) && output.athena_workgroup == "floe-maintenance"
    error_message = "a typo in a query by hand would raise the maintenance alarm"
  }
}

run "alarms_that_do_not_apply_can_be_off" {
  command = plan

  variables {
    no_logs_alarm_enabled = false
    maintenance_enabled   = false
  }

  assert {
    condition     = length(aws_cloudwatch_metric_alarm.no_logs) == 0 && length(aws_cloudwatch_metric_alarm.maintenance_failed) == 0
    error_message = "alarms of things that are off must not exist"
  }
}

run "the_trail_covers_one_region_by_default" {
  command = plan

  variables {
    create_trail = true
  }

  assert {
    condition     = !aws_cloudtrail.this[0].is_multi_region_trail && !aws_cloudtrail.this[0].include_global_service_events
    error_message = "an upgrade must not change what the trail records"
  }
}

run "the_trail_can_cover_every_region" {
  command = plan

  variables {
    create_trail       = true
    trail_multi_region = true
  }

  # AWS rejects a trail for all regions without the global services.
  assert {
    condition     = aws_cloudtrail.this[0].is_multi_region_trail && aws_cloudtrail.this[0].include_global_service_events
    error_message = "every region and the global services"
  }
}

run "multi_region_without_a_trail_is_an_error" {
  command = plan

  variables {
    trail_multi_region = true
  }

  expect_failures = [var.trail_multi_region]
}
