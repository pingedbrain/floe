# Plan-time checks for the sources that write to the bucket on their own. No AWS: the provider is mocked.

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
  name_prefix     = "floe-web-"
}

run "load_balancers_can_write" {
  command = plan

  variables {
    log_source = "alb"
  }

  assert {
    condition     = aws_lambda_function.ingest.environment[0].variables["FLOE_SOURCE"] == "alb" && aws_lambda_function.ingest.environment[0].variables["FLOE_TABLE"] == "alb"
    error_message = "the Lambda must read access logs into the alb table"
  }
  assert {
    condition     = one(one(data.aws_iam_policy_document.writer_bucket["alb"].statement).principals).identifiers == toset(["logdelivery.elasticloadbalancing.amazonaws.com"])
    error_message = "the bucket lets load balancers write, and nothing else"
  }
  assert {
    condition     = one(one(one(data.aws_iam_policy_document.writer_bucket["alb"].statement).condition).values) == "arn:aws:elasticloadbalancing:us-east-2:123456789012:loadbalancer/*"
    error_message = "only the load balancers of this account"
  }
  assert {
    condition     = length(aws_cloudwatch_metric_alarm.no_logs) == 0
    error_message = "a load balancer that nobody calls writes nothing"
  }
}

run "web_acls_can_write" {
  command = plan

  variables {
    log_source = "waf"
  }

  assert {
    condition     = aws_s3_bucket.logs[0].bucket == "aws-waf-logs-floe-web-logs-123456789012-us-east-2"
    error_message = "AWS WAF only writes to buckets whose name starts with aws-waf-logs-"
  }
  assert {
    condition     = length(data.aws_iam_policy_document.writer_bucket["waf"].statement) == 2 && length(aws_s3_bucket_policy.writer) == 1
    error_message = "log delivery reads the bucket's ACL and writes"
  }
}

run "dns_query_logs_can_be_written" {
  command = plan

  variables {
    log_source = "dns"
  }

  assert {
    condition     = length(data.aws_iam_policy_document.writer_bucket["dns"].statement) == 2 && length(aws_s3_bucket_policy.writer) == 1
    error_message = "log delivery reads the bucket's ACL and writes"
  }
}

run "buckets_can_log_their_requests" {
  command = plan

  variables {
    log_source = "s3access"
  }

  assert {
    condition     = one(one(data.aws_iam_policy_document.writer_bucket["s3access"].statement).principals).identifiers == toset(["logging.s3.amazonaws.com"])
    error_message = "the bucket lets S3 write its access logs, and nothing else"
  }
  assert {
    condition     = one(one(one(data.aws_iam_policy_document.writer_bucket["s3access"].statement).condition).values) == "123456789012"
    error_message = "only the buckets of this account"
  }
}

run "your_bucket_keeps_its_policy" {
  command = plan

  variables {
    log_source    = "alb"
    source_bucket = "existing-logs"
    source_events = "eventbridge"
  }

  assert {
    condition     = length(aws_s3_bucket_policy.writer) == 0
    error_message = "floe does not touch the policy of a bucket it did not create"
  }
}
