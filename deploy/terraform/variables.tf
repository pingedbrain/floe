variable "region" {
  description = "AWS region for every resource."
  type        = string
  default     = "us-east-2"
}

variable "name_prefix" {
  description = "Prefix for every resource name. Keep it so cleanup can be checked by name."
  type        = string
  default     = "floe-"
}

variable "log_source" {
  description = "Which logs this stack ingests: cloudtrail, guardduty (the findings that GuardDuty exports to S3), vpcflow (VPC Flow Logs in plain text), alb (access logs of Application Load Balancers), waf (AWS WAF logs), dns (Route 53 Resolver query logs) or s3access (S3 server access logs). One stack per source: give the second one its own name_prefix and glue_database."
  type        = string
  default     = "cloudtrail"
  validation {
    condition     = contains(["cloudtrail", "guardduty", "vpcflow", "alb", "waf", "dns", "s3access"], var.log_source)
    error_message = "log_source must be cloudtrail, guardduty, vpcflow, alb, waf, dns or s3access."
  }
}

variable "create_guardduty_export" {
  description = "Make GuardDuty export the findings of this region to the bucket that floe creates, with a KMS key for it (GuardDuty asks for one; AWS charges $1 per month). GuardDuty must be on already, and it can export to one bucket only: if it does, use source_bucket."
  type        = bool
  default     = false
  validation {
    condition     = !var.create_guardduty_export || (var.log_source == "guardduty" && var.source_bucket == null)
    error_message = "create_guardduty_export needs log_source = \"guardduty\" and the bucket floe creates: unset source_bucket."
  }
}

variable "flow_log_vpc_ids" {
  description = "VPCs of this region that get a flow log into the bucket that floe creates, with every field that has a column. AWS charges for the logs it delivers. Without it, point floe at a bucket that has flow logs with source_bucket."
  type        = set(string)
  default     = []
  validation {
    condition     = length(var.flow_log_vpc_ids) == 0 || (var.log_source == "vpcflow" && var.source_bucket == null)
    error_message = "flow_log_vpc_ids needs log_source = \"vpcflow\" and the bucket floe creates: unset source_bucket."
  }
}

variable "create_trail" {
  description = "Create a CloudTrail trail (management events, one region unless trail_multi_region) that writes to the logs bucket. Off by default: an account can only hold a limited number of trails. Needs a bucket floe creates (source_bucket = null)."
  type        = bool
  default     = false
  validation {
    condition     = !var.create_trail || var.source_bucket == null
    error_message = "create_trail needs the bucket floe creates: unset source_bucket, or point your own trail at it."
  }
  validation {
    condition     = !var.create_trail || var.log_source == "cloudtrail"
    error_message = "create_trail is for log_source = \"cloudtrail\"."
  }
}

variable "trail_multi_region" {
  description = "Make the trail of create_trail record every region and the global services. Off by default: it brings more files, and AWS charges $2 per 100,000 management events if the account already has a trail. Without it, outside us-east-1 the trail does not get IAM events, most console logins and other events that AWS records there."
  type        = bool
  default     = false
  validation {
    condition     = !var.trail_multi_region || var.create_trail
    error_message = "trail_multi_region is about the trail that floe creates: set create_trail = true too."
  }
}

variable "lambda_zip_path" {
  description = "Path to the cargo-lambda bootstrap zip (arm64, provided.al2023)."
  type        = string
  default     = "../../target/lambda/floe/bootstrap.zip"
  validation {
    condition     = fileexists(var.lambda_zip_path)
    error_message = "No file at lambda_zip_path. Build it (cargo lambda build --release --arm64 -p floe --output-format zip) or download floe-<tag>-lambda-arm64.zip from a release, and set lambda_zip_path to it."
  }
}

variable "lambda_memory_mb" {
  type    = number
  default = 512
}

variable "lambda_timeout_s" {
  description = "One invocation reads, writes and commits a whole SQS batch: room for a 100-object batch plus commit retries."
  type        = number
  default     = 300
}

variable "batch_size" {
  description = "Objects per SQS batch = objects per Iceberg commit. Above 10 needs batch_window_s >= 1 (AWS rule)."
  type        = number
  default     = 100
}

variable "max_concurrency" {
  description = "ESM maximum concurrency (Lambda instances polling the queue = concurrent Iceberg writers). AWS minimum is 2."
  type        = number
  default     = 2
  validation {
    condition     = var.max_concurrency >= 2 && var.max_concurrency <= 1000
    error_message = "maximum_concurrency must be between 2 and 1000."
  }
}

variable "batch_window_s" {
  description = "Seconds that SQS waits to fill a batch: the most it adds to the delay of an event. A longer window means fewer commits, so less cost, if more than one object arrives in it."
  type        = number
  default     = 30
  validation {
    condition     = var.batch_window_s >= 0 && var.batch_window_s <= 300 && floor(var.batch_window_s) == var.batch_window_s
    error_message = "batch_window_s must be a whole number from 0 to 300 (AWS maximum)."
  }
}

variable "merge_objects_below_kb" {
  description = "Objects up to this size (KB, compressed, as in S3) that arrive in the same batch share one Parquet file per event day, instead of one file each. 0 (default) turns it off. It only saves with several small objects per batch; see Cost options in the module README."
  type        = number
  default     = 0
  validation {
    condition     = var.merge_objects_below_kb >= 0 && floor(var.merge_objects_below_kb) == var.merge_objects_below_kb
    error_message = "merge_objects_below_kb must be a whole number of KB, 0 or more."
  }
}

variable "log_retention_days" {
  type    = number
  default = 7
}

variable "purpose_tag" {
  description = "Value of the purpose tag on every resource (cleanup is checked by this tag)."
  type        = string
  default     = "floe"
}

variable "alarm_sns_topic_arn" {
  description = "Optional SNS topic ARN that every floe alarm notifies, when it starts and when it ends. Null = the alarms exist, no action."
  type        = string
  default     = null
}

variable "no_logs_alarm_enabled" {
  description = "Alarm when almost no CloudTrail files arrive for a day. Not created for GuardDuty, where days without findings are normal. Turn it off if that is normal for the source, for example a trail of data events that are rare."
  type        = bool
  default     = true
}

variable "glue_database" {
  description = "Glue database name (underscores, no dashes)."
  type        = string
  default     = "floe"
}

variable "table_name" {
  description = "Iceberg table name the Lambda creates (FLOE_TABLE). Null = the name of log_source."
  type        = string
  default     = null
}

variable "maintenance_enabled" {
  description = "Create the scheduled Athena maintenance (daily retention, VACUUM and OPTIMIZE). On by default: without it the table keeps one small file per object and a copy of its metadata per commit, so storage and query cost keep growing."
  type        = bool
  default     = true
}

variable "snapshot_retention_s" {
  description = "vacuum_max_snapshot_age_seconds: snapshots older than this are expired by VACUUM. Athena default is 5 days. The duplicate check of a retry uses the snapshots from before each OPTIMIZE, so keep it longer than a day, the time between two retries of a failed file."
  type        = number
  default     = 432000
}

variable "retention_schedule" {
  description = "EventBridge Scheduler expression for the retention ALTER TABLE."
  type        = string
  default     = "cron(0 3 * * ? *)"
}

variable "vacuum_schedule" {
  description = "EventBridge Scheduler expression for VACUUM (after the retention job)."
  type        = string
  default     = "cron(30 3 * * ? *)"
}

variable "optimize_schedule" {
  description = "EventBridge Scheduler expression for OPTIMIZE ... REWRITE DATA USING BIN_PACK."
  type        = string
  default     = "cron(0 4 * * ? *)"
}

variable "source_bucket" {
  description = "Existing bucket that receives the logs. Null = floe creates one. floe never changes or destroys an existing bucket; source_events says how its events reach the queue."
  type        = string
  default     = null
}

variable "source_events" {
  description = "How object events reach the queue. Required with source_bucket, must be unset without it. sns: subscribe to source_sns_topic_arn (raw delivery). eventbridge: EventBridge rule on the bucket (same account; enable EventBridge on the bucket first, see README). s3: Terraform owns the bucket's notification configuration and REPLACES every notification on an existing bucket."
  type        = string
  default     = null
  validation {
    condition     = var.source_bucket == null ? var.source_events == null : try(contains(["sns", "eventbridge", "s3"], var.source_events), false)
    error_message = "With source_bucket, set source_events to sns, eventbridge or s3. Without it, leave source_events unset."
  }
}

variable "source_sns_topic_arn" {
  description = "SNS topic that receives the bucket's notifications. Required with source_events = sns, must be unset otherwise."
  type        = string
  default     = null
  validation {
    condition     = (var.source_events == "sns") == (var.source_sns_topic_arn != null)
    error_message = "source_sns_topic_arn is required with source_events = \"sns\" and must be unset otherwise."
  }
}

variable "source_prefix" {
  description = "Key prefix of the log objects: used in the notification filter, the EventBridge pattern and the IAM read policy. Organization trails are AWSLogs/<org-id>/... under the same prefix."
  type        = string
  default     = "AWSLogs/"
}

variable "source_kms_key_arn" {
  description = "KMS key that encrypts the source objects. Null = none. The Lambda role gets kms:Decrypt on this key only. For a key in another account, its key policy must allow the lambda_role_arn output to decrypt."
  type        = string
  default     = null
}

variable "force_destroy" {
  description = "Let terraform destroy delete the logs and warehouse buckets when they hold objects. Off by default: enable it only for throwaway stacks."
  type        = bool
  default     = false
}

variable "backfill_enabled" {
  description = "Create the backfill queue and its event source mapping, for `floe backfill`. Off by default: an idle mapping polls SQS all the time (about 380 empty receives per hour measured, about $0.11 per month at list price beyond the free tier). Turn it off only when the queue is empty: that deletes the queue and any notification still in it."
  type        = bool
  default     = false
}

variable "custom_metrics_enabled" {
  description = "Publish floe's counters as CloudWatch custom metrics (EMF, namespace Floe). Off by default: the same values are always logged as JSON lines. CloudWatch charges $0.30 per metric per month after the first 10; floe emits at least 5, one per metric name and reason, and reconcile_enabled adds 2. The DLQ alarm does not use them."
  type        = bool
  default     = false
}

variable "full_duplicate_check" {
  description = "Compare every new file with every manifest of the table on each commit, as 0.1.0 did. Off by default: its cost grows with the number of commits. Turn it on while the ledger does not know objects that are already in the table: after an upgrade from 0.1.0 while old messages are redriven or old objects are backfilled, or after the ledger table was lost or recreated."
  type        = bool
  default     = false
}

variable "reconcile_enabled" {
  description = "Once a day, look for log objects that S3 never notified (no ledger entry) and queue them, and try the failed ones in the DLQ again. Adds s3:ListBucket on source_prefix, dynamodb:BatchGetItem sqs:SendMessage to the ingest queue and moving messages out of the DLQ for the Lambda. The first run on an existing bucket also ingests the last reconcile_lookback_days from before the install. A bucket in another account must allow the listing (output source_bucket_list_policy_statement), or every run fails."
  type        = bool
  default     = true
}

variable "reconcile_schedule" {
  description = "EventBridge Scheduler expression (UTC) for the reconcile run."
  type        = string
  default     = "cron(0 5 * * ? *)"
}

variable "reconcile_lookback_days" {
  description = "Full UTC days before today that a reconcile run checks, by delivery date. Today is always included. Keep it at least as long as the time between two runs."
  type        = number
  default     = 2
  validation {
    condition     = var.reconcile_lookback_days >= 0 && floor(var.reconcile_lookback_days) == var.reconcile_lookback_days
    error_message = "reconcile_lookback_days must be a whole number, 0 or more."
  }
}
