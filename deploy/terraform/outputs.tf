output "logs_bucket" {
  description = "Source bucket: the one floe creates, or the existing source_bucket."
  value       = local.source_bucket_name
}

output "warehouse_bucket" {
  value = aws_s3_bucket.warehouse.id
}

output "queue_url" {
  value = aws_sqs_queue.ingest.id
}

output "backfill_queue_url" {
  description = "Send `floe backfill` here (its --queue-url). Null unless backfill_enabled = true."
  value       = one(aws_sqs_queue.backfill[*].id)
}

output "dlq_url" {
  value = aws_sqs_queue.dlq.id
}

output "dlq_redrive_note" {
  description = "Both ingest and backfill messages fail into this DLQ. Redrive with the command in README.md."
  value       = "aws sqs start-message-move-task --source-arn <dlq-arn> --destination-arn <ingest-or-backfill-queue-arn>  (see deploy/terraform/README.md)"
}

output "ledger_table" {
  value = aws_dynamodb_table.ledger.name
}

output "glue_database" {
  value = aws_glue_catalog_database.floe.name
}

output "athena_workgroup" {
  description = "Athena workgroup with a place for query results. Null unless maintenance_enabled = true."
  value       = one(aws_athena_workgroup.maintenance[*].name)
}

output "lambda_name" {
  value = aws_lambda_function.ingest.function_name
}

output "lambda_role_arn" {
  description = "Principal for the source bucket policy when the bucket is in another account."
  value       = aws_iam_role.lambda.arn
}

output "source_bucket_policy_statement" {
  description = "Paste into the bucket policy of a source bucket owned by another account (not tested across real accounts)."
  value = jsonencode({
    Sid       = "FloeReadCloudTrail"
    Effect    = "Allow"
    Principal = { AWS = aws_iam_role.lambda.arn }
    Action    = ["s3:GetObject"]
    Resource  = "${local.source_bucket_arn}/${var.source_prefix}*"
  })
}

output "source_bucket_list_policy_statement" {
  description = "Second statement for that bucket policy, so reconcile can list the bucket (not tested across real accounts). Null with reconcile_enabled = false."
  value = var.reconcile_enabled ? jsonencode({
    Sid       = "FloeListCloudTrail"
    Effect    = "Allow"
    Principal = { AWS = aws_iam_role.lambda.arn }
    Action    = ["s3:ListBucket"]
    Resource  = local.source_bucket_arn
    Condition = { StringLike = { "s3:prefix" = "${var.source_prefix}*" } }
  }) : null
}

output "log_group" {
  value = aws_cloudwatch_log_group.lambda.name
}

output "trail_name" {
  value = var.create_trail ? aws_cloudtrail.this[0].name : null
}
