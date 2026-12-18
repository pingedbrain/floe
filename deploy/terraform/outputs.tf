output "logs_bucket" {
  value = aws_s3_bucket.logs.id
}

output "warehouse_bucket" {
  value = aws_s3_bucket.warehouse.id
}

output "queue_url" {
  value = aws_sqs_queue.ingest.id
}

output "dlq_url" {
  value = aws_sqs_queue.dlq.id
}

output "ledger_table" {
  value = aws_dynamodb_table.ledger.name
}

output "glue_database" {
  value = aws_glue_catalog_database.floe.name
}

output "lambda_name" {
  value = aws_lambda_function.ingest.function_name
}

output "log_group" {
  value = aws_cloudwatch_log_group.lambda.name
}

output "trail_name" {
  value = var.create_trail ? aws_cloudtrail.this[0].name : null
}
