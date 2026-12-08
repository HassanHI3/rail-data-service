output "api_url" {
  value = aws_apigatewayv2_api.rail.api_endpoint
}

output "ecr_repository_url" {
  value = aws_ecr_repository.ingestor.repository_url
}

output "archive_bucket" {
  value = aws_s3_bucket.archive.bucket
}

output "table_name" {
  value = aws_dynamodb_table.rail.name
}

output "event_bus" {
  value = aws_cloudwatch_event_bus.rail.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.rail.name
}

output "glue_database" {
  value = aws_glue_catalog_database.rail.name
}

output "ingest_queue_url" {
  value = aws_sqs_queue.ingest.url
}

output "ssm_parameters" {
  description = "Set these by hand once (see README)"
  value = {
    kafka_username   = aws_ssm_parameter.kafka_username.name
    kafka_password   = aws_ssm_parameter.kafka_password.name
    api_keys         = aws_ssm_parameter.api_keys.name
    timetable_source = aws_ssm_parameter.timetable_source.name
  }
}
