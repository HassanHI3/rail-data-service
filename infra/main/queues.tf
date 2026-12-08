# Ingestor -> SQS -> processor Lambda. Each message is a gzipped batch of
# Darwin messages (see src/rail_data/batching.py).
#
# FIFO with a single message group keeps Darwin's order all the way to
# DynamoDB, so an older update can never overwrite a newer one. Because
# messages are batched, FIFO's lower throughput is nowhere near a limit.

resource "aws_sqs_queue" "ingest_dlq" {
  name                      = "${local.prefix}-ingest-dlq.fifo"
  fifo_queue                = true
  message_retention_seconds = 1209600 # 14 days to look at what failed
  sqs_managed_sse_enabled   = true
}

resource "aws_sqs_queue" "ingest" {
  name                        = "${local.prefix}-ingest.fifo"
  fifo_queue                  = true
  content_based_deduplication = false # the ingestor sends its own dedup ids
  visibility_timeout_seconds  = 360   # 6x the Lambda timeout
  message_retention_seconds   = 345600
  receive_wait_time_seconds   = 20
  sqs_managed_sse_enabled     = true

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.ingest_dlq.arn
    maxReceiveCount     = 5
  })
}

resource "aws_sqs_queue_redrive_allow_policy" "ingest_dlq" {
  queue_url = aws_sqs_queue.ingest_dlq.id
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.ingest.arn]
  })
}
