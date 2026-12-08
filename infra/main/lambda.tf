# All Lambdas share one zip of src/rail_data. They only need boto3 (already
# in the runtime) and the standard library, so there are no layers to build.

data "archive_file" "lambda" {
  type        = "zip"
  source_dir  = local.src_dir
  output_path = "${path.root}/build/lambda.zip"
  excludes    = ["**/__pycache__/**", "rail_data/ingestor.py"]
}

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

locals {
  lambda_runtime = "python3.12"
  lambda_arch    = ["arm64"] # Graviton: cheaper per GB-second
}

# --------------------------------------------------------------------------- #
# Processor
# --------------------------------------------------------------------------- #

resource "aws_iam_role" "processor" {
  name               = "${local.prefix}-processor"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

resource "aws_iam_role_policy_attachment" "processor_logs" {
  role       = aws_iam_role.processor.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "processor" {
  name = "processor"
  role = aws_iam_role.processor.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"]
        Resource = aws_sqs_queue.ingest.arn
      },
      {
        Effect   = "Allow"
        Action   = ["firehose:PutRecordBatch"]
        Resource = aws_kinesis_firehose_delivery_stream.history.arn
      },
      {
        Effect   = "Allow"
        Action   = ["dynamodb:UpdateItem"]
        Resource = aws_dynamodb_table.rail.arn
      },
      {
        Effect   = "Allow"
        Action   = ["events:PutEvents"]
        Resource = aws_cloudwatch_event_bus.rail.arn
      },
    ]
  })
}

resource "aws_cloudwatch_log_group" "processor" {
  name              = "/aws/lambda/${local.prefix}-processor"
  retention_in_days = var.log_retention_days
}

resource "aws_lambda_function" "processor" {
  function_name    = "${local.prefix}-processor"
  role             = aws_iam_role.processor.arn
  runtime          = local.lambda_runtime
  architectures    = local.lambda_arch
  handler          = "rail_data.processor.handler"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  memory_size      = 512
  timeout          = 60

  environment {
    variables = {
      TABLE_NAME          = aws_dynamodb_table.rail.name
      FIREHOSE_STREAM     = aws_kinesis_firehose_delivery_stream.history.name
      EVENT_BUS           = aws_cloudwatch_event_bus.rail.name
      STATION_INDEX       = tostring(var.station_index_enabled)
      DELAY_EVENT_MINUTES = tostring(var.delay_event_minutes)
      TTL_DAYS            = tostring(var.latest_state_ttl_days)
    }
  }

  depends_on = [aws_cloudwatch_log_group.processor]
}

resource "aws_lambda_event_source_mapping" "processor" {
  event_source_arn        = aws_sqs_queue.ingest.arn
  function_name           = aws_lambda_function.processor.arn
  batch_size              = 5
  function_response_types = ["ReportBatchItemFailures"]
}

# --------------------------------------------------------------------------- #
# Timetable job (daily)
# --------------------------------------------------------------------------- #

resource "aws_iam_role" "timetable" {
  name               = "${local.prefix}-timetable"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

resource "aws_iam_role_policy_attachment" "timetable_logs" {
  role       = aws_iam_role.timetable.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "timetable" {
  name = "timetable"
  role = aws_iam_role.timetable.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["ssm:GetParameter"]
        Resource = aws_ssm_parameter.timetable_source.arn
      },
      {
        Effect = "Allow"
        Action = ["s3:PutObject"]
        Resource = [
          "${aws_s3_bucket.archive.arn}/raw/*",
          "${aws_s3_bucket.archive.arn}/curated/*",
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["dynamodb:BatchWriteItem"]
        Resource = aws_dynamodb_table.rail.arn
      },
    ]
  })
}

resource "aws_cloudwatch_log_group" "timetable" {
  name              = "/aws/lambda/${local.prefix}-timetable"
  retention_in_days = var.log_retention_days
}

resource "aws_lambda_function" "timetable" {
  function_name    = "${local.prefix}-timetable"
  role             = aws_iam_role.timetable.arn
  runtime          = local.lambda_runtime
  architectures    = local.lambda_arch
  handler          = "rail_data.timetable.handler"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  memory_size      = 2048
  timeout          = 900

  ephemeral_storage {
    size = 2048
  }

  environment {
    variables = {
      TIMETABLE_SOURCE_PARAM = aws_ssm_parameter.timetable_source.name
      ARCHIVE_BUCKET         = aws_s3_bucket.archive.bucket
      TABLE_NAME             = aws_dynamodb_table.rail.name
    }
  }

  depends_on = [aws_cloudwatch_log_group.timetable]
}

resource "aws_iam_role" "scheduler" {
  name = "${local.prefix}-scheduler"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "scheduler" {
  name = "invoke-timetable"
  role = aws_iam_role.scheduler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["lambda:InvokeFunction"]
      Resource = aws_lambda_function.timetable.arn
    }]
  })
}

# Darwin publishes the new day's files in the early hours.
resource "aws_scheduler_schedule" "timetable" {
  name                         = "${local.prefix}-timetable-daily"
  schedule_expression          = "cron(30 4 * * ? *)"
  schedule_expression_timezone = "Europe/London"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_lambda_function.timetable.arn
    role_arn = aws_iam_role.scheduler.arn
    retry_policy {
      maximum_retry_attempts = 2
    }
  }
}
