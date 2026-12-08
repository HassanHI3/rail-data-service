# --------------------------------------------------------------------------- #
# Archive bucket: full history, kept for good but moved to cheaper tiers.
# --------------------------------------------------------------------------- #

resource "aws_s3_bucket" "archive" {
  bucket = "${local.prefix}-archive-${local.account_id}"

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_public_access_block" "archive" {
  bucket                  = aws_s3_bucket.archive.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "archive" {
  bucket = aws_s3_bucket.archive.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Standard -> Standard-IA after 30 days -> Glacier Instant Retrieval after 90.
# Glacier IR is still readable by Athena straight away (unlike Flexible or
# Deep Archive), so old data stays queryable. Nothing is ever deleted.
resource "aws_s3_bucket_lifecycle_configuration" "archive" {
  bucket = aws_s3_bucket.archive.id

  rule {
    id     = "tier-down"
    status = "Enabled"
    filter {}

    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = 90
      storage_class = "GLACIER_IR"
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 2
    }
  }

  # Athena results are throwaway.
  rule {
    id     = "athena-results"
    status = "Enabled"
    filter {
      prefix = "athena-results/"
    }
    expiration {
      days = 7
    }
  }
}

# --------------------------------------------------------------------------- #
# Firehose: processor -> gzipped JSON lines in S3, partitioned by day.
# --------------------------------------------------------------------------- #

resource "aws_cloudwatch_log_group" "firehose" {
  name              = "/aws/kinesisfirehose/${local.prefix}-history"
  retention_in_days = var.log_retention_days
}

resource "aws_cloudwatch_log_stream" "firehose" {
  name           = "S3Delivery"
  log_group_name = aws_cloudwatch_log_group.firehose.name
}

data "aws_iam_policy_document" "firehose_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["firehose.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "firehose" {
  name               = "${local.prefix}-firehose"
  assume_role_policy = data.aws_iam_policy_document.firehose_assume.json
}

resource "aws_iam_role_policy" "firehose" {
  name = "write-archive"
  role = aws_iam_role.firehose.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:AbortMultipartUpload", "s3:GetBucketLocation", "s3:GetObject",
          "s3:ListBucket", "s3:ListBucketMultipartUploads", "s3:PutObject",
        ]
        Resource = [aws_s3_bucket.archive.arn, "${aws_s3_bucket.archive.arn}/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["logs:PutLogEvents"]
        Resource = "${aws_cloudwatch_log_group.firehose.arn}:*"
      },
    ]
  })
}

resource "aws_kinesis_firehose_delivery_stream" "history" {
  name        = "${local.prefix}-history"
  destination = "extended_s3"

  extended_s3_configuration {
    role_arn   = aws_iam_role.firehose.arn
    bucket_arn = aws_s3_bucket.archive.arn

    # Biggest buffers = fewest, largest files = cheapest to store and query.
    buffering_size     = 128
    buffering_interval = 900
    compression_format = "GZIP"

    prefix              = "history/dt=!{timestamp:yyyy-MM-dd}/"
    error_output_prefix = "history-errors/!{firehose:error-output-type}/dt=!{timestamp:yyyy-MM-dd}/"

    cloudwatch_logging_options {
      enabled         = true
      log_group_name  = aws_cloudwatch_log_group.firehose.name
      log_stream_name = aws_cloudwatch_log_stream.firehose.name
    }
  }
}

# --------------------------------------------------------------------------- #
# DynamoDB: latest state. Single table:
#   SVC#<rid>              / LATEST            one item per train
#   STN#<tiploc>#<date>    / <hh:mm>#<rid>     departure board rows
#   REF#CRS                / <crs>             CRS -> TIPLOCs
# Live items expire via TTL; the history is in S3.
# --------------------------------------------------------------------------- #

resource "aws_dynamodb_table" "rail" {
  name         = "${local.prefix}-rail"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  range_key    = "sk"

  attribute {
    name = "pk"
    type = "S"
  }

  attribute {
    name = "sk"
    type = "S"
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  # Off to save money: everything here can be rebuilt from S3 history.
  point_in_time_recovery {
    enabled = false
  }
}
