# Query the history in S3 with SQL. Tables use partition projection, so
# there's no Glue crawler to run (or pay for): new days just appear.

resource "aws_glue_catalog_database" "rail" {
  name = replace("${local.prefix}_rail", "-", "_")
}

resource "aws_glue_catalog_table" "history" {
  name          = "history"
  database_name = aws_glue_catalog_database.rail.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "classification"              = "json"
    "compressionType"             = "gzip"
    "projection.enabled"          = "true"
    "projection.dt.type"          = "date"
    "projection.dt.format"        = "yyyy-MM-dd"
    "projection.dt.range"         = "2026-01-01,NOW"
    "projection.dt.interval"      = "1"
    "projection.dt.interval.unit" = "DAYS"
    "storage.location.template"   = "s3://${aws_s3_bucket.archive.bucket}/history/dt=$${dt}/"
  }

  partition_keys {
    name = "dt"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.archive.bucket}/history/"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
      parameters            = { "ignore.malformed.json" = "true" }
    }

    columns {
      name = "received_at"
      type = "string"
    }
    columns {
      name = "kafka_partition"
      type = "int"
    }
    columns {
      name = "kafka_offset"
      type = "bigint"
    }
    columns {
      name = "message_ts"
      type = "string"
    }
    columns {
      name = "types"
      type = "array<string>"
    }
    columns {
      name = "rids"
      type = "array<string>"
    }
    columns {
      name = "parsed"
      type = "boolean"
    }
    columns {
      name    = "payload"
      type    = "string"
      comment = "Push Port message as JSON text - use json_extract()"
    }
  }
}

resource "aws_glue_catalog_table" "timetable" {
  name          = "timetable"
  database_name = aws_glue_catalog_database.rail.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "classification"              = "json"
    "compressionType"             = "gzip"
    "projection.enabled"          = "true"
    "projection.dt.type"          = "date"
    "projection.dt.format"        = "yyyy-MM-dd"
    "projection.dt.range"         = "2026-01-01,NOW"
    "projection.dt.interval"      = "1"
    "projection.dt.interval.unit" = "DAYS"
    "storage.location.template"   = "s3://${aws_s3_bucket.archive.bucket}/curated/timetable/dt=$${dt}/"
  }

  partition_keys {
    name = "dt"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.archive.bucket}/curated/timetable/"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
      parameters            = { "ignore.malformed.json" = "true" }
    }

    columns {
      name = "rid"
      type = "string"
    }
    columns {
      name = "uid"
      type = "string"
    }
    columns {
      name = "train_id"
      type = "string"
    }
    columns {
      name = "ssd"
      type = "string"
    }
    columns {
      name = "toc"
      type = "string"
    }
    columns {
      name = "category"
      type = "string"
    }
    columns {
      name = "passenger"
      type = "boolean"
    }
    columns {
      name = "cancelled"
      type = "boolean"
    }
    columns {
      name = "locations"
      type = "array<struct<type:string,tpl:string,act:string,plat:string,pta:string,ptd:string,wta:string,wtd:string,wtp:string,cancelled:boolean>>"
    }
  }
}

# Workgroup with a hard per-query scan limit so a bad query can't run up a bill.
resource "aws_athena_workgroup" "rail" {
  name          = local.prefix
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    bytes_scanned_cutoff_per_query     = var.athena_bytes_scanned_cutoff
    publish_cloudwatch_metrics_enabled = false

    result_configuration {
      output_location = "s3://${aws_s3_bucket.archive.bucket}/athena-results/"
    }
  }
}

# Attach this to whatever identity Grafana Cloud uses (see docs/grafana.md).
resource "aws_iam_policy" "grafana_athena" {
  name        = "${local.prefix}-grafana-athena"
  description = "Read-only Athena access to the rail history for dashboards"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults",
          "athena:StopQueryExecution", "athena:GetWorkGroup", "athena:ListWorkGroups",
          "athena:ListDatabases", "athena:ListTableMetadata", "athena:GetTableMetadata",
          "athena:ListDataCatalogs", "athena:GetDataCatalog",
        ]
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:GetPartitions"]
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:ListBucket", "s3:GetBucketLocation"]
        Resource = [aws_s3_bucket.archive.arn, "${aws_s3_bucket.archive.arn}/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:AbortMultipartUpload"]
        Resource = "${aws_s3_bucket.archive.arn}/athena-results/*"
      },
      {
        Effect   = "Allow"
        Action   = ["cloudwatch:GetMetricData", "cloudwatch:ListMetrics", "cloudwatch:GetMetricStatistics"]
        Resource = "*"
      },
    ]
  })
}
