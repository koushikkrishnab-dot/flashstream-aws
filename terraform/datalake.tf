# S3 Data Lake Bucket (Raw partitioned NDJSON events + Athena query results)
resource "aws_s3_bucket" "datalake" {
  bucket        = "${var.project_name}-datalake-${data.aws_caller_identity.current.account_id}"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "datalake" {
  bucket                  = aws_s3_bucket.datalake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  rule {
    id     = "expire-athena-results"
    status = "Enabled"

    filter {
      prefix = "athena-results/"
    }

    expiration {
      days = 1
    }
  }

  rule {
    id     = "expire-old-events"
    status = "Enabled"

    filter {
      prefix = "events/"
    }

    expiration {
      days = 30
    }
  }
}

# Glue Data Catalog Database & Partition-Projected External Table
resource "aws_glue_catalog_database" "analytics" {
  name = "${var.project_name}_analytics"
}

resource "aws_glue_catalog_table" "events" {
  name          = "events"
  database_name = aws_glue_catalog_database.analytics.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                      = "TRUE"
    "projection.enabled"          = "true"
    "projection.dt.type"          = "date"
    "projection.dt.format"        = "yyyy-MM-dd"
    "projection.dt.range"         = "2026-01-01,NOW"
    "projection.dt.interval"      = "1"
    "projection.dt.interval.unit" = "DAYS"
    "storage.location.template"   = "s3://${aws_s3_bucket.datalake.bucket}/events/dt=$${dt}/"
  }

  partition_keys {
    name = "dt"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.datalake.bucket}/events/"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      name                  = "json-serde"
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
      parameters = {
        "ignore.malformed.json" = "true"
      }
    }

    columns {
      name = "event_id"
      type = "string"
    }
    columns {
      name = "event_type"
      type = "string"
    }
    columns {
      name = "source"
      type = "string"
    }
    columns {
      name = "user_id"
      type = "string"
    }
    columns {
      name = "sku"
      type = "string"
    }
    columns {
      name = "order_id"
      type = "string"
    }
    columns {
      name = "qty"
      type = "int"
    }
    columns {
      name = "price"
      type = "double"
    }
    columns {
      name = "revenue"
      type = "double"
    }
    columns {
      name = "reason"
      type = "string"
    }
    columns {
      name = "event_timestamp"
      type = "string"
    }
  }
}

# Athena Workgroup with 100 MB per-query cost guardrail
resource "aws_athena_workgroup" "flashstream" {
  name          = "${var.project_name}-workgroup"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 104857600 # 100 MB cap

    result_configuration {
      output_location = "s3://${aws_s3_bucket.datalake.bucket}/athena-results/"
    }
  }
}

# Saved SQL Queries for Console & Dashboard BI
resource "aws_athena_named_query" "conversion_funnel" {
  name      = "ConversionFunnel"
  workgroup = aws_athena_workgroup.flashstream.id
  database  = aws_glue_catalog_database.analytics.name
  query     = <<-SQL
    SELECT
      event_type,
      COUNT(*) AS total_events,
      COUNT(DISTINCT user_id) AS unique_users
    FROM events
    GROUP BY event_type
    ORDER BY total_events DESC;
  SQL
}

resource "aws_athena_named_query" "revenue_by_sku" {
  name      = "RevenueAndStockoutsBySKU"
  workgroup = aws_athena_workgroup.flashstream.id
  database  = aws_glue_catalog_database.analytics.name
  query     = <<-SQL
    SELECT
      sku,
      COUNT_IF(event_type = 'add_to_cart') AS cart_adds,
      COUNT_IF(event_type = 'order_confirmed') AS confirmed_orders,
      COUNT_IF(event_type = 'order_rejected') AS rejected_stockouts,
      ROUND(SUM(revenue), 2) AS total_revenue_inr
    FROM events
    WHERE sku <> 'UNKNOWN'
    GROUP BY sku
    ORDER BY total_revenue_inr DESC;
  SQL
}
