data "archive_file" "dashboard_api_zip" {
  type             = "zip"
  source_dir       = "${path.module}/../lambdas/dashboard_api"
  output_path      = "${path.module}/../builds/dashboard_api.zip"
  output_file_mode = "0666"
}

resource "aws_cloudwatch_log_group" "dashboard_api_logs" {
  name              = "/aws/lambda/${var.project_name}-dashboard-api"
  retention_in_days = 7
}

resource "aws_iam_role" "dashboard_api_role" {
  name = "${var.project_name}-dashboard-api-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Principal = { Service = "lambda.amazonaws.com" }
        Action    = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_role_policy" "dashboard_api_policy" {
  name = "${var.project_name}-dashboard-api-policy"
  role = aws_iam_role.dashboard_api_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "${aws_cloudwatch_log_group.dashboard_api_logs.arn}:*"
      },
      {
        Effect = "Allow"
        Action = [
          "dynamodb:Scan",
          "dynamodb:GetItem",
          "dynamodb:PutItem",
          "dynamodb:UpdateItem",
          "dynamodb:DeleteItem",
          "dynamodb:BatchWriteItem"
        ]
        Resource = [
          aws_dynamodb_table.inventory.arn,
          aws_dynamodb_table.orders.arn,
          aws_dynamodb_table.event_traces.arn
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "sqs:SendMessage",
          "sqs:GetQueueAttributes"
        ]
        Resource = [
          aws_sqs_queue.orders_queue.arn,
          aws_sqs_queue.clickstream_queue.arn
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "sqs:GetQueueAttributes",
          "sqs:ReceiveMessage",
          "sqs:DeleteMessage"
        ]
        Resource = aws_sqs_queue.orders_dlq.arn
      },
      {
        Effect   = "Allow"
        Action   = ["cloudwatch:GetMetricData"]
        Resource = "*"
      },
      {
        Effect = "Allow"
        Action = [
          "s3:ListBucket",
          "s3:GetBucketLocation"
        ]
        Resource = aws_s3_bucket.datalake.arn
      },
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:AbortMultipartUpload",
          "s3:ListMultipartUploadParts"
        ]
        Resource = "${aws_s3_bucket.datalake.arn}/*"
      },
      {
        Effect = "Allow"
        Action = [
          "athena:StartQueryExecution",
          "athena:GetQueryExecution",
          "athena:GetQueryResults"
        ]
        Resource = aws_athena_workgroup.flashstream.arn
      },
      {
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetTable",
          "glue:GetPartitions"
        ]
        Resource = [
          "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
          "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:database/${aws_glue_catalog_database.analytics.name}",
          "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${aws_glue_catalog_database.analytics.name}/*"
        ]
      }
    ]
  })
}

resource "aws_lambda_function" "dashboard_api" {
  function_name    = "${var.project_name}-dashboard-api"
  role             = aws_iam_role.dashboard_api_role.arn
  handler          = "handler.lambda_handler"
  runtime          = "python3.12"
  architectures    = ["arm64"]
  filename         = data.archive_file.dashboard_api_zip.output_path
  source_code_hash = data.archive_file.dashboard_api_zip.output_base64sha256
  timeout          = 25
  memory_size      = 256

  environment {
    variables = {
      INVENTORY_TABLE       = aws_dynamodb_table.inventory.name
      ORDERS_TABLE          = aws_dynamodb_table.orders.name
      TRACES_TABLE          = aws_dynamodb_table.event_traces.name
      ORDERS_QUEUE_URL      = aws_sqs_queue.orders_queue.id
      ORDERS_DLQ_URL        = aws_sqs_queue.orders_dlq.id
      CLICKSTREAM_QUEUE_URL = aws_sqs_queue.clickstream_queue.id
      DATALAKE_BUCKET       = aws_s3_bucket.datalake.bucket
      ATHENA_DATABASE       = aws_glue_catalog_database.analytics.name
      ATHENA_WORKGROUP      = aws_athena_workgroup.flashstream.name
      ORDER_LAMBDA_NAME     = aws_lambda_function.order_processor.function_name
      ARCHIVER_LAMBDA_NAME  = aws_lambda_function.clickstream_archiver.function_name
      ADMIN_PASSCODE        = var.admin_passcode
    }
  }

  depends_on = [aws_cloudwatch_log_group.dashboard_api_logs]
}

# Least-privilege IAM Role allowing API Gateway to push directly into SQS (zero-Lambda ingestion)
resource "aws_iam_role" "apigw_sqs_role" {
  name = "${var.project_name}-apigw-sqs-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Principal = { Service = "apigateway.amazonaws.com" }
        Action    = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_role_policy" "apigw_sqs_policy" {
  name = "${var.project_name}-apigw-sqs-policy"
  role = aws_iam_role.apigw_sqs_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = ["sqs:SendMessage"]
        Resource = [
          aws_sqs_queue.orders_queue.arn,
          aws_sqs_queue.clickstream_queue.arn
        ]
      }
    ]
  })
}

# HTTP API Gateway (Front Door)
resource "aws_apigatewayv2_api" "flashstream" {
  name          = "${var.project_name}-http-api"
  protocol_type = "HTTP"

  cors_configuration {
    allow_origins = ["*"]
    allow_methods = ["GET", "POST", "OPTIONS"]
    allow_headers = ["content-type", "x-admin-passcode"]
    max_age       = 3600
  }
}

resource "aws_apigatewayv2_integration" "dashboard_api" {
  api_id                 = aws_apigatewayv2_api.flashstream.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.dashboard_api.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_integration" "orders_sqs" {
  api_id                 = aws_apigatewayv2_api.flashstream.id
  integration_type       = "AWS_PROXY"
  integration_subtype    = "SQS-SendMessage"
  credentials_arn        = aws_iam_role.apigw_sqs_role.arn
  payload_format_version = "1.0"

  request_parameters = {
    QueueUrl    = aws_sqs_queue.orders_queue.id
    MessageBody = "$request.body"
  }
}

resource "aws_apigatewayv2_integration" "clickstream_sqs" {
  api_id                 = aws_apigatewayv2_api.flashstream.id
  integration_type       = "AWS_PROXY"
  integration_subtype    = "SQS-SendMessage"
  credentials_arn        = aws_iam_role.apigw_sqs_role.arn
  payload_format_version = "1.0"

  request_parameters = {
    QueueUrl    = aws_sqs_queue.clickstream_queue.id
    MessageBody = "$request.body"
  }
}

locals {
  api_routes = {
    "GET /dashboard/state"  = aws_apigatewayv2_integration.dashboard_api.id
    "POST /analytics/query" = aws_apigatewayv2_integration.dashboard_api.id
    "GET /admin/dlq"        = aws_apigatewayv2_integration.dashboard_api.id
    "POST /admin/simulate"  = aws_apigatewayv2_integration.dashboard_api.id
    "POST /admin/reset"     = aws_apigatewayv2_integration.dashboard_api.id
    "POST /orders"          = aws_apigatewayv2_integration.orders_sqs.id
    "POST /events"          = aws_apigatewayv2_integration.clickstream_sqs.id
  }
}

resource "aws_apigatewayv2_route" "routes" {
  for_each  = local.api_routes
  api_id    = aws_apigatewayv2_api.flashstream.id
  route_key = each.key
  target    = "integrations/${each.value}"
}

resource "aws_apigatewayv2_stage" "default" {
  api_id      = aws_apigatewayv2_api.flashstream.id
  name        = "$default"
  auto_deploy = true

  default_route_settings {
    throttling_burst_limit = 500
    throttling_rate_limit  = 200
  }
}

resource "aws_lambda_permission" "allow_apigw" {
  statement_id  = "AllowExecutionFromAPIGateway"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.dashboard_api.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.flashstream.execution_arn}/*/*"
}
