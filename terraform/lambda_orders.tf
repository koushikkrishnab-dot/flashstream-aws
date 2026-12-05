data "archive_file" "order_processor_zip" {
  type             = "zip"
  source_dir       = "${path.module}/../lambdas/order_processor"
  output_path      = "${path.module}/../builds/order_processor.zip"
  output_file_mode = "0666"
}

resource "aws_cloudwatch_log_group" "order_processor_logs" {
  name              = "/aws/lambda/${var.project_name}-order-processor"
  retention_in_days = 7
}

resource "aws_iam_role" "order_processor_role" {
  name = "${var.project_name}-order-processor-role"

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

resource "aws_iam_role_policy" "order_processor_policy" {
  name = "${var.project_name}-order-processor-policy"
  role = aws_iam_role.order_processor_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "${aws_cloudwatch_log_group.order_processor_logs.arn}:*"
      },
      {
        Effect = "Allow"
        Action = [
          "sqs:ReceiveMessage",
          "sqs:DeleteMessage",
          "sqs:GetQueueAttributes"
        ]
        Resource = aws_sqs_queue.orders_queue.arn
      },
      {
        Effect = "Allow"
        Action = [
          "dynamodb:GetItem",
          "dynamodb:PutItem",
          "dynamodb:UpdateItem"
        ]
        Resource = [
          aws_dynamodb_table.inventory.arn,
          aws_dynamodb_table.orders.arn,
          aws_dynamodb_table.event_traces.arn
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["events:PutEvents"]
        Resource = aws_cloudwatch_event_bus.flashstream.arn
      }
    ]
  })
}

resource "aws_lambda_function" "order_processor" {
  function_name    = "${var.project_name}-order-processor"
  role             = aws_iam_role.order_processor_role.arn
  handler          = "handler.lambda_handler"
  runtime          = "python3.12"
  architectures    = ["arm64"]
  filename         = data.archive_file.order_processor_zip.output_path
  source_code_hash = data.archive_file.order_processor_zip.output_base64sha256
  timeout          = 10
  memory_size      = 128

  environment {
    variables = {
      INVENTORY_TABLE = aws_dynamodb_table.inventory.name
      ORDERS_TABLE    = aws_dynamodb_table.orders.name
      TRACES_TABLE    = aws_dynamodb_table.event_traces.name
      EVENT_BUS_NAME  = aws_cloudwatch_event_bus.flashstream.name
    }
  }

  depends_on = [aws_cloudwatch_log_group.order_processor_logs]
}

resource "aws_lambda_event_source_mapping" "orders_sqs_trigger" {
  event_source_arn        = aws_sqs_queue.orders_queue.arn
  function_name           = aws_lambda_function.order_processor.arn
  batch_size              = 10
  function_response_types = ["ReportBatchItemFailures"]

  scaling_config {
    maximum_concurrency = 5
  }
}
