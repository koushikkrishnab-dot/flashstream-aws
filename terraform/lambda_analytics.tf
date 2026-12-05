data "archive_file" "clickstream_archiver_zip" {
  type             = "zip"
  source_dir       = "${path.module}/../lambdas/clickstream_archiver"
  output_path      = "${path.module}/../builds/clickstream_archiver.zip"
  output_file_mode = "0666"
}

resource "aws_cloudwatch_log_group" "clickstream_archiver_logs" {
  name              = "/aws/lambda/${var.project_name}-clickstream-archiver"
  retention_in_days = 7
}

resource "aws_iam_role" "clickstream_archiver_role" {
  name = "${var.project_name}-clickstream-archiver-role"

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

resource "aws_iam_role_policy" "clickstream_archiver_policy" {
  name = "${var.project_name}-clickstream-archiver-policy"
  role = aws_iam_role.clickstream_archiver_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "${aws_cloudwatch_log_group.clickstream_archiver_logs.arn}:*"
      },
      {
        Effect = "Allow"
        Action = [
          "sqs:ReceiveMessage",
          "sqs:DeleteMessage",
          "sqs:GetQueueAttributes"
        ]
        Resource = aws_sqs_queue.clickstream_queue.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject"]
        Resource = "${aws_s3_bucket.datalake.arn}/events/*"
      }
    ]
  })
}

resource "aws_lambda_function" "clickstream_archiver" {
  function_name    = "${var.project_name}-clickstream-archiver"
  role             = aws_iam_role.clickstream_archiver_role.arn
  handler          = "handler.lambda_handler"
  runtime          = "python3.12"
  architectures    = ["arm64"]
  filename         = data.archive_file.clickstream_archiver_zip.output_path
  source_code_hash = data.archive_file.clickstream_archiver_zip.output_base64sha256
  timeout          = 15
  memory_size      = 128

  environment {
    variables = {
      DATALAKE_BUCKET = aws_s3_bucket.datalake.bucket
    }
  }

  depends_on = [aws_cloudwatch_log_group.clickstream_archiver_logs]
}

resource "aws_lambda_event_source_mapping" "clickstream_sqs_trigger" {
  event_source_arn                   = aws_sqs_queue.clickstream_queue.arn
  function_name                      = aws_lambda_function.clickstream_archiver.arn
  batch_size                         = 100
  maximum_batching_window_in_seconds = 10
  function_response_types            = ["ReportBatchItemFailures"]
}
