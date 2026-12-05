data "aws_caller_identity" "current" {}

# 1. Dead-Letter Queue for poison-pill or repeatedly failing orders
resource "aws_sqs_queue" "orders_dlq" {
  name                      = "${var.project_name}-orders-dlq"
  message_retention_seconds = 1209600 # 14 days
}

# 2. Primary Flash-Sale Orders Queue (shock absorber)
resource "aws_sqs_queue" "orders_queue" {
  name                       = "${var.project_name}-orders-queue"
  visibility_timeout_seconds = 60
  message_retention_seconds  = 345600 # 4 days

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.orders_dlq.arn
    maxReceiveCount     = 3
  })
}

# 3. Clickstream Analytics Buffer Queue (used in Phase 3)
resource "aws_sqs_queue" "clickstream_queue" {
  name                       = "${var.project_name}-clickstream-queue"
  visibility_timeout_seconds = 60
  message_retention_seconds  = 345600
}

# 4. Custom EventBridge Bus for Domain Events
resource "aws_cloudwatch_event_bus" "flashstream" {
  name = "${var.project_name}-bus"
}

# 5. SNS Topic & Email Subscription for Real-Time Alerts
resource "aws_sns_topic" "alerts" {
  name = "${var.project_name}-alerts"
}

resource "aws_sns_topic_subscription" "email_alert" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

resource "aws_sns_topic_policy" "allow_eventbridge" {
  arn = aws_sns_topic.alerts.arn

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "AllowEventBridgePublish"
        Effect    = "Allow"
        Principal = { Service = "events.amazonaws.com" }
        Action    = "sns:Publish"
        Resource  = aws_sns_topic.alerts.arn
        Condition = {
          StringEquals = {
            "aws:SourceAccount" = data.aws_caller_identity.current.account_id
          }
        }
      }
    ]
  })
}

# EventBridge Rule 1: StockDepleted / OrderFailed -> SNS Email Alert
resource "aws_cloudwatch_event_rule" "alert_rule" {
  name           = "${var.project_name}-stockout-alert-rule"
  event_bus_name = aws_cloudwatch_event_bus.flashstream.name

  event_pattern = jsonencode({
    source      = ["flashstream.orders"]
    detail-type = ["StockDepleted", "OrderFailed"]
  })
}

resource "aws_cloudwatch_event_target" "alert_sns_target" {
  rule           = aws_cloudwatch_event_rule.alert_rule.name
  event_bus_name = aws_cloudwatch_event_bus.flashstream.name
  target_id      = "SendToSNS"
  arn            = aws_sns_topic.alerts.arn
}

# EventBridge Rule 2: Mirror all order outcomes -> clickstream-queue for S3 Data Lake
resource "aws_cloudwatch_event_rule" "analytics_mirror" {
  name           = "${var.project_name}-analytics-mirror-rule"
  event_bus_name = aws_cloudwatch_event_bus.flashstream.name

  event_pattern = jsonencode({
    source = ["flashstream.orders"]
  })
}

resource "aws_cloudwatch_event_target" "analytics_sqs_target" {
  rule           = aws_cloudwatch_event_rule.analytics_mirror.name
  event_bus_name = aws_cloudwatch_event_bus.flashstream.name
  target_id      = "MirrorToClickstreamSQS"
  arn            = aws_sqs_queue.clickstream_queue.arn
}

resource "aws_sqs_queue_policy" "clickstream_allow_eventbridge" {
  queue_url = aws_sqs_queue.clickstream_queue.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "AllowEventBridgeSendMessage"
        Effect    = "Allow"
        Principal = { Service = "events.amazonaws.com" }
        Action    = "sqs:SendMessage"
        Resource  = aws_sqs_queue.clickstream_queue.arn
        Condition = {
          ArnEquals = {
            "aws:SourceArn" = aws_cloudwatch_event_rule.analytics_mirror.arn
          }
        }
      }
    ]
  })
}
