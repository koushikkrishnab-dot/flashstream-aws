output "dashboard_url" {
  value = "http://${aws_s3_bucket_website_configuration.frontend.website_endpoint}"
}

output "api_endpoint" {
  value = aws_apigatewayv2_api.flashstream.api_endpoint
}

output "orders_queue_url" {
  value = aws_sqs_queue.orders_queue.id
}

output "orders_dlq_url" {
  value = aws_sqs_queue.orders_dlq.id
}

output "clickstream_queue_url" {
  value = aws_sqs_queue.clickstream_queue.id
}

output "inventory_table_name" {
  value = aws_dynamodb_table.inventory.name
}

output "orders_table_name" {
  value = aws_dynamodb_table.orders.name
}

output "datalake_bucket_name" {
  value = aws_s3_bucket.datalake.bucket
}

output "athena_database_name" {
  value = aws_glue_catalog_database.analytics.name
}

output "athena_workgroup_name" {
  value = aws_athena_workgroup.flashstream.name
}
