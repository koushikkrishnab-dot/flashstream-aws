resource "aws_dynamodb_table" "inventory" {
  name         = "${var.project_name}-inventory"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "sku"

  attribute {
    name = "sku"
    type = "S"
  }
}

resource "aws_dynamodb_table" "orders" {
  name         = "${var.project_name}-orders"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "order_id"

  attribute {
    name = "order_id"
    type = "S"
  }
}

resource "aws_dynamodb_table" "event_traces" {
  name         = "${var.project_name}-event-traces"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "trace_id"

  attribute {
    name = "trace_id"
    type = "S"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }
}

locals {
  seed_products = {
    "SKU-SNEAKER-01" = {
      name  = "AeroPulse Running Sneakers"
      price = "4999"
      stock = "50"
    }
    "SKU-HEADPHONE-02" = {
      name  = "SonicWave ANC Headphones"
      price = "7499"
      stock = "30"
    }
    "SKU-WATCH-03" = {
      name  = "ChronoFit Smart Watch"
      price = "3999"
      stock = "20"
    }
  }
}

resource "aws_dynamodb_table_item" "seed_inventory" {
  for_each   = local.seed_products
  table_name = aws_dynamodb_table.inventory.name
  hash_key   = aws_dynamodb_table.inventory.hash_key

  item = jsonencode({
    sku              = { S = each.key }
    name             = { S = each.value.name }
    price            = { N = each.value.price }
    stock            = { N = each.value.stock }
    initial_stock    = { N = each.value.stock }
    sold             = { N = "0" }
    stockout_alerted = { BOOL = false }
  })

  lifecycle {
    ignore_changes = [item]
  }
}
