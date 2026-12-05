import json
import os
import time
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

dynamodb = boto3.client("dynamodb")
events_client = boto3.client("events")

INVENTORY_TABLE = os.environ["INVENTORY_TABLE"]
ORDERS_TABLE = os.environ["ORDERS_TABLE"]
TRACES_TABLE = os.environ["TRACES_TABLE"]
EVENT_BUS_NAME = os.environ["EVENT_BUS_NAME"]


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def write_trace(trace_id: str, order_id: str, sku: str, status: str, detail: str) -> None:
    ttl_epoch = int(time.time()) + 86400  # Auto-expire after 24 hours
    dynamodb.put_item(
        TableName=TRACES_TABLE,
        Item={
            "trace_id": {"S": trace_id},
            "order_id": {"S": order_id},
            "sku": {"S": sku},
            "status": {"S": status},
            "detail": {"S": detail},
            "updated_at": {"S": now_iso()},
            "expires_at": {"N": str(ttl_epoch)},
        },
    )


def publish_event(detail_type: str, detail: dict) -> None:
    events_client.put_events(
        Entries=[
            {
                "Source": "flashstream.orders",
                "DetailType": detail_type,
                "Detail": json.dumps(detail),
                "EventBusName": EVENT_BUS_NAME,
            }
        ]
    )


def trigger_stockout_alert_if_needed(sku: str) -> None:
    """Atomically fires exactly ONE StockDepleted alert when stock hits 0."""
    try:
        dynamodb.update_item(
            TableName=INVENTORY_TABLE,
            Key={"sku": {"S": sku}},
            UpdateExpression="SET stockout_alerted = :t",
            ConditionExpression="stock = :zero AND stockout_alerted = :f",
            ExpressionAttributeValues={
                ":t": {"BOOL": True},
                ":zero": {"N": "0"},
                ":f": {"BOOL": False},
            },
        )
        publish_event(
            "StockDepleted",
            {
                "event_type": "stock_depleted",
                "sku": sku,
                "timestamp": now_iso(),
                "message": f"Flash sale item {sku} has sold out (stock = 0).",
            },
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise


def process_record(record: dict) -> None:
    message_id = record["messageId"]
    body = json.loads(record["body"])

    if body.get("simulate_failure") is True:
        trace_id = str(body.get("trace_id", message_id))
        order_id = str(body.get("order_id", f"POISON-{message_id[:8]}"))
        sku = str(body.get("sku", "UNKNOWN"))
        write_trace(trace_id, order_id, sku, "FAILED_RETRYING", "Simulated poison-pill failure")
        raise RuntimeError("Simulated poison-pill processing error")

    order_id = str(body["order_id"])
    user_id = str(body["user_id"])
    sku = str(body["sku"])
    qty = int(body["qty"])
    trace_id = str(body.get("trace_id", order_id))

    if qty <= 0:
        write_trace(trace_id, order_id, sku, "FAILED_RETRYING", "Invalid quantity <= 0")
        raise ValueError("Quantity must be greater than zero")

    ts = now_iso()

    try:
        # Single ACID transaction: enforce idempotency + atomic stock deduction
        dynamodb.transact_write_items(
            TransactItems=[
                {
                    "Put": {
                        "TableName": ORDERS_TABLE,
                        "Item": {
                            "order_id": {"S": order_id},
                            "trace_id": {"S": trace_id},
                            "user_id": {"S": user_id},
                            "sku": {"S": sku},
                            "qty": {"N": str(qty)},
                            "status": {"S": "CONFIRMED"},
                            "created_at": {"S": ts},
                        },
                        "ConditionExpression": "attribute_not_exists(order_id)",
                    }
                },
                {
                    "Update": {
                        "TableName": INVENTORY_TABLE,
                        "Key": {"sku": {"S": sku}},
                        "UpdateExpression": "SET stock = stock - :qty, sold = sold + :qty",
                        "ConditionExpression": "attribute_exists(sku) AND stock >= :qty",
                        "ExpressionAttributeValues": {":qty": {"N": str(qty)}},
                    }
                },
            ]
        )

        write_trace(trace_id, order_id, sku, "CONFIRMED", f"Atomically deducted {qty} unit(s)")
        publish_event(
            "OrderConfirmed",
            {
                "event_type": "order_confirmed",
                "order_id": order_id,
                "user_id": user_id,
                "sku": sku,
                "qty": qty,
                "timestamp": ts,
            },
        )
        trigger_stockout_alert_if_needed(sku)

    except ClientError as exc:
        if exc.response["Error"]["Code"] != "TransactionCanceledException":
            raise

        reasons = exc.response.get("CancellationReasons", [])

        # Reason 0: OrdersTable condition failed -> duplicate order_id
        if len(reasons) >= 1 and reasons[0].get("Code") == "ConditionalCheckFailed":
            write_trace(trace_id, order_id, sku, "DUPLICATE_IGNORED", "Idempotency guard blocked duplicate")
            return

        # Reason 1: InventoryTable condition failed -> out of stock
        if len(reasons) >= 2 and reasons[1].get("Code") == "ConditionalCheckFailed":
            try:
                dynamodb.put_item(
                    TableName=ORDERS_TABLE,
                    Item={
                        "order_id": {"S": order_id},
                        "trace_id": {"S": trace_id},
                        "user_id": {"S": user_id},
                        "sku": {"S": sku},
                        "qty": {"N": str(qty)},
                        "status": {"S": "REJECTED_OUT_OF_STOCK"},
                        "created_at": {"S": ts},
                    },
                    ConditionExpression="attribute_not_exists(order_id)",
                )
            except ClientError as put_err:
                if put_err.response["Error"]["Code"] != "ConditionalCheckFailedException":
                    raise

            write_trace(trace_id, order_id, sku, "REJECTED_OUT_OF_STOCK", "Insufficient inventory")
            publish_event(
                "OrderRejected",
                {
                    "event_type": "order_rejected",
                    "order_id": order_id,
                    "user_id": user_id,
                    "sku": sku,
                    "qty": qty,
                    "reason": "OUT_OF_STOCK",
                    "timestamp": ts,
                },
            )
            trigger_stockout_alert_if_needed(sku)
            return

        raise


def lambda_handler(event, context):
    batch_item_failures = []

    for record in event.get("Records", []):
        try:
            process_record(record)
        except Exception as exc:
            print(f"ERROR processing message {record['messageId']}: {exc}")
            batch_item_failures.append({"itemIdentifier": record["messageId"]})

    return {"batchItemFailures": batch_item_failures}
