import hmac
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

import boto3

dynamodb = boto3.client("dynamodb")
sqs = boto3.client("sqs")
cloudwatch = boto3.client("cloudwatch")
athena = boto3.client("athena")
s3 = boto3.client("s3")

INVENTORY_TABLE = os.environ["INVENTORY_TABLE"]
ORDERS_TABLE = os.environ["ORDERS_TABLE"]
TRACES_TABLE = os.environ["TRACES_TABLE"]
ORDERS_QUEUE_URL = os.environ["ORDERS_QUEUE_URL"]
ORDERS_DLQ_URL = os.environ["ORDERS_DLQ_URL"]
CLICKSTREAM_QUEUE_URL = os.environ["CLICKSTREAM_QUEUE_URL"]
DATALAKE_BUCKET = os.environ["DATALAKE_BUCKET"]
ATHENA_DATABASE = os.environ["ATHENA_DATABASE"]
ATHENA_WORKGROUP = os.environ["ATHENA_WORKGROUP"]
ORDER_LAMBDA_NAME = os.environ["ORDER_LAMBDA_NAME"]
ARCHIVER_LAMBDA_NAME = os.environ["ARCHIVER_LAMBDA_NAME"]
ADMIN_PASSCODE = os.environ["ADMIN_PASSCODE"]

SEED_PRODUCTS = {
    "SKU-SNEAKER-01": {"name": "AeroPulse Running Sneakers", "price": 4999, "stock": 50},
    "SKU-HEADPHONE-02": {"name": "SonicWave ANC Headphones", "price": 7499, "stock": 30},
    "SKU-WATCH-03": {"name": "ChronoFit Smart Watch", "price": 3999, "stock": 20},
}

ATHENA_PRESETS = {
    "funnel": (
        "SELECT event_type, COUNT(*) AS total_events, COUNT(DISTINCT user_id) AS unique_users "
        "FROM events GROUP BY event_type ORDER BY total_events DESC"
    ),
    "revenue_by_sku": (
        "SELECT sku, "
        "COUNT_IF(event_type = 'page_view') AS views, "
        "COUNT_IF(event_type = 'add_to_cart') AS cart_adds, "
        "COUNT_IF(event_type = 'order_confirmed') AS confirmed_orders, "
        "COUNT_IF(event_type = 'order_rejected') AS stockout_rejects, "
        "ROUND(SUM(revenue), 2) AS revenue_inr "
        "FROM events WHERE sku <> 'UNKNOWN' GROUP BY sku ORDER BY revenue_inr DESC"
    ),
    "recent_events": (
        "SELECT event_timestamp, event_type, user_id, sku, qty, revenue, reason "
        "FROM events ORDER BY event_timestamp DESC LIMIT 25"
    ),
}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def response(status_code: int, body: dict) -> dict:
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body),
    }


def parse_body(event: dict) -> dict:
    raw = event.get("body") or "{}"
    if event.get("isBase64Encoded"):
        import base64
        raw = base64.b64decode(raw).decode("utf-8")
    return json.loads(raw)


def verify_admin(event: dict) -> bool:
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    provided = headers.get("x-admin-passcode", "")
    return bool(provided) and hmac.compare_digest(provided, ADMIN_PASSCODE)


def scan_all(table_name: str, limit_pages: int = 5) -> list:
    items = []
    kwargs = {"TableName": table_name}
    for _ in range(limit_pages):
        res = dynamodb.scan(**kwargs)
        items.extend(res.get("Items", []))
        last_key = res.get("LastEvaluatedKey")
        if not last_key:
            break
        kwargs["ExclusiveStartKey"] = last_key
    return items


def sqs_send_batches(queue_url: str, payloads: list) -> int:
    sent = 0
    for i in range(0, len(payloads), 10):
        chunk = payloads[i : i + 10]
        entries = [
            {"Id": f"m{idx}", "MessageBody": json.dumps(item)}
            for idx, item in enumerate(chunk)
        ]
        res = sqs.send_message_batch(QueueUrl=queue_url, Entries=entries)
        sent += len(res.get("Successful", []))
    return sent


def write_queued_trace(trace_id: str, order_id: str, sku: str, detail: str) -> None:
    ttl_epoch = int(time.time()) + 86400
    dynamodb.put_item(
        TableName=TRACES_TABLE,
        Item={
            "trace_id": {"S": trace_id},
            "order_id": {"S": order_id},
            "sku": {"S": sku},
            "status": {"S": "QUEUED"},
            "detail": {"S": detail},
            "updated_at": {"S": now_iso()},
            "expires_at": {"N": str(ttl_epoch)},
        },
    )


def handle_post_events(event: dict) -> dict:
    body = parse_body(event)
    events = body["events"] if isinstance(body.get("events"), list) else [body]
    normalized = []
    ts = now_iso()

    for ev in events:
        sku = str(ev.get("sku", "SKU-SNEAKER-01"))
        normalized.append(
            {
                "event_id": str(ev.get("event_id") or f"EVT-{uuid.uuid4().hex[:10]}"),
                "event_type": str(ev.get("event_type", "page_view")).lower(),
                "source": "api.clickstream",
                "user_id": str(ev.get("user_id") or f"U{random.randint(1000, 9999)}"),
                "sku": sku,
                "qty": int(ev.get("qty", 1)),
                "price": SEED_PRODUCTS.get(sku, {}).get("price", 0),
                "timestamp": str(ev.get("timestamp") or ts),
            }
        )

    sent = sqs_send_batches(CLICKSTREAM_QUEUE_URL, normalized)
    return response(202, {"status": "BUFFERED", "accepted": sent})


def handle_post_orders(event: dict) -> dict:
    body = parse_body(event)
    order_id = str(body.get("order_id") or f"ORD-{uuid.uuid4().hex[:8].upper()}")
    trace_id = str(body.get("trace_id") or f"TRC-{uuid.uuid4().hex[:8].upper()}")
    user_id = str(body.get("user_id") or f"U{random.randint(1000, 9999)}")
    sku = str(body.get("sku", "SKU-SNEAKER-01"))
    qty = int(body.get("qty", 1))
    simulate_failure = bool(body.get("simulate_failure", False))

    payload = {
        "order_id": order_id,
        "trace_id": trace_id,
        "user_id": user_id,
        "sku": sku,
        "qty": qty,
        "simulate_failure": simulate_failure,
        "timestamp": now_iso(),
    }

    write_queued_trace(trace_id, order_id, sku, "Enqueued via API Gateway -> SQS")
    sqs.send_message(QueueUrl=ORDERS_QUEUE_URL, MessageBody=json.dumps(payload))

    return response(
        202,
        {
            "status": "QUEUED",
            "order_id": order_id,
            "trace_id": trace_id,
            "sku": sku,
            "qty": qty,
        },
    )


def get_queue_stats(queue_url: str) -> dict:
    res = sqs.get_queue_attributes(
        QueueUrl=queue_url,
        AttributeNames=[
            "ApproximateNumberOfMessages",
            "ApproximateNumberOfMessagesNotVisible",
        ],
    )
    attrs = res.get("Attributes", {})
    return {
        "visible": int(attrs.get("ApproximateNumberOfMessages", 0)),
        "in_flight": int(attrs.get("ApproximateNumberOfMessagesNotVisible", 0)),
    }


def get_lambda_metrics() -> dict:
    end = datetime.now(timezone.utc)
    start = end - timedelta(minutes=15)
    try:
        res = cloudwatch.get_metric_data(
            MetricDataQueries=[
                {
                    "Id": "ord_inv",
                    "MetricStat": {
                        "Metric": {
                            "Namespace": "AWS/Lambda",
                            "MetricName": "Invocations",
                            "Dimensions": [{"Name": "FunctionName", "Value": ORDER_LAMBDA_NAME}],
                        },
                        "Period": 60,
                        "Stat": "Sum",
                    },
                },
                {
                    "Id": "ord_err",
                    "MetricStat": {
                        "Metric": {
                            "Namespace": "AWS/Lambda",
                            "MetricName": "Errors",
                            "Dimensions": [{"Name": "FunctionName", "Value": ORDER_LAMBDA_NAME}],
                        },
                        "Period": 60,
                        "Stat": "Sum",
                    },
                },
                {
                    "Id": "ord_dur",
                    "MetricStat": {
                        "Metric": {
                            "Namespace": "AWS/Lambda",
                            "MetricName": "Duration",
                            "Dimensions": [{"Name": "FunctionName", "Value": ORDER_LAMBDA_NAME}],
                        },
                        "Period": 60,
                        "Stat": "Average",
                    },
                },
                {
                    "Id": "arc_inv",
                    "MetricStat": {
                        "Metric": {
                            "Namespace": "AWS/Lambda",
                            "MetricName": "Invocations",
                            "Dimensions": [{"Name": "FunctionName", "Value": ARCHIVER_LAMBDA_NAME}],
                        },
                        "Period": 60,
                        "Stat": "Sum",
                    },
                },
            ],
            StartTime=start,
            EndTime=end,
        )
        by_id = {m["Id"]: m.get("Values", []) for m in res.get("MetricDataResults", [])}
        dur_vals = by_id.get("ord_dur", [])
        return {
            "window_minutes": 15,
            "order_invocations": int(sum(by_id.get("ord_inv", []))),
            "order_errors": int(sum(by_id.get("ord_err", []))),
            "order_avg_duration_ms": round(sum(dur_vals) / len(dur_vals), 1) if dur_vals else 0.0,
            "archiver_invocations": int(sum(by_id.get("arc_inv", []))),
        }
    except Exception as exc:
        print(f"CloudWatch metric warning: {exc}")
        return {
            "window_minutes": 15,
            "order_invocations": 0,
            "order_errors": 0,
            "order_avg_duration_ms": 0.0,
            "archiver_invocations": 0,
        }


def get_datalake_stats() -> dict:
    try:
        res = s3.list_objects_v2(Bucket=DATALAKE_BUCKET, Prefix="events/", MaxKeys=200)
        contents = res.get("Contents", [])
        total_bytes = sum(obj.get("Size", 0) for obj in contents)
        latest = max((obj["LastModified"].isoformat() for obj in contents), default=None)
        return {
            "bucket": DATALAKE_BUCKET,
            "batch_files": len(contents),
            "total_kb": round(total_bytes / 1024.0, 2),
            "last_archived_at": latest,
        }
    except Exception as exc:
        print(f"S3 stats warning: {exc}")
        return {"bucket": DATALAKE_BUCKET, "batch_files": 0, "total_kb": 0.0, "last_archived_at": None}


def handle_dashboard_state() -> dict:
    inv_raw = scan_all(INVENTORY_TABLE)
    price_map = {}
    inventory = []
    for item in inv_raw:
        sku = item["sku"]["S"]
        price = int(item["price"]["N"])
        price_map[sku] = price
        inventory.append(
            {
                "sku": sku,
                "name": item["name"]["S"],
                "price": price,
                "stock": int(item["stock"]["N"]),
                "initial_stock": int(item["initial_stock"]["N"]),
                "sold": int(item["sold"]["N"]),
                "stockout_alerted": bool(item.get("stockout_alerted", {}).get("BOOL", False)),
            }
        )
    inventory.sort(key=lambda x: x["sku"])

    orders_raw = scan_all(ORDERS_TABLE)
    confirmed_orders = 0
    rejected_orders = 0
    total_revenue = 0
    for o in orders_raw:
        status = o.get("status", {}).get("S", "")
        sku = o.get("sku", {}).get("S", "")
        qty = int(o.get("qty", {}).get("N", "0"))
        if status == "CONFIRMED":
            confirmed_orders += 1
            total_revenue += qty * price_map.get(sku, 0)
        elif status == "REJECTED_OUT_OF_STOCK":
            rejected_orders += 1

    traces_raw = scan_all(TRACES_TABLE)
    status_counts = {}
    traces = []
    for t in traces_raw:
        st = t.get("status", {}).get("S", "UNKNOWN")
        status_counts[st] = status_counts.get(st, 0) + 1
        traces.append(
            {
                "trace_id": t["trace_id"]["S"],
                "order_id": t.get("order_id", {}).get("S", ""),
                "sku": t.get("sku", {}).get("S", ""),
                "status": st,
                "detail": t.get("detail", {}).get("S", ""),
                "updated_at": t.get("updated_at", {}).get("S", ""),
            }
        )
    traces.sort(key=lambda x: x["updated_at"], reverse=True)

    return response(
        200,
        {
            "timestamp": now_iso(),
            "inventory": inventory,
            "orders_summary": {
                "total": len(orders_raw),
                "confirmed": confirmed_orders,
                "rejected_out_of_stock": rejected_orders,
                "total_revenue_inr": total_revenue,
            },
            "trace_counts": status_counts,
            "recent_traces": traces[:35],
            "queues": {
                "orders_queue": get_queue_stats(ORDERS_QUEUE_URL),
                "orders_dlq": get_queue_stats(ORDERS_DLQ_URL),
                "clickstream_queue": get_queue_stats(CLICKSTREAM_QUEUE_URL),
            },
            "lambda_metrics": get_lambda_metrics(),
            "datalake": get_datalake_stats(),
        },
    )


def handle_analytics_query(event: dict) -> dict:
    body = parse_body(event)
    preset = str(body.get("preset", "funnel"))
    sql = ATHENA_PRESETS.get(preset)
    if not sql:
        return response(400, {"error": f"Unknown preset '{preset}'. Use: {list(ATHENA_PRESETS.keys())}"})

    start_res = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": ATHENA_DATABASE},
        WorkGroup=ATHENA_WORKGROUP,
    )
    qid = start_res["QueryExecutionId"]

    state = "QUEUED"
    stats = {}
    for _ in range(22):
        time.sleep(0.8)
        exec_res = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = exec_res["Status"]["State"]
        stats = exec_res.get("Statistics", {})
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break

    if state != "SUCCEEDED":
        reason = exec_res.get("Status", {}).get("StateChangeReason", state)
        return response(502, {"query_id": qid, "state": state, "error": reason})

    results = athena.get_query_results(QueryExecutionId=qid, MaxResults=50)
    raw_rows = results.get("ResultSet", {}).get("Rows", [])
    if not raw_rows:
        return response(200, {"preset": preset, "sql": sql, "columns": [], "rows": []})

    columns = [col.get("VarCharValue", "") for col in raw_rows[0].get("Data", [])]
    data_rows = [
        [col.get("VarCharValue", "") for col in r.get("Data", [])]
        for r in raw_rows[1:]
    ]

    return response(
        200,
        {
            "preset": preset,
            "query_id": qid,
            "sql": sql,
            "columns": columns,
            "rows": data_rows,
            "bytes_scanned": stats.get("DataScannedInBytes", 0),
            "execution_time_ms": stats.get("EngineExecutionTimeInMillis", 0),
        },
    )


def handle_admin_dlq(event: dict) -> dict:
    if not verify_admin(event):
        return response(401, {"error": "Invalid or missing X-Admin-Passcode header"})

    res = sqs.receive_message(
        QueueUrl=ORDERS_DLQ_URL,
        MaxNumberOfMessages=10,
        VisibilityTimeout=0,
        WaitTimeSeconds=0,
        AttributeNames=["ApproximateReceiveCount", "SentTimestamp"],
    )
    messages = []
    for m in res.get("Messages", []):
        try:
            parsed_body = json.loads(m["Body"])
        except Exception:
            parsed_body = m["Body"]
        messages.append(
            {
                "message_id": m["MessageId"],
                "body": parsed_body,
                "attributes": m.get("Attributes", {}),
            }
        )
    return response(200, {"count": len(messages), "messages": messages})


def handle_admin_simulate(event: dict) -> dict:
    if not verify_admin(event):
        return response(401, {"error": "Invalid or missing X-Admin-Passcode header"})

    body = parse_body(event)
    mode = str(body.get("mode", "normal")).lower()
    skus = list(SEED_PRODUCTS.keys())
    ts = now_iso()

    click_events = []
    order_events = []

    if mode == "normal":
        for _ in range(12):
            sku = random.choice(skus)
            click_events.append(
                {
                    "event_id": f"EVT-{uuid.uuid4().hex[:8]}",
                    "event_type": random.choice(["page_view", "page_view", "add_to_cart"]),
                    "source": "simulator.normal",
                    "user_id": f"U{random.randint(100, 999)}",
                    "sku": sku,
                    "qty": 1,
                    "price": SEED_PRODUCTS[sku]["price"],
                    "timestamp": ts,
                }
            )
        for _ in range(5):
            sku = random.choice(skus)
            oid = f"ORD-NRM-{uuid.uuid4().hex[:6].upper()}"
            order_events.append(
                {
                    "order_id": oid,
                    "trace_id": f"TRC-{uuid.uuid4().hex[:6].upper()}",
                    "user_id": f"U{random.randint(100, 999)}",
                    "sku": sku,
                    "qty": 1,
                    "timestamp": ts,
                }
            )

    elif mode == "flash_sale":
        for _ in range(45):
            sku = random.choice(skus)
            click_events.append(
                {
                    "event_id": f"EVT-{uuid.uuid4().hex[:8]}",
                    "event_type": random.choice(["page_view", "product_click", "add_to_cart", "add_to_cart"]),
                    "source": "simulator.flash_sale",
                    "user_id": f"U{random.randint(1000, 9999)}",
                    "sku": sku,
                    "qty": 1,
                    "price": SEED_PRODUCTS[sku]["price"],
                    "timestamp": ts,
                }
            )
        for _ in range(65):
            sku = random.choice(skus)
            oid = f"ORD-FLS-{uuid.uuid4().hex[:6].upper()}"
            order_events.append(
                {
                    "order_id": oid,
                    "trace_id": f"TRC-{uuid.uuid4().hex[:6].upper()}",
                    "user_id": f"U{random.randint(1000, 9999)}",
                    "sku": sku,
                    "qty": random.choice([1, 1, 2]),
                    "timestamp": ts,
                }
            )

    elif mode == "poison_pill":
        for _ in range(3):
            oid = f"ORD-OK-{uuid.uuid4().hex[:6].upper()}"
            order_events.append(
                {
                    "order_id": oid,
                    "trace_id": f"TRC-{uuid.uuid4().hex[:6].upper()}",
                    "user_id": f"U{random.randint(100, 999)}",
                    "sku": "SKU-SNEAKER-01",
                    "qty": 1,
                    "timestamp": ts,
                }
            )
        for _ in range(3):
            oid = f"ORD-POISON-{uuid.uuid4().hex[:6].upper()}"
            order_events.append(
                {
                    "order_id": oid,
                    "trace_id": f"TRC-{uuid.uuid4().hex[:6].upper()}",
                    "user_id": "U-CHAOS",
                    "sku": "SKU-WATCH-03",
                    "qty": 1,
                    "simulate_failure": True,
                    "timestamp": ts,
                }
            )

    elif mode == "duplicate_test":
        shared_oid = f"ORD-IDEMP-{uuid.uuid4().hex[:6].upper()}"
        for idx in range(5):
            order_events.append(
                {
                    "order_id": shared_oid,
                    "trace_id": f"TRC-DUP-{idx + 1}-{uuid.uuid4().hex[:4].upper()}",
                    "user_id": "U-RETRY-TEST",
                    "sku": "SKU-HEADPHONE-02",
                    "qty": 1,
                    "timestamp": ts,
                }
            )
    else:
        return response(400, {"error": "Unsupported mode. Use normal, flash_sale, poison_pill, or duplicate_test"})

    clicks_sent = sqs_send_batches(CLICKSTREAM_QUEUE_URL, click_events) if click_events else 0
    orders_sent = sqs_send_batches(ORDERS_QUEUE_URL, order_events) if order_events else 0

    return response(
        202,
        {
            "mode": mode,
            "clickstream_enqueued": clicks_sent,
            "orders_enqueued": orders_sent,
            "timestamp": ts,
        },
    )


def clear_table(table_name: str, key_name: str) -> int:
    items = scan_all(table_name, limit_pages=10)
    deleted = 0
    for i in range(0, len(items), 25):
        chunk = items[i : i + 25]
        requests = [{"DeleteRequest": {"Key": {key_name: item[key_name]}}} for item in chunk]
        dynamodb.batch_write_item(RequestItems={table_name: requests})
        deleted += len(chunk)
    return deleted


def drain_dlq() -> int:
    drained = 0
    for _ in range(5):
        res = sqs.receive_message(
            QueueUrl=ORDERS_DLQ_URL,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
        )
        msgs = res.get("Messages", [])
        if not msgs:
            break
        entries = [{"Id": str(i), "ReceiptHandle": m["ReceiptHandle"]} for i, m in enumerate(msgs)]
        sqs.delete_message_batch(QueueUrl=ORDERS_DLQ_URL, Entries=entries)
        drained += len(msgs)
    return drained


def handle_admin_reset(event: dict) -> dict:
    if not verify_admin(event):
        return response(401, {"error": "Invalid or missing X-Admin-Passcode header"})

    for sku, info in SEED_PRODUCTS.items():
        dynamodb.put_item(
            TableName=INVENTORY_TABLE,
            Item={
                "sku": {"S": sku},
                "name": {"S": info["name"]},
                "price": {"N": str(info["price"])},
                "stock": {"N": str(info["stock"])},
                "initial_stock": {"N": str(info["stock"])},
                "sold": {"N": "0"},
                "stockout_alerted": {"BOOL": False},
            },
        )

    orders_cleared = clear_table(ORDERS_TABLE, "order_id")
    traces_cleared = clear_table(TRACES_TABLE, "trace_id")
    dlq_drained = drain_dlq()

    return response(
        200,
        {
            "status": "RESET_COMPLETE",
            "inventory_restored": len(SEED_PRODUCTS),
            "orders_cleared": orders_cleared,
            "traces_cleared": traces_cleared,
            "dlq_drained": dlq_drained,
        },
    )


def lambda_handler(event, context):
    method = event.get("requestContext", {}).get("http", {}).get("method", "GET")
    path = event.get("rawPath", "/")

    try:
        if method == "GET" and path == "/dashboard/state":
            return handle_dashboard_state()
        if method == "POST" and path == "/events":
            return handle_post_events(event)
        if method == "POST" and path == "/orders":
            return handle_post_orders(event)
        if method == "POST" and path == "/analytics/query":
            return handle_analytics_query(event)
        if method == "GET" and path == "/admin/dlq":
            return handle_admin_dlq(event)
        if method == "POST" and path == "/admin/simulate":
            return handle_admin_simulate(event)
        if method == "POST" and path == "/admin/reset":
            return handle_admin_reset(event)
        return response(404, {"error": f"Route not found: {method} {path}"})
    except Exception as exc:
        print(f"API ERROR {method} {path}: {exc}")
        return response(500, {"error": str(exc)})
