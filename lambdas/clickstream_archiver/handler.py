import json
import os
import uuid
from collections import defaultdict
from datetime import datetime, timezone

import boto3

s3 = boto3.client("s3")
DATALAKE_BUCKET = os.environ["DATALAKE_BUCKET"]

SKU_PRICES = {
    "SKU-SNEAKER-01": 4999.0,
    "SKU-HEADPHONE-02": 7499.0,
    "SKU-WATCH-03": 3999.0,
}


def normalize_event(payload: dict, message_id: str, idx: int = 0) -> dict:
    # Unwrap EventBridge envelope if mirrored from flashstream.orders
    if "detail-type" in payload and isinstance(payload.get("detail"), dict):
        detail = payload["detail"]
        source = str(payload.get("source", "flashstream.orders"))
        event_type = str(detail.get("event_type", payload["detail-type"])).lower()
        ts = str(detail.get("timestamp") or payload.get("time") or datetime.now(timezone.utc).isoformat())
        data = detail
    else:
        source = str(payload.get("source", "api.clickstream"))
        event_type = str(payload.get("event_type", "unknown")).lower()
        ts = str(payload.get("timestamp") or datetime.now(timezone.utc).isoformat())
        data = payload

    sku = str(data.get("sku", "UNKNOWN"))
    qty = int(data.get("qty", 1) or 0)
    price = float(data.get("price", SKU_PRICES.get(sku, 0.0)) or 0.0)
    revenue = round(qty * price, 2) if event_type == "order_confirmed" else 0.0

    return {
        "event_id": str(data.get("event_id") or data.get("trace_id") or f"{message_id}-{idx}"),
        "event_type": event_type,
        "source": source,
        "user_id": str(data.get("user_id", "ANONYMOUS")),
        "sku": sku,
        "order_id": str(data.get("order_id", "")),
        "qty": qty,
        "price": price,
        "revenue": revenue,
        "reason": str(data.get("reason") or data.get("message") or ""),
        "event_timestamp": ts,
    }


def extract_utc_date(iso_ts: str) -> str:
    try:
        parsed = datetime.fromisoformat(iso_ts.replace("Z", "+00:00"))
        return parsed.astimezone(timezone.utc).strftime("%Y-%m-%d")
    except ValueError:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def lambda_handler(event, context):
    partitioned_lines = defaultdict(list)
    batch_item_failures = []

    for record in event.get("Records", []):
        msg_id = record["messageId"]
        try:
            payload = json.loads(record["body"])
            raw_events = payload["events"] if isinstance(payload.get("events"), list) else [payload]
            for idx, item in enumerate(raw_events):
                normalized = normalize_event(item, msg_id, idx)
                dt = extract_utc_date(normalized["event_timestamp"])
                partitioned_lines[dt].append(json.dumps(normalized))
        except Exception as exc:
            print(f"ERROR normalizing message {msg_id}: {exc}")
            batch_item_failures.append({"itemIdentifier": msg_id})

    now_stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    for dt, lines in partitioned_lines.items():
        key = f"events/dt={dt}/batch-{now_stamp}-{uuid.uuid4().hex[:8]}.ndjson"
        body_bytes = ("\n".join(lines) + "\n").encode("utf-8")
        s3.put_object(
            Bucket=DATALAKE_BUCKET,
            Key=key,
            Body=body_bytes,
            ContentType="application/x-ndjson",
        )
        print(f"Archived {len(lines)} event(s) to s3://{DATALAKE_BUCKET}/{key}")

    return {"batchItemFailures": batch_item_failures}
