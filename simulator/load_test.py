import argparse
import json
import random
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed

SKUS = ["SKU-SNEAKER-01", "SKU-HEADPHONE-02", "SKU-WATCH-03"]


def post_json(url: str, payload: dict) -> tuple[int, str]:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, resp.read().decode("utf-8")
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode("utf-8", errors="ignore")
    except Exception as exc:
        return 0, str(exc)


def build_workload(base_url: str, orders: int, clicks: int, poison: int) -> list[tuple[str, dict]]:
    tasks = []
    # Batch clickstream events in groups of 10 per HTTP request
    for _ in range(0, clicks, 10):
        batch = []
        for _ in range(min(10, clicks)):
            batch.append(
                {
                    "event_type": random.choice(["page_view", "product_click", "add_to_cart"]),
                    "user_id": f"U{random.randint(1000, 9999)}",
                    "sku": random.choice(SKUS),
                    "qty": 1,
                }
            )
        tasks.append((f"{base_url}/events", {"events": batch}))

    for _ in range(orders):
        tasks.append(
            (
                f"{base_url}/orders",
                {
                    "order_id": f"ORD-SIM-{uuid.uuid4().hex[:8].upper()}",
                    "user_id": f"U{random.randint(1000, 9999)}",
                    "sku": random.choice(SKUS),
                    "qty": random.choice([1, 1, 2]),
                },
            )
        )

    for _ in range(poison):
        tasks.append(
            (
                f"{base_url}/orders",
                {
                    "order_id": f"ORD-POISON-{uuid.uuid4().hex[:6].upper()}",
                    "user_id": "U-POISON",
                    "sku": random.choice(SKUS),
                    "qty": 1,
                    "simulate_failure": True,
                },
            )
        )

    random.shuffle(tasks)
    return tasks


def main():
    parser = argparse.ArgumentParser(description="FlashStream AWS Concurrent Traffic Spike Simulator")
    parser.add_argument("--url", required=True, help="API Gateway base URL (from terraform output -raw api_endpoint)")
    parser.add_argument("--orders", type=int, default=80, help="Number of checkout orders to fire")
    parser.add_argument("--clicks", type=int, default=120, help="Number of clickstream events to fire")
    parser.add_argument("--poison", type=int, default=0, help="Number of poison-pill failing orders to inject")
    parser.add_argument("--workers", type=int, default=25, help="Concurrent worker threads")
    args = parser.parse_args()

    base_url = args.url.rstrip("/")
    tasks = build_workload(base_url, args.orders, args.clicks, args.poison)

    print(f"Launching FlashStream Spike -> {base_url}")
    print(f"Workload: {args.orders} orders, {args.clicks} clickstream events, {args.poison} poison pills ({args.workers} threads)")

    started = time.perf_counter()
    status_counts = {}

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(post_json, url, payload) for url, payload in tasks]
        for fut in as_completed(futures):
            code, _ = fut.result()
            status_counts[code] = status_counts.get(code, 0) + 1

    elapsed = time.perf_counter() - started
    total_reqs = len(tasks)
    rps = total_reqs / elapsed if elapsed > 0 else 0

    print("\n--- Load Test Summary ---")
    print(f"HTTP Requests Sent : {total_reqs}")
    print(f"Elapsed Time       : {elapsed:.2f} s")
    print(f"Throughput         : {rps:.1f} req/s")
    print(f"HTTP Status Codes  : {status_counts}")


if __name__ == "__main__":
    main()
