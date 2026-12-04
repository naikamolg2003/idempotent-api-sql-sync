from datetime import datetime
from typing import Literal
from fastapi import FastAPI, HTTPException, Query, Response
from pydantic import BaseModel

app = FastAPI(title="Mock Third-Party Orders API")

BASE_ORDERS = [
    {
        "order_id": "ORD-101",
        "status": "CREATED",
        "amount": 1250.00,
        "updated_at": "2026-12-04T09:10:00",
    },
    {
        "order_id": "ORD-102",
        "status": "PAID",
        "amount": 2400.50,
        "updated_at": "2026-12-04T09:15:00",
    },
    {
        "order_id": "ORD-103",
        "status": "SHIPPED",
        "amount": 890.00,
        "updated_at": "2026-12-04T09:20:00",
    },
    {
        "order_id": "ORD-104",
        "status": "CREATED",
        "amount": 3100.00,
        "updated_at": "2026-12-04T09:25:00",
    },
]

# Track simulated 429 attempts per key so retries succeed on attempt #2
rate_limit_hits: dict[str, int] = {}


class OrderItem(BaseModel):
    order_id: str
    status: str
    amount: float
    updated_at: str


class OrdersResponse(BaseModel):
    mode: str
    count: int
    items: list[dict]


def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/orders", response_model=OrdersResponse)
def get_orders(
    response: Response,
    since: str = Query(default="2026-12-04T09:00:00", description="ISO timestamp watermark"),
    mode: Literal["normal", "429", "out_of_order", "partial_fail"] = Query(default="normal"),
) -> dict:
    since_dt = parse_ts(since)

    if mode == "429":
        key = f"429:{since}"
        hits = rate_limit_hits.get(key, 0)
        if hits == 0:
            rate_limit_hits[key] = 1
            response.headers["Retry-After"] = "1"
            raise HTTPException(
                status_code=429,
                detail="Rate limit exceeded on /orders (simulated HTTP 429)",
            )
        # Succeed on retry and reset counter for future tests
        rate_limit_hits[key] = 0
        filtered = [o for o in BASE_ORDERS if parse_ts(o["updated_at"]) > since_dt]
        return {"mode": mode, "count": len(filtered), "items": filtered}

    if mode == "out_of_order":
        # Returns an older timestamp (09:05:00) alongside a newer update (09:30:00)
        stale_and_fresh = [
            {
                "order_id": "ORD-102",
                "status": "STALE_PENDING",
                "amount": 999.00,
                "updated_at": "2026-12-04T09:05:00",
            },
            {
                "order_id": "ORD-104",
                "status": "DELIVERED",
                "amount": 3100.00,
                "updated_at": "2026-12-04T09:30:00",
            },
        ]
        return {"mode": mode, "count": len(stale_and_fresh), "items": stale_and_fresh}

    if mode == "partial_fail":
        # Item #2 has an invalid amount string to trigger a mid-batch parse/DB failure
        bad_batch = [
            {
                "order_id": "ORD-105",
                "status": "CREATED",
                "amount": 1500.00,
                "updated_at": "2026-12-04T09:35:00",
            },
            {
                "order_id": "ORD-106",
                "status": "PAID",
                "amount": "CORRUPT_AMOUNT",
                "updated_at": "2026-12-04T09:40:00",
            },
        ]
        return {"mode": mode, "count": len(bad_batch), "items": bad_batch}

    # mode == "normal"
    filtered = [o for o in BASE_ORDERS if parse_ts(o["updated_at"]) > since_dt]
    filtered.sort(key=lambda x: (parse_ts(x["updated_at"]), x["order_id"]))
    return {"mode": mode, "count": len(filtered), "items": filtered}