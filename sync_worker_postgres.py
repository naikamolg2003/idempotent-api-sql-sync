import argparse
import os
import sys
import time
from datetime import datetime
import psycopg
import requests


def get_db_connection(host: str, port: int, user: str, password: str, dbname: str):
    return psycopg.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=dbname,
        autocommit=False,
    )


def fetch_orders_with_retry(
    api_url: str,
    since_iso: str,
    mode: str,
    max_retries: int = 3,
    enable_retry: bool = True,
) -> list[dict]:
    attempt = 0
    while True:
        attempt += 1
        resp = requests.get(
            api_url,
            params={"since": since_iso, "mode": mode},
            timeout=10,
        )
        if resp.status_code == 429 and enable_retry and attempt <= max_retries:
            wait_sec = float(resp.headers.get("Retry-After", "1"))
            print(f"[RETRY] HTTP 429 received on attempt {attempt}; sleeping {wait_sec}s...")
            time.sleep(wait_sec)
            continue

        resp.raise_for_status()
        payload = resp.json()
        return payload.get("items", [])


def to_pg_ts(iso_str: str) -> str:
    dt = datetime.fromisoformat(iso_str)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def prepare_batch_rows(items: list[dict], since_iso: str) -> tuple[list[tuple], str]:
    prepared_rows: list[tuple] = []
    max_ts_str = to_pg_ts(since_iso)

    for item in items:
        order_id = str(item["order_id"]).strip()
        status = str(item["status"]).strip()
        if not order_id or not status:
            raise ValueError(f"Missing required order_id or status in item: {item}")

        amount_val = float(item["amount"])
        ts_str = to_pg_ts(item["updated_at"])
        prepared_rows.append((order_id, status, amount_val, ts_str))
        if ts_str > max_ts_str:
            max_ts_str = ts_str

    return prepared_rows, max_ts_str


def run_broken_sync(conn, items: list[dict], since_iso: str, mode: str) -> None:
    try:
        with conn.cursor() as cur:
            # Broken pattern 1: advances watermark BEFORE rows are safely committed
            next_wm = to_pg_ts(since_iso)
            for item in items:
                ts_str = to_pg_ts(item["updated_at"])
                if ts_str > next_wm:
                    next_wm = ts_str

            cur.execute(
                """
                INSERT INTO sync_watermarks (pipeline_name, last_cursor, last_source_updated_at)
                VALUES ('orders_broken', %s, %s)
                ON CONFLICT (pipeline_name) DO UPDATE SET
                    last_cursor = EXCLUDED.last_cursor,
                    last_source_updated_at = EXCLUDED.last_source_updated_at
                """,
                (mode, next_wm),
            )

            # Broken pattern 2: plain INSERT without unique key or timestamp guard
            for item in items:
                amount_val = float(item["amount"])
                ts_str = to_pg_ts(item["updated_at"])
                cur.execute(
                    """
                    INSERT INTO orders_broken (order_id, status, amount, source_updated_at)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (item["order_id"], item["status"], amount_val, ts_str),
                )
                print(
                    f"[BROKEN][INSERT] order_id={item['order_id']} "
                    f"status={item['status']} amount={amount_val}"
                )

        conn.commit()
        print("[BROKEN] Batch committed (watermark already moved).")
    except Exception as exc:
        conn.rollback()
        print(f"[BROKEN][ERROR] Batch failed mid-way and rolled back: {exc}", file=sys.stderr)
        raise


def run_fixed_sync(conn, items: list[dict], since_iso: str, mode: str) -> None:
    try:
        prepared_rows, max_ts_str = prepare_batch_rows(items, since_iso)
    except Exception as exc:
        print(
            f"[FIXED][PRECHECK_FAILED] Batch rejected before DB write: {exc}",
            file=sys.stderr,
        )
        raise

    upsert_sql = """
        INSERT INTO orders_fixed (order_id, status, amount, source_updated_at)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (order_id) DO UPDATE SET
            status = CASE
                WHEN EXCLUDED.source_updated_at >= orders_fixed.source_updated_at
                THEN EXCLUDED.status
                ELSE orders_fixed.status
            END,
            amount = CASE
                WHEN EXCLUDED.source_updated_at >= orders_fixed.source_updated_at
                THEN EXCLUDED.amount
                ELSE orders_fixed.amount
            END,
            source_updated_at = GREATEST(
                orders_fixed.source_updated_at,
                EXCLUDED.source_updated_at
            )
    """
    try:
        with conn.cursor() as cur:
            for order_id, status, amount_val, ts_str in prepared_rows:
                cur.execute(upsert_sql, (order_id, status, amount_val, ts_str))
                print(
                    f"[FIXED][UPSERT] order_id={order_id} "
                    f"status={status} amount={amount_val} ts={ts_str}"
                )

            cur.execute(
                """
                INSERT INTO sync_watermarks (pipeline_name, last_cursor, last_source_updated_at)
                VALUES ('orders_fixed', %s, %s)
                ON CONFLICT (pipeline_name) DO UPDATE SET
                    last_cursor = EXCLUDED.last_cursor,
                    last_source_updated_at = GREATEST(
                        sync_watermarks.last_source_updated_at,
                        EXCLUDED.last_source_updated_at
                    )
                """,
                (mode, max_ts_str),
            )

        conn.commit()
        print(f"[FIXED] Transaction committed cleanly. Watermark={max_ts_str}")
    except Exception as exc:
        conn.rollback()
        print(
            f"[FIXED][ROLLBACK] Batch aborted; zero partial writes applied: {exc}",
            file=sys.stderr,
        )
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description="Mock REST API -> PostgreSQL Sync Worker")
    parser.add_argument("--strategy", choices=["broken", "fixed"], default="fixed")
    parser.add_argument(
        "--mode",
        choices=["normal", "429", "out_of_order", "partial_fail"],
        default="normal",
    )
    parser.add_argument("--since", default="2026-12-04T09:00:00", help="ISO timestamp filter")
    parser.add_argument("--api-url", default="http://127.0.0.1:8001/orders")
    parser.add_argument("--db-host", default=os.getenv("PGHOST", "127.0.0.1"))
    parser.add_argument("--db-port", type=int, default=int(os.getenv("PGPORT", "5432")))
    parser.add_argument("--db-user", default=os.getenv("PGUSER", "postgres"))
    parser.add_argument("--db-password", default=os.getenv("PGPASSWORD", ""))
    parser.add_argument("--db-name", default=os.getenv("PGDATABASE", "sync_lab"))
    args = parser.parse_args()

    items = fetch_orders_with_retry(
        api_url=args.api_url,
        since_iso=args.since,
        mode=args.mode,
        enable_retry=(args.strategy == "fixed"),
    )
    print(f"Fetched {len(items)} record(s) from {args.api_url} (mode={args.mode})")

    conn = get_db_connection(
        host=args.db_host,
        port=args.db_port,
        user=args.db_user,
        password=args.db_password,
        dbname=args.db_name,
    )
    try:
        if args.strategy == "broken":
            run_broken_sync(conn, items, args.since, args.mode)
        else:
            run_fixed_sync(conn, items, args.since, args.mode)
    finally:
        conn.close()


if __name__ == "__main__":
    main()