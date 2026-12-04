import argparse
import os
import sys
import time
from datetime import datetime
import mysql.connector
import requests


def get_db_connection(host: str, port: int, user: str, password: str, database: str):
    return mysql.connector.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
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


def to_mysql_dt(iso_str: str) -> str:
    dt = datetime.fromisoformat(iso_str)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def run_broken_sync(conn, items: list[dict], since_iso: str, mode: str) -> None:
    cursor = conn.cursor()
    try:
        # Broken pattern 1: advances watermark BEFORE rows are safely committed
        next_wm = to_mysql_dt(since_iso)
        for item in items:
            item_dt = datetime.fromisoformat(item["updated_at"])
            if item_dt.strftime("%Y-%m-%d %H:%M:%S") > next_wm:
                next_wm = item_dt.strftime("%Y-%m-%d %H:%M:%S")

        cursor.execute(
            """
            INSERT INTO sync_watermarks (pipeline_name, last_cursor, last_source_updated_at)
            VALUES ('orders_broken', %s, %s)
            ON DUPLICATE KEY UPDATE
                last_cursor = VALUES(last_cursor),
                last_source_updated_at = VALUES(last_source_updated_at)
            """,
            (mode, next_wm),
        )

        # Broken pattern 2: plain INSERT without unique key or timestamp guard,
        # and no rollback protection if a mid-batch item fails conversion.
        for item in items:
            amount_val = float(item["amount"])  # Raises ValueError on 'CORRUPT_AMOUNT'
            cursor.execute(
                """
                INSERT INTO orders_broken (order_id, status, amount, source_updated_at)
                VALUES (%s, %s, %s, %s)
                """,
                (
                    item["order_id"],
                    item["status"],
                    amount_val,
                    to_mysql_dt(item["updated_at"]),
                ),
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
    finally:
        cursor.close()


def prepare_batch_rows(items: list[dict], since_iso: str) -> tuple[list[tuple], str]:
    prepared_rows: list[tuple] = []
    max_dt_str = to_mysql_dt(since_iso)

    for item in items:
        order_id = str(item["order_id"]).strip()
        status = str(item["status"]).strip()
        if not order_id or not status:
            raise ValueError(f"Missing required order_id or status in item: {item}")

        amount_val = float(item["amount"])
        dt_str = to_mysql_dt(item["updated_at"])
        prepared_rows.append((order_id, status, amount_val, dt_str))
        if dt_str > max_dt_str:
            max_dt_str = dt_str

    return prepared_rows, max_dt_str


def run_fixed_sync(conn, items: list[dict], since_iso: str, mode: str) -> None:
    # Validate and normalize the full batch BEFORE opening a DB write transaction
    try:
        prepared_rows, max_dt_str = prepare_batch_rows(items, since_iso)
    except Exception as exc:
        print(
            f"[FIXED][PRECHECK_FAILED] Batch rejected before DB write: {exc}",
            file=sys.stderr,
        )
        raise

    cursor = conn.cursor()
    upsert_sql = """
        INSERT INTO orders_fixed (order_id, status, amount, source_updated_at)
        VALUES (%s, %s, %s, %s) AS new_row
        ON DUPLICATE KEY UPDATE
            status = IF(
                new_row.source_updated_at >= orders_fixed.source_updated_at,
                new_row.status,
                orders_fixed.status
            ),
            amount = IF(
                new_row.source_updated_at >= orders_fixed.source_updated_at,
                new_row.amount,
                orders_fixed.amount
            ),
            source_updated_at = GREATEST(
                orders_fixed.source_updated_at,
                new_row.source_updated_at
            )
    """
    try:
        conn.start_transaction()

        for order_id, status, amount_val, dt_str in prepared_rows:
            cursor.execute(upsert_sql, (order_id, status, amount_val, dt_str))
            print(
                f"[FIXED][UPSERT] order_id={order_id} "
                f"status={status} amount={amount_val} ts={dt_str}"
            )

        # Advance watermark ONLY after all batch items are written inside the same transaction
        cursor.execute(
            """
            INSERT INTO sync_watermarks (pipeline_name, last_cursor, last_source_updated_at)
            VALUES ('orders_fixed', %s, %s)
            ON DUPLICATE KEY UPDATE
                last_cursor = VALUES(last_cursor),
                last_source_updated_at = GREATEST(
                    last_source_updated_at,
                    VALUES(last_source_updated_at)
                )
            """,
            (mode, max_dt_str),
        )

        conn.commit()
        print(f"[FIXED] Transaction committed cleanly. Watermark={max_dt_str}")
    except Exception as exc:
        conn.rollback()
        print(
            f"[FIXED][ROLLBACK] Batch aborted; zero partial writes applied: {exc}",
            file=sys.stderr,
        )
        raise
    finally:
        cursor.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Mock REST API -> MySQL Sync Worker")
    parser.add_argument("--strategy", choices=["broken", "fixed"], default="fixed")
    parser.add_argument(
        "--mode",
        choices=["normal", "429", "out_of_order", "partial_fail"],
        default="normal",
    )
    parser.add_argument("--since", default="2026-12-04T09:00:00", help="ISO timestamp filter")
    parser.add_argument("--api-url", default="http://127.0.0.1:8001/orders")
    parser.add_argument("--db-host", default=os.getenv("MYSQL_HOST", "127.0.0.1"))
    parser.add_argument("--db-port", type=int, default=int(os.getenv("MYSQL_PORT", "3306")))
    parser.add_argument("--db-user", default=os.getenv("MYSQL_USER", "root"))
    parser.add_argument("--db-password", default=os.getenv("MYSQL_PASSWORD", ""))
    parser.add_argument("--db-name", default=os.getenv("MYSQL_DB", "sync_lab"))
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
        database=args.db_name,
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