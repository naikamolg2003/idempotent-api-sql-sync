# rest-api-sql-sync-lab

A hands-on local lab built with **FastAPI**, **Python**, **MySQL**, and **PostgreSQL** to reproduce common third-party REST API-to-SQL synchronization failure modes, and to verify the defensive database and transaction patterns that prevent silent data drift.

## Overview

REST API integrations rarely fail on the happy path. Data drift typically happens during edge cases:

- **Rate-limit and timeout retries (`HTTP 429` / transient drops):** Replaying batches without unique business-key constraints creates duplicate records.
- **Out-of-order payloads:** Delayed webhooks or API events with older timestamps overwrite newer database state.
- **Mid-batch failures and premature watermarks:** Corrupt payloads or partial failures leave half-committed batches, or skip unprocessed ranges when watermarks advance early.

This repository compares a **naive (`broken`)** sync strategy side by side with a **defensive (`fixed`)** strategy across both **MySQL** and **PostgreSQL**.

---

## Repository Structure

```text
rest-api-sql-sync-lab/
├── mock_api.py                 # FastAPI server simulating /orders with controllable fault modes
├── sync_worker.py              # MySQL sync worker (--strategy broken | fixed)
├── sync_worker_postgres.py     # PostgreSQL sync worker (--strategy broken | fixed)
├── requirements.txt            # Python dependencies
└── README.md                   # Setup, schema DDL, and execution guide
```

---

## Architecture

```text
┌───────────────────────────────────────────────┐
│ Mock REST API (FastAPI)                       │
│ Listens on 127.0.0.1:8001                     │
│ • Base orders dataset                         │
│ • Fault injection (query param mode):         │
│     normal | 429 | out_of_order | partial_fail│
└───────────────────────┬───────────────────────┘
                        │
                        │  HTTP GET /orders?mode=...
                        │  returns JSON or HTTP 429
                        ▼
┌───────────────────────────────────────────────┐
│ Sync Worker (Python)                          │
│ • Retry and timeout handling                  │
│ • Pre-batch validation                        │
│ • Strategy: broken | fixed (--strategy flag)  │
└───────────┬─────────────────────────┬─────────┘
            │                         │
            ▼                         ▼
┌──────────────────────┐ ┌──────────────────────┐
│ MySQL 8.0+ :3306     │ │ PostgreSQL 14+ :5432 │
│ DB: sync_lab         │ │ DB: sync_lab         │
│ • orders_broken      │ │ • orders_broken      │
│ • orders_fixed       │ │ • orders_fixed       │
│   (UNIQUE order_id)  │ │   (UNIQUE order_id)  │
│ • sync_watermarks    │ │ • sync_watermarks    │
└──────────────────────┘ └──────────────────────┘
```

---

## Prerequisites

- **Python 3.11+**
- Local **MySQL 8.0+** (default port `3306`) and/or **PostgreSQL 14+** (default port `5432`)

### 1. Create a Virtual Environment and Install Dependencies

```bash
python -m venv .venv

# Windows
.venv\Scripts\activate

# macOS / Linux
source .venv/bin/activate

pip install -r requirements.txt
```

If creating `requirements.txt` from scratch:

```bash
pip install fastapi uvicorn requests mysql-connector-python "psycopg[binary]"
pip freeze > requirements.txt
```

---

## Database Setup

### 2A. MySQL Schema (`sync_lab`)

Connect to MySQL and run:

```sql
CREATE DATABASE IF NOT EXISTS sync_lab;
USE sync_lab;

CREATE TABLE orders_broken (
    id INT AUTO_INCREMENT PRIMARY KEY,
    order_id VARCHAR(32) NOT NULL,
    status VARCHAR(32) NOT NULL,
    amount DECIMAL(10,2) NOT NULL,
    source_updated_at DATETIME NOT NULL,
    synced_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE orders_fixed (
    id INT AUTO_INCREMENT PRIMARY KEY,
    order_id VARCHAR(32) NOT NULL UNIQUE,
    status VARCHAR(32) NOT NULL,
    amount DECIMAL(10,2) NOT NULL,
    source_updated_at DATETIME NOT NULL,
    synced_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

CREATE TABLE sync_watermarks (
    pipeline_name VARCHAR(64) PRIMARY KEY,
    last_cursor VARCHAR(128) NULL,
    last_source_updated_at DATETIME NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

INSERT INTO sync_watermarks (pipeline_name, last_cursor, last_source_updated_at)
VALUES ('orders_fixed', NULL, '2026-12-04 09:00:00');
```

### 2B. PostgreSQL Schema (`sync_lab`)

First create the `sync_lab` database:

```bash
psql -U postgres -h 127.0.0.1 -p 5432 -d postgres -c "CREATE DATABASE sync_lab;"
```

Then connect to it (`psql -U postgres -h 127.0.0.1 -p 5432 -d sync_lab`) and run:

```sql
CREATE TABLE IF NOT EXISTS orders_broken (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id VARCHAR(32) NOT NULL,
    status VARCHAR(32) NOT NULL,
    amount NUMERIC(10, 2) NOT NULL,
    source_updated_at TIMESTAMP NOT NULL,
    synced_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS orders_fixed (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id VARCHAR(32) NOT NULL UNIQUE,
    status VARCHAR(32) NOT NULL,
    amount NUMERIC(10, 2) NOT NULL,
    source_updated_at TIMESTAMP NOT NULL,
    synced_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS sync_watermarks (
    pipeline_name VARCHAR(64) PRIMARY KEY,
    last_cursor VARCHAR(128) NULL,
    last_source_updated_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO sync_watermarks (pipeline_name, last_cursor, last_source_updated_at)
VALUES ('orders_fixed', NULL, '2026-12-04 09:00:00')
ON CONFLICT (pipeline_name) DO NOTHING;
```

> **Note:** Unlike MySQL, PostgreSQL has no `ON UPDATE CURRENT_TIMESTAMP`. The PostgreSQL upsert must set `synced_at = CURRENT_TIMESTAMP` explicitly in its `DO UPDATE` clause (or use a trigger).

### 2C. Resetting Between Runs (Optional)

The `broken` strategy keeps appending rows, so reset the tables before repeating a scenario:

```sql
TRUNCATE TABLE orders_broken;
TRUNCATE TABLE orders_fixed;
UPDATE sync_watermarks
   SET last_cursor = NULL,
       last_source_updated_at = '2026-12-04 09:00:00'
 WHERE pipeline_name = 'orders_fixed';
```

---

## Running the Lab

### Step 1: Start the Mock Third-Party REST API

In Terminal 1:

```bash
uvicorn mock_api:app --host 127.0.0.1 --port 8001 --reload
```

Supported `/orders` query modes:

- `normal`: Returns sorted baseline orders (`ORD-101` to `ORD-104`).
- `429`: Returns `HTTP 429 Too Many Requests` with `Retry-After: 1` on the first request, then succeeds on retry.
- `out_of_order`: Sends an older timestamp (`2026-12-04T09:05:00`) for `ORD-102` alongside a newer update (`09:30:00`) for `ORD-104`.
- `partial_fail`: Sends `ORD-105` followed by `ORD-106` with `"amount": "CORRUPT_AMOUNT"` to trigger batch validation and rollback behavior.

### Step 2: Run the Sync Worker

In Terminal 2 (with the virtual environment activated).

#### Against MySQL (`sync_worker.py`)

```bash
# Baseline sync
python sync_worker.py --strategy broken --mode normal --db-password YOUR_MYSQL_PASSWORD
python sync_worker.py --strategy fixed  --mode normal --db-password YOUR_MYSQL_PASSWORD

# Simulate HTTP 429 retry
python sync_worker.py --strategy broken --mode 429 --db-password YOUR_MYSQL_PASSWORD
python sync_worker.py --strategy fixed  --mode 429 --db-password YOUR_MYSQL_PASSWORD

# Simulate out-of-order timestamp arrival
python sync_worker.py --strategy broken --mode out_of_order --db-password YOUR_MYSQL_PASSWORD
python sync_worker.py --strategy fixed  --mode out_of_order --db-password YOUR_MYSQL_PASSWORD

# Simulate mid-batch corrupt payload
python sync_worker.py --strategy broken --mode partial_fail --db-password YOUR_MYSQL_PASSWORD
python sync_worker.py --strategy fixed  --mode partial_fail --db-password YOUR_MYSQL_PASSWORD
```

In `fixed` mode the corrupt payload is rejected before any database write.

#### Against PostgreSQL (`sync_worker_postgres.py`)

```bash
python sync_worker_postgres.py --strategy broken --mode normal       --db-password YOUR_PG_PASSWORD
python sync_worker_postgres.py --strategy fixed  --mode normal       --db-password YOUR_PG_PASSWORD
python sync_worker_postgres.py --strategy broken --mode 429          --db-password YOUR_PG_PASSWORD
python sync_worker_postgres.py --strategy fixed  --mode 429          --db-password YOUR_PG_PASSWORD
python sync_worker_postgres.py --strategy broken --mode out_of_order --db-password YOUR_PG_PASSWORD
python sync_worker_postgres.py --strategy fixed  --mode out_of_order --db-password YOUR_PG_PASSWORD
python sync_worker_postgres.py --strategy broken --mode partial_fail --db-password YOUR_PG_PASSWORD
python sync_worker_postgres.py --strategy fixed  --mode partial_fail --db-password YOUR_PG_PASSWORD
```

> **Security note:** Passwords passed on the command line can end up in shell history and process listings. This lab is for local use only; never reuse real credentials.

---

## Read-Only Audit Queries

Use these read-only queries in MySQL or PostgreSQL to verify duplicates, out-of-order regressions, and aggregate reconciliation totals:

```sql
-- 1. Detect duplicate business keys
SELECT order_id, COUNT(*) AS row_count, MIN(synced_at) AS first_seen, MAX(synced_at) AS last_seen
FROM orders_broken
GROUP BY order_id
HAVING COUNT(*) > 1;

-- 2. Detect out-of-order updates (later row has an earlier source_updated_at)
SELECT a.order_id,
       a.id AS earlier_id,
       a.source_updated_at AS newer_ts,
       b.id AS later_id,
       b.source_updated_at AS older_ts
FROM orders_broken a
JOIN orders_broken b
  ON a.order_id = b.order_id
 AND a.id < b.id
WHERE b.source_updated_at < a.source_updated_at;

-- 3. Compare reconciliation totals between broken and fixed tables
SELECT 'broken' AS source, COUNT(*) AS total_rows, COUNT(DISTINCT order_id) AS unique_orders, SUM(amount) AS total_amount
FROM orders_broken
UNION ALL
SELECT 'fixed'  AS source, COUNT(*) AS total_rows, COUNT(DISTINCT order_id) AS unique_orders, SUM(amount) AS total_amount
FROM orders_fixed;
```

---

## Key Defensive Patterns Demonstrated

1. **Idempotent upserts:** Enforcing a `UNIQUE` constraint on `order_id` (`ON DUPLICATE KEY UPDATE` in MySQL, `ON CONFLICT (order_id) DO UPDATE` in PostgreSQL) ensures retries never create duplicate rows.
2. **Timestamp guards:** Comparing `source_updated_at` inside the upsert prevents older delayed payloads from overwriting newer state.
   - PostgreSQL: add `WHERE EXCLUDED.source_updated_at > orders_fixed.source_updated_at` to the `DO UPDATE` clause.
   - MySQL: guard each column with `IF(new.source_updated_at > source_updated_at, new.value, current_value)`. MySQL evaluates `SET` assignments left to right, so assign `source_updated_at` **last**, otherwise later guards compare against the already-updated value.
3. **Pre-batch validation:** Validating and normalizing all API payload fields before starting a database transaction prevents malformed records from mutating database state.
4. **Transactional watermarks:** Updating `sync_watermarks` inside the same transaction as the row upserts guarantees failed batches never advance past unprocessed records.
