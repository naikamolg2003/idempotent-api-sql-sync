
SELECT * FROM sync_watermarks;

-- 1. Detect duplicate business keys
SELECT order_id, COUNT(*) AS row_count, MIN(synced_at) AS first_seen, MAX(synced_at) AS last_seen
FROM orders_broken
GROUP BY order_id
HAVING COUNT(*) > 1;

-- 2. Detect out-of-order / regressed updates (later row has an earlier source timestamp)
SELECT a.order_id, a.id AS earlier_insert_id, a.source_updated_at AS newer_ts,
       b.id AS later_insert_id, b.source_updated_at AS older_ts
FROM orders_broken a
JOIN orders_broken b ON a.order_id = b.order_id AND a.id < b.id
WHERE b.source_updated_at < a.source_updated_at;

-- 3. Compare reconciliation totals between broken and fixed tables
SELECT 'broken' AS source, COUNT(*) AS total_rows, COUNT(DISTINCT order_id) AS unique_orders, SUM(amount) AS total_amount FROM orders_broken
UNION ALL
SELECT 'fixed'  AS source, COUNT(*) AS total_rows, COUNT(DISTINCT order_id) AS unique_orders, SUM(amount) AS total_amount FROM orders_fixed;