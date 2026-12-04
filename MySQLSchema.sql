CREATE DATABASE IF NOT EXISTS sync_lab;
USE sync_lab;

-- 1. Legacy "Broken" Table: No UNIQUE constraint on order_id, allows duplicates & stale overwrites
CREATE TABLE orders_broken (
    id INT AUTO_INCREMENT PRIMARY KEY,
    order_id VARCHAR(32) NOT NULL,
    status VARCHAR(32) NOT NULL,
    amount DECIMAL(10,2) NOT NULL,
    source_updated_at DATETIME NOT NULL,
    synced_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. "Fixed" Table: Natural UNIQUE key on order_id for idempotent upserts
CREATE TABLE orders_fixed (
    id INT AUTO_INCREMENT PRIMARY KEY,
    order_id VARCHAR(32) NOT NULL UNIQUE,
    status VARCHAR(32) NOT NULL,
    amount DECIMAL(10,2) NOT NULL,
    source_updated_at DATETIME NOT NULL,
    synced_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- 3. Watermark & Audit Log Table
CREATE TABLE sync_watermarks (
    pipeline_name VARCHAR(64) PRIMARY KEY,
    last_cursor VARCHAR(128) NULL,
    last_source_updated_at DATETIME NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

INSERT INTO sync_watermarks (pipeline_name, last_cursor, last_source_updated_at)
VALUES ('orders_fixed', NULL, '2026-12-04 09:00:00');