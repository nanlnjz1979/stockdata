CREATE TABLE IF NOT EXISTS default.stock_index_constituent_snapshots
(
    `index_code` String,
    `index_name` String,
    `snapshot_date` Date,
    `code` String,
    `name` String,
    `captured_at` DateTime64(3, 'Asia/Shanghai'),
    `batch_id` String,
    `snapshot_hash` String
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(snapshot_date)
ORDER BY (index_code, snapshot_date, captured_at, code)
SETTINGS index_granularity = 8192;
