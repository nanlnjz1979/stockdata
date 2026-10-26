-- ETF 日线（不复权）。
--
-- 口径：
-- - 价格、成交额：新浪原始值（元）；
-- - volume：新浪已是「份」，与 stock_daily 的股数口径对齐，避免下游把两者
--   混用时量级差 100 倍；
-- - amplitude / pct_change 为百分数（如 1.25 表示 1.25%），新浪侧按前收盘推算；
-- - 2026-10-24 起去掉 change（涨跌额）与 turnover（换手率）：主数据源改为
--   新浪，新浪不提供这两列，下游也不消费。旧库执行
--   ALTER TABLE etf_daily DROP COLUMN change, DROP COLUMN turnover。
--
-- 与 stock_daily 分表：ETF 没有复权因子、没有财务数据，且不能混进个股的
-- 涨跌家数 / 增量任务 / 巡检口径。

CREATE TABLE IF NOT EXISTS default.etf_daily
(
    `code` String,
    `date` Date,
    `open` Float64,
    `close` Float64,
    `high` Float64,
    `low` Float64,
    `volume` Int64 CODEC(Delta, ZSTD),
    `amount` Float64 CODEC(ZSTD),
    `amplitude` Float64,
    `pct_change` Float64,
    `_version` UInt64 DEFAULT toUnixTimestamp64Nano(now64()) + rowNumberInAllBlocks()
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(date)
ORDER BY (code, date)
TTL date + INTERVAL 10 YEAR
SETTINGS index_granularity = 8192;
