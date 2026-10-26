-- ETF 复权因子（前复权 / 后复权）。
--
-- 口径与 fq_factor 对齐：
-- - qfq 列是「不复权价 / 前复权价」，视图里做除法；
-- - hfq 列是「后复权价 / 不复权价」，视图里做乘法。
-- ETF 的复权价来自东财 fund_etf_hist_em(adjust="qfq"/"hfq")，因子由采集侧按
-- 同一交易日的原始收盘价换算，避免下游自己猜。
--
-- 前复权因子会随新的分红除权整体变化，所以刷新时整段重写；后复权因子历史不变。

CREATE TABLE IF NOT EXISTS default.etf_fq_factor
(
    `code` String,
    `date` Date,
    `qfq` Float64,
    `hfq` Float64,
    `_version` UInt64 DEFAULT toUnixTimestamp64Nano(now64()) + rowNumberInAllBlocks()
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(date)
ORDER BY (code, date)
TTL date + INTERVAL 10 YEAR
SETTINGS index_granularity = 8192;
