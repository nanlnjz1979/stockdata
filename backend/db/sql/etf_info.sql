-- ETF 基础信息（列表快照）。
--
-- 与 stock_info 分开：ETF 不是 A 股个股，混进 stock_info / stock_daily 会污染
-- 涨跌家数、增量任务生成和巡检口径。每日由 stocks/tasks/etf_update.py 用
-- akshare fund_etf_spot_em 刷新一次，ReplacingMergeTree 按 code 去重。

CREATE TABLE IF NOT EXISTS default.etf_info
(
    `code` String,
    `name` String,
    `market` LowCardinality(String),
    `price` Float64,
    `amount` Float64,
    `total_mv` Float64,
    `float_mv` Float64,
    `data_date` Date,
    `update_time` DateTime DEFAULT now(),
    `_version` UInt64 DEFAULT toUnixTimestamp64Nano(now64()) + rowNumberInAllBlocks()
)
ENGINE = ReplacingMergeTree(_version)
ORDER BY code
SETTINGS index_granularity = 8192;
