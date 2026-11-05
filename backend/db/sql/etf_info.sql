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
-- 后台合并调度：ReplacingMergeTree 的去重是异步的。新写入的小 part 默认
-- 不满足 SimpleMergeSelector 的评分门槛（sum_size/max_size < 2.0），会长期
-- 与旧 part 并存，导致物理重复行持续累积。此设置让超过 60 秒的 part 强制
-- 参与合并，使物理行尽快收敛到业务键唯一。
-- 注：合并会物理删除被取代的旧版本行，因此依赖 `_version` 截止点冻结
-- 历史视图（qv_* / *_v）的数据集必须保证冻结视图可由当前基表重算得到。
SETTINGS index_granularity = 8192,
    min_age_to_force_merge_seconds = 60;
