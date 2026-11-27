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
-- TTL 曾经写成 10 年，是错的：ETF 行情起点是 2016-11-21，而 TTL 边界
-- = 今天减 10 年 ≈ 2016-11-18，ClickHouse 每天都会把最早的 ETF 分区
-- 当作过期数据合并掉，历史行情被静默删除（2026-11-18 实测本地 CSV
-- 归档里还有 2015-01-05 的数据，库里只剩 2016-11-21）。
-- 与 stock_daily / fq_factor 一样按 40 年保留：ETF 行情没有
-- 「10 年后就没意义」的业务理由，删掉的是不可再生的历史数据。
TTL date + INTERVAL 40 YEAR
-- 后台合并调度：ReplacingMergeTree 的去重是异步的。新写入的小 part 默认
-- 不满足 SimpleMergeSelector 的评分门槛（sum_size/max_size < 2.0），会长期
-- 与旧 part 并存，导致物理重复行持续累积。此设置让超过 60 秒的 part 强制
-- 参与合并，使物理行尽快收敛到业务键唯一。
-- 注：合并会物理删除被取代的旧版本行，因此依赖 `_version` 截止点冻结
-- 历史视图（qv_* / *_v）的数据集必须保证冻结视图可由当前基表重算得到。
SETTINGS index_granularity = 8192,
    min_age_to_force_merge_seconds = 60;
