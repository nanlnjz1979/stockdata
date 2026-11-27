-- ETF 复权因子（前复权 / 后复权）。
--
-- 口径与 fq_factor 对齐：
-- - qfq 列是「不复权价 / 前复权价」，视图里做除法；
-- - hfq 列是「后复权价 / 不复权价」，视图里做乘法。
-- ETF 的复权事件优先来自新浪 qfq.js / hfq.js，请求失败时才回退东财
-- fund_etf_hist_em(adjust="qfq"/"hfq")；因子由采集侧按同一交易日的原始收盘价
-- 换算，避免下游自己猜。已有日期保留库内可信值，只补缺失日期。
--
-- 缺失日期以最近已有因子为锚点缩放新浪候选值，避免不同上游历史归一化口径在
-- 拼接处产生跳变。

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
