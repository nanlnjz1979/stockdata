CREATE TABLE default.stock_daily
(
    `code` String,
    `date` DateTime,
    `open` Float64 CODEC(Delta(8), ZSTD(1)),
    `close` Float64 CODEC(Delta(8), ZSTD(1)),
    `high` Float64 CODEC(Delta(8), ZSTD(1)),
    `low` Float64 CODEC(Delta(8), ZSTD(1)),
    `volume` Int64 CODEC(Delta(8), ZSTD(1)),
    `amount` Float64 CODEC(ZSTD(1)),
    `turnover` Float64 CODEC(ZSTD(1)),
    `_version` UInt64 DEFAULT toUnixTimestamp64Nano(now64()) + rowNumberInAllBlocks()
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(date)
PRIMARY KEY (code, date)
ORDER BY (code, date)
TTL date + toIntervalYear(40)
-- 后台合并调度：ReplacingMergeTree 的去重是异步的。新写入的小 part 默认
-- 不满足 SimpleMergeSelector 的评分门槛（sum_size/max_size < 2.0），会长期
-- 与旧 part 并存，导致物理重复行持续累积。此设置让超过 60 秒的 part 强制
-- 参与合并，使物理行尽快收敛到业务键唯一。
-- 注：合并会物理删除被取代的旧版本行，因此依赖 `_version` 截止点冻结
-- 历史视图（qv_* / *_v）的数据集必须保证冻结视图可由当前基表重算得到。
SETTINGS index_granularity = 8192,
    min_age_to_force_merge_seconds = 60
