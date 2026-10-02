CREATE TABLE IF NOT EXISTS default.index_daily
(
    `code` String,
    `name` String,
    `date` DateTime,
    `open` Float64 CODEC(Delta(8), ZSTD(1)),
    `close` Float64 CODEC(Delta(8), ZSTD(1)),
    `high` Float64 CODEC(Delta(8), ZSTD(1)),
    `low` Float64 CODEC(Delta(8), ZSTD(1)),
    `volume` Int64 CODEC(Delta(8), ZSTD(1)),
    `_version` UInt64 DEFAULT toUnixTimestamp64Nano(now64()) + rowNumberInAllBlocks()
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(date)
PRIMARY KEY (code, date)
ORDER BY (code, date)
TTL date + toIntervalYear(40)
SETTINGS index_granularity = 8192
