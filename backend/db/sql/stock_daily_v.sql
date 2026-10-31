DROP VIEW IF EXISTS default.stock_daily_v;

-- 个股不复权日线视图：按 (code, date) 取最新版本。
-- ReplacingMergeTree 的合并是后台异步的；执行器读取该视图时必须在逻辑上只看到
-- 每个键的最新一行，否则同一数据被重复写入后会出现互相冲突的面板行。
CREATE VIEW default.stock_daily_v
(
    `code` String,
    `date` DateTime,
    `open` Float64,
    `close` Float64,
    `high` Float64,
    `low` Float64,
    `volume` Int64,
    `amount` Float64,
    `turnover` Float64
)
AS SELECT
    code,
    date,
    argMax(open, _version)     AS open,
    argMax(close, _version)    AS close,
    argMax(high, _version)     AS high,
    argMax(low, _version)      AS low,
    argMax(volume, _version)   AS volume,
    argMax(amount, _version)   AS amount,
    argMax(turnover, _version) AS turnover
FROM default.stock_daily
GROUP BY code, date;
