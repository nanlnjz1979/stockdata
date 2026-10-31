-- Post-adjusted daily data using the latest qfq factor not after each quote
-- date. FINAL preserves the latest-version semantics for duplicate
-- (code, date) rows in ReplacingMergeTree.
DROP VIEW IF EXISTS default.stock_daily_qfq_v;

CREATE VIEW default.stock_daily_qfq_v
(
    `code` String,
    `date` DateTime,
    `open` Float64,
    `close` Float64,
    `qfq` Float64,
    `close_lag1` Float64,
    `high` Float64,
    `low` Float64,
    `volume` Int64,
    `amount` Float64,
    `turnover` Float64
)
AS SELECT
    s.code,
    s.date,
    s.open / f.qfq AS open,
    s.close / f.qfq AS close,
    f.qfq,
    lagInFrame(close, 1) OVER
    (
        PARTITION BY s.code
        ORDER BY s.date ASC
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS close_lag1,
    s.high / f.qfq AS high,
    s.low / f.qfq AS low,
    s.volume,
    s.amount,
    s.turnover
FROM default.stock_daily AS s FINAL
ASOF INNER JOIN default.fq_factor AS f FINAL
ON s.code = f.code AND s.date >= f.date;
