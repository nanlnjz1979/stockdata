-- Merged post-adjusted daily data with previous post-adjusted close.
--
-- FINAL preserves the latest-version semantics for duplicate (code, date)
-- rows in ReplacingMergeTree before ASOF JOIN selects the latest factor not
-- after each quote date.
DROP VIEW IF EXISTS default.stock_daily_hfq_v;

CREATE VIEW default.stock_daily_hfq_v
(
    `code` String,
    `date` DateTime,
    `open` Float64,
    `close` Float64,
    `hfq` Float64,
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
    s.open * f.hfq AS open,
    s.close * f.hfq AS close,
    f.hfq,
    lagInFrame(close, 1) OVER
    (
        PARTITION BY s.code
        ORDER BY s.date ASC
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS close_lag1,
    s.high * f.hfq AS high,
    s.low * f.hfq AS low,
    s.volume,
    s.amount,
    s.turnover
FROM default.stock_daily AS s FINAL
ASOF INNER JOIN default.fq_factor AS f FINAL
ON s.code = f.code AND s.date >= f.date;
