-- ETF 后复权日线。
--
-- 与 stock_daily_hfq_v 同一套算法：价格乘以 hfq 因子；量额不变。
-- 2026-10-24 起去掉 turnover（采集源换新浪，不再提供）。

DROP VIEW IF EXISTS default.etf_daily_hfq_v;

CREATE VIEW default.etf_daily_hfq_v
(
    `code` String,
    `date` Date,
    `open` Float64,
    `close` Float64,
    `hfq` Float64,
    `close_lag1` Float64,
    `high` Float64,
    `low` Float64,
    `volume` Int64,
    `amount` Float64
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
    s.amount
FROM default.etf_daily AS s FINAL
ASOF INNER JOIN default.etf_fq_factor AS f FINAL
ON s.code = f.code AND s.date >= f.date;
