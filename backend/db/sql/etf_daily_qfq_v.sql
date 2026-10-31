-- ETF 前复权日线。
--
-- 与 stock_daily_qfq_v 同一套算法：ASOF JOIN 取「不晚于当日」的最近因子，
-- FINAL 保证 ReplacingMergeTree 的重复行先归并。价格除以 qfq 因子，
-- 量额保持不变。2026-10-24 起去掉 turnover（采集源换新浪，不再提供）。

DROP VIEW IF EXISTS default.etf_daily_qfq_v;

CREATE VIEW default.etf_daily_qfq_v
(
    `code` String,
    `date` Date,
    `open` Float64,
    `close` Float64,
    `qfq` Float64,
    `close_lag1` Float64,
    `high` Float64,
    `low` Float64,
    `volume` Int64,
    `amount` Float64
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
    s.amount
FROM default.etf_daily AS s FINAL
ASOF INNER JOIN default.etf_fq_factor AS f FINAL
ON s.code = f.code AND s.date >= f.date;
