DROP VIEW IF EXISTS default.etf_daily_v;

-- ETF 日线视图：按 (code, date) 取最新版本。
-- 2026-10-24 起去掉 change/turnover（采集源换新浪，不再提供这两列）。
CREATE VIEW default.etf_daily_v
(
    `code` String,
    `date` Date,
    `open` Float64,
    `close` Float64,
    `high` Float64,
    `low` Float64,
    `volume` Int64,
    `amount` Float64,
    `amplitude` Float64,
    `pct_change` Float64
)
AS SELECT
    code,
    date,
    argMax(open, _version)       AS open,
    argMax(close, _version)      AS close,
    argMax(high, _version)       AS high,
    argMax(low, _version)        AS low,
    argMax(volume, _version)     AS volume,
    argMax(amount, _version)     AS amount,
    argMax(amplitude, _version)  AS amplitude,
    argMax(pct_change, _version) AS pct_change
FROM default.etf_daily
GROUP BY code, date;
