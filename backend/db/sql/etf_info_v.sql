DROP VIEW IF EXISTS default.etf_info_v;

-- ETF 基础信息视图：按 code 取最新版本，供查询接口直接读。
CREATE VIEW default.etf_info_v
(
    `code` String,
    `name` String,
    `market` String,
    `price` Float64,
    `amount` Float64,
    `total_mv` Float64,
    `float_mv` Float64,
    `data_date` Date
)
AS SELECT
    code,
    argMax(name, _version)      AS name,
    toString(argMax(market, _version)) AS market,
    argMax(price, _version)     AS price,
    argMax(amount, _version)    AS amount,
    argMax(total_mv, _version)  AS total_mv,
    argMax(float_mv, _version)  AS float_mv,
    argMax(data_date, _version) AS data_date
FROM default.etf_info
GROUP BY code;
