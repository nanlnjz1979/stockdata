-- 股票综合快照视图：每只股票一行（93 列），**不是时序**。
--
-- 定位：把行业维度、最新行情、最新复权因子和最新一期财务指标拼成选股/概览用的宽表。
--       close / hfq 取每股最后一条记录，财务取每股最大报告期，因此结果是「此刻快照」。
--       用它做逐日分档或回测会引入前视偏差；需要历史财务序列请直接查 stock_fin，
--       并按 (code,date,_version) 明确去重。
--
-- 依赖：全部直读物理表（sw_industry_stocks、stock_daily、fq_factor、stock_fin），
--       不再经过 sw_industry_stocks_v 或旧财务中间视图，避免多层视图嵌套导致
--       一次查询反复聚合同一张基表。代价是去重逻辑在视图内各写一份，改口径时需同步
--       相关视图脚本。
--
-- 去重口径（关键，改动前务必读）：
--   - 行情 / 因子：argMax(x, tuple(date, _version)) —— 先比日期再比版本，取「最新交易日」的值。
--   - 财务：ORDER BY date DESC, _version DESC + LIMIT 1 BY code —— 等价于
--     「先按 (code,date) 去重、再取 max(date)」，保持原财务视图的日期口径。
--     不可写成 argMax(指标, _version)：_version 是写入时间，历史报告期一旦回填就会拿到
--     更大的 _version，从而盖掉最新报告期（stock_fin 在 LOADABLE_TABLES 中可回填）。
--   - 行业：按 code 取最新版本；market 等为 LowCardinality(String)，需 toString 还原为 String。
--     基表 sw_industry_stocks 未合并前每股有多版本，故主表必须用去重后的 latest_industry，
--     不能直接 FROM sw_industry_stocks，否则会出重复行。
--
-- 估值口径：
--   - pe：收盘价 / 最近年度基本每股收益。
--   - pe_ttm：收盘价 /（本期累计基本每股收益 + 上年全年 - 上年同期）。
--   - pb：收盘价 / 最近一期每股净资产。
--   - market_cap：收盘价 * 股东权益 / 每股净资产，单位为元。
--   - stock_fin does not contain dividend data，dividend_yield 无法从现有基表可靠计算，保留 NULL。
--
-- 财务列已改为 Nullable(Float64)：缺失值现在是 NULL 而不是 0。
-- 下列 if(条件, ..., CAST(NULL AS Nullable(Float64))) 在条件为 NULL 时走 else 分支，
-- 与「缺失」语义一致 —— 实测 pe 的 1825 个 NULL 对应的都是 CM_BEPS 为负或 0 的
-- 亏损股，没有假 0。ttm_beps / market_cap 的算式在任一分量为 NULL 时整体为 NULL，
-- 不会像旧口径那样让 0 静默参与运算。
--
-- 注意：latest_fin 用 EXCEPT 丢掉 date，因此输出里看不出财务指标属于哪个报告期；
--       各股的 max(date) 并不相同，这 80 列实为不同报告期的混合。

DROP VIEW IF EXISTS default.stock_data;

CREATE VIEW default.stock_data AS
WITH
    latest_daily AS
    (
        SELECT
            code,
            argMax(close, tuple(date, _version)) AS latest_close
        FROM default.stock_daily
        GROUP BY code
    ),
    latest_factor AS
    (
        SELECT
            code,
            argMax(hfq, tuple(date, _version)) AS hfq
        FROM default.fq_factor
        GROUP BY code
    ),
    latest_industry AS
    (
        SELECT
            code,
            toString(argMax(market, _version)) AS market,
            argMax(stock_name, _version) AS stock_name,
            toString(argMax(sw_first_level, _version)) AS sw_first_level,
            toString(argMax(sw_second_level, _version)) AS sw_second_level,
            toString(argMax(sw_third_level, _version)) AS sw_third_level
        FROM default.sw_industry_stocks
        GROUP BY code
    ),
    latest_fin AS
    (
        SELECT * EXCEPT (date)
        FROM
        (
            SELECT *
            FROM default.stock_fin
            ORDER BY code ASC, date DESC, _version DESC
            LIMIT 1 BY code
        )
    )
SELECT
    industry.code AS code,
    industry.market AS market,
    industry.stock_name AS name,
    industry.sw_first_level AS sw_first_level,
    industry.sw_second_level AS sw_second_level,
    industry.sw_third_level AS sw_third_level,
    latest_daily.latest_close AS close,
    latest_factor.hfq AS hfq,
    if(
        latest_daily.latest_close > 0 AND financial.annual_beps > 0,
        latest_daily.latest_close / financial.annual_beps,
        CAST(NULL AS Nullable(Float64))
    ) AS pe,
    if(
        latest_daily.latest_close > 0 AND financial.ttm_beps > 0,
        latest_daily.latest_close / financial.ttm_beps,
        CAST(NULL AS Nullable(Float64))
    ) AS pe_ttm,
    if(
        latest_daily.latest_close > 0 AND financial.book_value_per_share > 0,
        latest_daily.latest_close / financial.book_value_per_share,
        CAST(NULL AS Nullable(Float64))
    ) AS pb,
    -- stock_fin does not contain dividend data; do not fabricate a dividend yield.
    CAST(NULL AS Nullable(Float64)) AS dividend_yield,
    if(
        latest_daily.latest_close > 0
            AND financial.total_equity > 0
            AND financial.book_value_per_share > 0,
        latest_daily.latest_close
            * financial.total_equity
            / financial.book_value_per_share,
        CAST(NULL AS Nullable(Float64))
    ) AS market_cap,
    latest_fin.* EXCEPT (code, _version)
FROM latest_industry AS industry
LEFT JOIN latest_daily ON industry.code = latest_daily.code
LEFT JOIN latest_factor ON industry.code = latest_factor.code
LEFT JOIN latest_fin ON industry.code = latest_fin.code
LEFT JOIN
(
    SELECT
        latest.code AS valuation_code,
        annual.annual_beps,
        if(
            toMonth(latest.date) = 12,
            latest.CM_BEPS,
            latest.CM_BEPS + annual.annual_beps - prior.CM_BEPS
        ) AS ttm_beps,
        latest.CM_NAPS AS book_value_per_share,
        latest.CM_TSE_NA AS total_equity
    FROM
    (
        SELECT *
        FROM default.stock_fin
        ORDER BY code ASC, date DESC, _version DESC
        LIMIT 1 BY code
    ) AS latest
    LEFT JOIN
    (
        SELECT
            code,
            CM_BEPS AS annual_beps
        FROM default.stock_fin
        WHERE toMonth(date) = 12
        ORDER BY code ASC, date DESC, _version DESC
        LIMIT 1 BY code
    ) AS annual ON latest.code = annual.code
    LEFT JOIN
    (
        SELECT
            code,
            date,
            CM_BEPS
        FROM default.stock_fin
        ORDER BY code ASC, date DESC, _version DESC
        LIMIT 1 BY code, date
    ) AS prior
        ON latest.code = prior.code
        AND prior.date = addYears(latest.date, -1)
) AS financial ON industry.code = financial.valuation_code
SETTINGS join_use_nulls = 1;
