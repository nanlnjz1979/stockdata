-- 申万指数日频数据视图：按 (IndustryCode, date) 取最新版本（argMax(_version)）。
--
-- 2026-10-06 随 sw_index 表重建（44 列 → 14 列，数据源改 akshare
-- index_analysis_daily_sw）同步重写。旧 44 列定义引用了新表不存在的列、已失效。
-- 读取方若自行按 _version 去重可不用本视图；保留以维持「虚表」惯例。

DROP VIEW IF EXISTS default.sw_index_v;

CREATE VIEW default.sw_index_v
(
    `IndustryCode`  String,
    `date`          DateTime,
    `indexClose`    Float64,
    `volume`        Float64,
    `pctChange`     Float64,
    `turnoverRate`  Float64,
    `pe`            Float64,
    `pb`            Float64,
    `avgPrice`      Float64,
    `amountRatio`   Float64,
    `floatMv`       Float64,
    `avgFloatMv`    Float64,
    `dividendYield` Float64
)
AS SELECT
    IndustryCode,
    date,
    argMax(indexClose, _version)    AS indexClose,
    argMax(volume, _version)        AS volume,
    argMax(pctChange, _version)     AS pctChange,
    argMax(turnoverRate, _version)  AS turnoverRate,
    argMax(pe, _version)            AS pe,
    argMax(pb, _version)            AS pb,
    argMax(avgPrice, _version)      AS avgPrice,
    argMax(amountRatio, _version)   AS amountRatio,
    argMax(floatMv, _version)       AS floatMv,
    argMax(avgFloatMv, _version)    AS avgFloatMv,
    argMax(dividendYield, _version) AS dividendYield
FROM default.sw_index
GROUP BY IndustryCode, date;
