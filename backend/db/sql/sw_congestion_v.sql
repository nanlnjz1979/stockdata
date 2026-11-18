-- 申万行业拥挤度视图：按 (IndustryCode, date) 取最新版本（argMax(_version)）。
-- 与 sw_index_v 同惯例：读取方若自行按 _version 去重可不依赖本视图。

DROP VIEW IF EXISTS default.sw_congestion_v;

CREATE VIEW default.sw_congestion_v
(
    `IndustryCode`     String,
    `IndustryName`     String,
    `IndustryLevel`    String,
    `ParentIndustry`   String,
    `date`             DateTime,
    `turnoverRate`     Float64,
    `amountRatio`      Float64,
    `turnoverRateFQuantile`    Float64,
    `amountCongestionQuantile` Float64,
    `ConstituentCount` UInt32
)
AS SELECT
    IndustryCode,
    argMax(IndustryName, _version)     AS IndustryName,
    argMax(IndustryLevel, _version)    AS IndustryLevel,
    argMax(ParentIndustry, _version)   AS ParentIndustry,
    date,
    argMax(turnoverRate, _version)     AS turnoverRate,
    argMax(amountRatio, _version)      AS amountRatio,
    argMax(turnoverRateFQuantile, _version)    AS turnoverRateFQuantile,
    argMax(amountCongestionQuantile, _version) AS amountCongestionQuantile,
    argMax(ConstituentCount, _version) AS ConstituentCount
FROM default.sw_congestion
GROUP BY IndustryCode, date;
