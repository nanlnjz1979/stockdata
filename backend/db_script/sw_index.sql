-- 申万指数日频数据（数据源：akshare index_analysis_daily_sw）。
--
-- 2026-10-06 重建：原表 44 列（含 add*/middle*/*Quantile/belowNetAsset* 等），
-- 由浏览器插件从乐咕乐股导出、经 CSV 导入。因插件停更、且 akshare 只能提供
-- 下列 14 个字段，改为按 akshare 字段重建本表，数据由
-- stocks/tasks/sw_akshare_update.py 每日定时写入。
--
-- 迁移已有实例（手工执行，按顺序）：
--   RENAME TABLE default.sw_index TO default.sw_index_legacy;   -- 旧数据归档，不删
--   -- 再执行本文件建新表
-- 若确定不再需要旧数据，可改为 DROP TABLE default.sw_index;

CREATE TABLE IF NOT EXISTS default.sw_index
(
    `IndustryCode`  String,
    `date`          DateTime,
    `indexClose`    Float64,   -- 收盘指数
    `volume`        Float64,   -- 成交量（亿股）
    `pctChange`     Float64,   -- 涨跌幅（%）
    `turnoverRate`  Float64,   -- 换手率（%）
    `pe`            Float64,   -- 市盈率（倍）
    `pb`            Float64,   -- 市净率（倍）
    `avgPrice`      Float64,   -- 均价（元）
    `amountRatio`   Float64,   -- 成交额占比（%）
    `floatMv`       Float64,   -- 流通市值（亿元）
    `avgFloatMv`    Float64,   -- 平均流通市值（亿元）
    `dividendYield` Float64,   -- 股息率（%）
    `_version`      UInt64 DEFAULT toUnixTimestamp64Nano(now64())
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(date)
PRIMARY KEY (IndustryCode, date)
ORDER BY (IndustryCode, date)
TTL date + toIntervalYear(40)
SETTINGS index_granularity = 8192;
