-- 修正列序错位：原 SELECT 第 2 列输出 market，但列声明第 2 列名为 name。
-- ClickHouse 的 CREATE VIEW (列名) AS SELECT 按位置绑定，导致 name 列实际
-- 返回市场代码、company_name 返回股票名称、market 返回公司名。
-- 现调整 SELECT 顺序使其与列声明一致，公开 schema（列名与类型）保持不变。
--
-- 视图已存在于实例时，需先删后建（本文件为手工执行，无自动迁移）：
--   DROP VIEW IF EXISTS default.stock_info_v;
--   再执行本文件。
CREATE VIEW default.stock_info_v
(
    `code` String,
    `name` String,
    `company_name` String,
    `market` String,
    `listing_date` Date
)
AS SELECT
    code,
    argMax(name, _version) AS name,
    argMax(company_name, _version) AS company_name,
    market,
    argMax(listing_date, _version) AS listing_date
FROM default.stock_info
GROUP BY
    code,
    market
