-- 2026-10-24 一次性迁移：etf_daily 去掉 change（涨跌额）与 turnover（换手率）。
--
-- 背景：主数据源从东财换成新浪（fund_etf_hist_sina），新浪不提供这两列；
-- 下游（QWe SDK、数据集、API）也不消费它们，常 0 列没有保留价值。
--
-- 幂等：ClickHouse 的 IF EXISTS 按「列存在才删」处理；已删过的库重跑无副作用。
-- 用法：clickhouse-client -n < db/sql/etf_daily_drop_legacy_columns.sql

ALTER TABLE default.etf_daily DROP COLUMN IF EXISTS `change`;
ALTER TABLE default.etf_daily DROP COLUMN IF EXISTS `turnover`;

-- 建表语句、etf_daily_v / etf_daily_qfq_v / etf_daily_hfq_v 三个视图同步更新过；
-- 视图引用了被删的列会失效，重跑 db/sql/etf_daily_v.sql 等三个文件即可重建：
--   clickhouse-client -n < db/sql/etf_daily_v.sql
--   clickhouse-client -n < db/sql/etf_daily_qfq_v.sql
--   clickhouse-client -n < db/sql/etf_daily_hfq_v.sql
