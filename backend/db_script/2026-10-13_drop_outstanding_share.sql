-- ===========================================================================
-- 迁移脚本：彻底删除 default.stock_daily 的 outstanding_share（流通股本）列
-- 日期：2026-10-13
--
-- 背景：outstanding_share 只有新浪源（akshare stock_zh_a_daily）会返回，
--       东财源（stock_zh_a_hist）不返回、命中东财时被补 0，数据不可靠，
--       故整列废弃，代码侧（stockdata）已不再读写该列。
--
-- 执行顺序（务必按此顺序，否则视图会引用到已删除的列而报错）：
--   1) 先 DROP 受影响的视图（它们 SELECT 了该列）
--   2) 再对基表 ALTER ... DROP COLUMN
--   3) 最后按新定义重建视图
--   4) 分布式表 stock_daily_all 无法可靠 ALTER 列，DROP 后按新定义 CREATE
--
-- 复制 / 分片环境：本脚本需在**每个分片、每个副本**上分别执行——ClickHouse 的
--   DDL 不会自动下发到所有节点。分布式表 stock_daily_all 只需在应用入口节点
--   执行一次（它本身不存数据，只做路由）。
--
-- 用法（-n / --multiquery 允许一次提交多条语句）：
--   clickhouse-client -n < 2026-10-13_drop_outstanding_share.sql
-- ===========================================================================


-- ---------------------------------------------------------------------------
-- 1. 删除受影响视图
--    qfq_v / hfq_v 由本次迁移统一重建，qfq_vv 仅负责清理旧对象；
--    hfq_v 使用合并后的后复权 + 昨收定义。
-- ---------------------------------------------------------------------------
DROP VIEW IF EXISTS default.stock_daily_qfq_v;
DROP VIEW IF EXISTS default.stock_daily_qfq_vv;
DROP VIEW IF EXISTS default.stock_daily_hfq_v;


-- ---------------------------------------------------------------------------
-- 2. 基表删除物理列（ReplacingMergeTree 的列删除是一次 mutation）
-- ---------------------------------------------------------------------------
ALTER TABLE default.stock_daily DROP COLUMN outstanding_share;


-- ---------------------------------------------------------------------------
-- 3. 按新定义（去掉 outstanding_share 后）重建视图
--    以下定义与仓库 backend/db_script/stock_daily_qfq_v.sql、
--    stock_daily_hfq_v.sql 保持一致。
-- ---------------------------------------------------------------------------
CREATE VIEW default.stock_daily_qfq_v
(
    `code` String,
    `date` DateTime,
    `open` Float64,
    `close` Float64,
    `qfq` Float64,
    `close_lag1` Float64,
    `high` Float64,
    `low` Float64,
    `volume` Int64,
    `amount` Float64,
    `turnover` Float64
)
AS SELECT
    s.code AS code,
    s.date AS date,
    s.open / f.qfq AS open,
    s.close / f.qfq AS close,
    f.qfq AS qfq,
    lagInFrame(close, 1) OVER
    (
        PARTITION BY s.code
        ORDER BY s.date ASC
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS close_lag1,
    s.high / f.qfq AS high,
    s.low / f.qfq AS low,
    s.volume,
    s.amount,
    s.turnover
FROM default.stock_daily AS s
ASOF INNER JOIN default.fq_factor AS f FINAL
ON s.code = f.code AND s.date >= f.date;

CREATE VIEW default.stock_daily_hfq_v
(
    `code` String,
    `date` DateTime,
    `open` Float64,
    `close` Float64,
    `hfq` Float64,
    `close_lag1` Float64,
    `high` Float64,
    `low` Float64,
    `volume` Int64,
    `amount` Float64,
    `turnover` Float64
)
AS SELECT
    s.code AS code,
    s.date AS date,
    s.open * f.hfq AS open,
    s.close * f.hfq AS close,
    f.hfq AS hfq,
    lagInFrame(close, 1) OVER
    (
        PARTITION BY s.code
        ORDER BY s.date ASC
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS close_lag1,
    s.high * f.hfq AS high,
    s.low * f.hfq AS low,
    s.volume,
    s.amount,
    s.turnover
FROM default.stock_daily AS s
ASOF INNER JOIN default.fq_factor AS f FINAL
ON s.code = f.code AND s.date >= f.date;


-- ---------------------------------------------------------------------------
-- 4. 分布式表 stock_daily_all：它的列清单必须与本地表逐列对齐，而分布式引擎
--    不支持可靠地 ALTER 列（DDL 无法保证下发到所有分片），故整体 DROP + 按新
--    定义重建。它不存数据，重建无数据损失；只需在入口节点执行一次。
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS default.stock_daily_all;

CREATE TABLE default.stock_daily_all
(
    `code` String,
    `date` DateTime,
    `open` Float64,
    `close` Float64,
    `high` Float64,
    `low` Float64,
    `volume` Int64,
    `amount` Float64,
    `turnover` Float64,
    `_version` UInt64
)
ENGINE = Distributed('QW_stock', 'default', 'stock_daily', cityHash64(code));
