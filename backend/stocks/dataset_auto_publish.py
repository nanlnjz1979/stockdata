"""数据集 Manifest 的自动发布入口。

供轻量调度器每日调用：按当前数据状态构建并发布一个新版本的 Manifest。

## 为什么需要单独一层

命令行工具 publish_dataset 需要人工指定版本号与覆盖范围。定时任务则应当自行
推导这些值，否则「每天自动发布」就失去意义。

## 设计取舍

**版本号取最新完整交易日**（YYYY-MM-DD）。同一交易日重复运行会得到相同版本号，
此时视为「已发布」直接跳过——版本不可变，重复发布必然失败，跳过而非报错，
避免每天产生一条失败记录。

**质量不达标则拒绝发布**。定时任务无人值守，不应使用 --allow-failed 这类
强制开关；坏数据宁可不发布，由日志与告警暴露。

**依赖不可用时安静退出**。ClickHouse 或交易日历未就绪时返回 skipped 而非抛错——
定时任务失败会产生告警噪音，而「数据还没准备好」是正常状态。
"""

import logging
from datetime import date, datetime, timedelta
from typing import Optional

from stocks.dataset_manifest import DatasetSpec, build_manifest
from stocks.dataset_publish import (
    PublishError,
    VersionAlreadyPublished,
    find_published,
    publish_manifest,
)
from stocks.dataset_quality import QualityCheckError, assert_publishable, check_dataset_quality
from stocks.ddl_introspection import DdlIntrospectionError

logger = logging.getLogger(__name__)

# 自动发布的默认数据集配置。与 publish_dataset 命令保持一致。
DEFAULT_DATASET_ID = "cn-stock-daily"
DEFAULT_TABLES = {
    "none": "stock_daily",
    "qfq": "stock_daily_qfq_v",
    "hfq": "stock_daily_hfq_v",
}
DEFAULT_COVERAGE_START = date(2010, 1, 1)

# ETF 数据集：none 指向原始视图，qfq/hfq 指向按 etf_fq_factor 换算的复权视图。
# 因子表为空时质量门禁会因空表拒绝发布——这是对的：声明了复权方式就必须有数据。
ETF_DATASET_ID = "cn-etf-daily"
ETF_TABLES = {
    "none": "etf_daily_v",
    "qfq": "etf_daily_qfq_v",
    "hfq": "etf_daily_hfq_v",
}
ETF_COVERAGE_START = date(2015, 1, 1)

# 每次自动发布依次处理的数据集。ETF 表为空时安静跳过（首次回填前不该报警）。
AUTO_PUBLISH_DATASETS = (
    {
        "dataset_id": DEFAULT_DATASET_ID,
        "tables": DEFAULT_TABLES,
        "coverage_start": DEFAULT_COVERAGE_START,
        "market": "CN_A_SHARE",
        "skip_when_empty": False,
    },
    {
        "dataset_id": ETF_DATASET_ID,
        "tables": ETF_TABLES,
        "coverage_start": ETF_COVERAGE_START,
        "market": "CN_A_ETF",
        "skip_when_empty": True,
    },
)


class AutoPublishSkipped(RuntimeError):
    """本次无需发布（非错误）。"""


def _latest_complete_trading_date(conn) -> Optional[date]:
    """取「数据本应更新到」的最近交易日（已收盘、且非投影区）。

    以前直接取日历里的最大开市日，但 akshare 的年历包含未来日期，于是版本号
    发成了 2026-12-31，而数据只到 10-19。这里按 16:30 规则截断到今天（未收盘
    则回退上一交易日），并排除工作日投影区；一个可用日期都没有时返回 None，
    让本次发布跳过而不是猜一个未来日期。
    """
    from stocks.trading_calendar import (
        DATA_UPDATE_TIME,
        get_projected_days,
        get_published_calendar,
    )

    calendar = get_published_calendar()
    if not calendar:
        return None
    projected = get_projected_days()
    open_days = [
        day for day, is_open in calendar.items() if is_open and day not in projected
    ]
    if not open_days:
        return None

    now = datetime.now()
    candidate = now.date()
    if now.time() < DATA_UPDATE_TIME:
        candidate -= timedelta(days=1)
    eligible = [day for day in open_days if day <= candidate]
    return max(eligible) if eligible else None


def auto_publish_dataset(dataset_id: str = DEFAULT_DATASET_ID,
                         tables: Optional[dict] = None,
                         coverage_start: date = DEFAULT_COVERAGE_START,
                         market: str = "CN_A_SHARE",
                         skip_when_empty: bool = False) -> dict:
    """构建并发布一个新版本的 Manifest。

    Returns:
        {"status": "published"|"skipped", "version": ..., "manifestHash": ..., "reason": ...}

    Raises:
        PublishError / QualityCheckError: 质量不达标或发布失败（需人工介入）
    """
    from db.db_pool import get_conn, put_conn

    tables = tables or DEFAULT_TABLES

    # 取连接本身也可能失败（ClickHouse 未启动）。数据源不可用属正常状态，
    # 不应让每日任务报错——否则会产生无意义的失败记录与告警噪音。
    try:
        conn = get_conn()
    except Exception as exc:
        reason = f"无法连接 ClickHouse: {exc}"
        logger.info("[自动发布] 跳过: %s", reason)
        return {"status": "skipped", "reason": reason}

    try:
        # 空表（如 ETF 首次回填前）属「数据未就绪」，安静跳过而不是报失败
        if skip_when_empty:
            try:
                rows = conn.execute(f"SELECT count() FROM default.{tables['none']}")
                if not rows or not rows[0][0]:
                    reason = f"{tables['none']} 尚无数据"
                    logger.info("[自动发布] %s 跳过: %s", dataset_id, reason)
                    return {"status": "skipped", "reason": reason}
            except Exception:
                # 判断不了是否为空就继续，交给质量检查兜底
                logger.debug("[自动发布] %s 空表检查失败", dataset_id, exc_info=True)

        try:
            latest = _latest_complete_trading_date(conn)
        except Exception as exc:
            # 日历未就绪属正常状态（如尚未首次同步），安静跳过
            reason = f"交易日历不可用: {exc}"
            logger.info("[自动发布] 跳过: %s", reason)
            return {"status": "skipped", "reason": reason}

        if latest is None:
            reason = "交易日历无已发布快照"
            logger.info("[自动发布] 跳过: %s", reason)
            return {"status": "skipped", "reason": reason}

        version = latest.isoformat()

        existing = find_published(conn, dataset_id, version)
        if existing is not None:
            reason = f"{dataset_id}@{version} 已发布（版本不可变），跳过"
            logger.info("[自动发布] %s", reason)
            return {"status": "skipped", "version": version, "reason": reason}

        spec = DatasetSpec(
            dataset_id=dataset_id,
            release_version=version,
            tables=tables,
            coverage_start=coverage_start,
            coverage_end=latest,
            market=market,
            storage_mode="current_view",
        )

        report = check_dataset_quality(
            conn, spec.tables, spec.coverage_start, spec.coverage_end,
            database=spec.database,
        )
        # 定时任务无人值守，质量不达标一律拒绝（不提供强制发布开关）
        assert_publishable(report, allow_failed=False)

        manifest = build_manifest(conn, spec, quality_report=report)
        record = publish_manifest(conn, manifest)
    except VersionAlreadyPublished as exc:
        # 并发情况下另一进程刚发布同版本，同样视为跳过
        logger.info("[自动发布] 跳过（并发已发布）: %s", exc)
        return {"status": "skipped", "reason": str(exc)}
    except (QualityCheckError, DdlIntrospectionError, PublishError) as exc:
        logger.error("[自动发布] 失败: %s", exc)
        raise
    finally:
        put_conn(conn)

    logger.info("[自动发布] 已发布 %s@%s hash=%s",
                record.dataset_id, record.version, record.manifest_hash)
    return {
        "status": "published",
        "version": record.version,
        "manifestHash": record.manifest_hash,
        "manifestPath": record.manifest_path,
    }


def auto_publish_all() -> dict:
    """依次发布所有登记的数据集，单个失败不影响其它。

    Returns:
        {dataset_id: auto_publish_dataset() 的返回值}
    """
    results = {}
    for spec in AUTO_PUBLISH_DATASETS:
        dataset_id = spec["dataset_id"]
        try:
            results[dataset_id] = auto_publish_dataset(**spec)
        except Exception as exc:
            # 单个数据集失败（质量不达标等）不应阻断另一个数据集的发布；
            # 失败原因在 auto_publish_job 里汇总成 failed 状态。
            logger.exception("[自动发布] %s 失败", dataset_id)
            results[dataset_id] = {"status": "failed", "reason": str(exc)}
    return results


def auto_publish_job():
    """调度器任务入口：执行自动发布，异常不外抛。

    调度器会把异常记为任务失败，但「数据未就绪」不应表现为失败，故此处统一
    捕获并返回说明；真正的发布失败（质量不达标等）记录为 error 日志。
    """
    results = auto_publish_all()
    failed = [
        f"{dataset_id}: {result.get('reason')}"
        for dataset_id, result in results.items()
        if result.get("status") == "failed"
    ]
    if failed:
        return f"failed: {'; '.join(failed)}"
    return "; ".join(
        f"{dataset_id}={result.get('status')}:{result.get('version') or result.get('reason') or ''}"
        for dataset_id, result in results.items()
    )

# 注：本模块只提供「如何发布」，不负责「何时发布」的注册。
# 每日 07:00 的调度注册统一在 stocks/tasks/scheduler.py 的
# register_schedules 中（与交易日历同步并列），
# 避免两处各自注册导致名称/时间漂移。
