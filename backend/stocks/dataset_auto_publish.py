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
from datetime import date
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


class AutoPublishSkipped(RuntimeError):
    """本次无需发布（非错误）。"""


def _latest_complete_trading_date(conn) -> Optional[date]:
    """取交易日历中已发布的最后一个交易日。

    以交易日历为准而非行情表的最大日期：行情表可能因采集到当日未收盘数据而
    超前，用日历可确保发布的是「完整交易日」。
    """
    from stocks.trading_calendar import get_published_calendar

    calendar = get_published_calendar()
    if not calendar:
        return None
    # 只取开市日，避免把休市日当作最新交易日
    open_days = [day for day, is_open in calendar.items() if is_open]
    return max(open_days) if open_days else None


def auto_publish_dataset(dataset_id: str = DEFAULT_DATASET_ID,
                         tables: Optional[dict] = None,
                         coverage_start: date = DEFAULT_COVERAGE_START) -> dict:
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


def auto_publish_job():
    """调度器任务入口：执行自动发布，异常不外抛。

    调度器会把异常记为任务失败，但「数据未就绪」不应表现为失败，故此处统一
    捕获并返回说明；真正的发布失败（质量不达标等）记录为 error 日志。
    """
    try:
        result = auto_publish_dataset()
    except Exception as exc:
        logger.exception("[自动发布] 任务异常")
        return f"failed: {exc}"
    return f"{result['status']}: {result.get('version') or result.get('reason')}"


def register_auto_publish_job(hour: str = "07:00:00"):
    """注册每日自动发布任务。

    排在交易日历同步（06:00）之后，确保日历已更新。
    """
    from stocks.scheduler_light import compute_next_run_for_daily, register_job

    return register_job(
        name="DATASET_AUTO_PUBLISH",
        func="stocks.dataset_auto_publish:auto_publish_job",
        schedule_type="daily",
        next_run=compute_next_run_for_daily(hour),
        repeats=-1,
        enabled=True,
    )
