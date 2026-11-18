"""核心增量一键生成入口。

按「停牌名单 → 股票日线 → 指数日线 → ETF 日线 → 申万指数 → 股票复权因子」
顺序执行核心增量。
当天目标日同步停牌名单，历史目标日复用已有停牌快照。停牌检查是股票任务的
前置条件，但不是指数/ETF 的前置条件：停牌源失败时只阻断股票，避免把一份
不可信名单用于跳过股票，同时不让其它数据陪跑。

申万指数继续使用自己的异步采集与装载链路；这里只负责启动它，不把申万改造成
普通逐代码任务，也不改变原有 append/merge/ClickHouse 处理。
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Any, Dict

from django.utils import timezone
from rest_framework.response import Response
from rest_framework.views import APIView

from stocks.suspension import registry_codes
from stocks.tasks.stock_suspension import sync_stock_suspension_job
from stocks.trading_calendar import latest_trading_day

logger = logging.getLogger(__name__)


def _as_int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _skipped_count(result: Dict[str, Any]) -> int:
    """汇总生成结果里的跳过原因，不把 total/dry_run 误算成跳过。"""
    return sum(
        _as_int(value)
        for key, value in (result or {}).items()
        if key.startswith("skipped_")
    )


def _current_local_date() -> date:
    """返回应用时区日期，避免周末把最近交易日当成当天重新实时采集。"""
    # 项目使用 USE_TZ=False，timezone.now() 是本地 naive datetime；
    # timezone.localdate() 会对它调用 localtime() 并抛 ValueError。
    return timezone.now().date()


def _reuse_suspension_snapshot(trade_day: date) -> Dict[str, Any]:
    """复用历史交易日已有的本地停牌名单，不用实时源回填历史。"""
    codes = sorted(registry_codes(trade_day))
    if not codes:
        return {
            "status": "failed",
            "trade_date": trade_day.isoformat(),
            "suspended_count": 0,
            "codes": [],
            "reused": False,
            "error": "没有可复用的停牌名单，历史交易日不能用实时行情补采",
        }
    return {
        "status": "success",
        "trade_date": trade_day.isoformat(),
        "suspended_count": len(codes),
        "codes": codes,
        "reused": True,
    }


def _stage(
    key: str,
    label: str,
    *,
    status: str,
    generated: int = 0,
    skipped: int = 0,
    message: str = "",
    error: str = "",
    **extra: Any,
) -> Dict[str, Any]:
    return {
        "key": key,
        "label": label,
        "status": status,
        "generated": max(0, _as_int(generated)),
        "skipped": max(0, _as_int(skipped)),
        "message": message,
        "error": error,
        **extra,
    }


def _run_task_stage(orm, task_class, conn, dry_run: bool) -> Dict[str, Any]:
    """跑一个生成阶段。

    ``dry_run`` 同时打开 ``fast_preview``：三类任务改用库内快照/本地目录做统计，
    不再逐个打开 5,667 个 CSV、也不再刷新外部 ETF 列表。正式生成
    （``dry_run=False``）保持原来的完整口径，预览数字与正式结果允许有细微差异，
    但预览绝不能为了快而写库或访问慢速外部接口。
    """
    task = task_class(orm)
    return task.generate(
        task_class.taskID(),
        "",
        params={},
        priority=1,
        conn=conn,
        dry_run=dry_run,
        fast_preview=dry_run,
    )


def _factor_catalog_size() -> int:
    """预览用的股票目录数量。

    只读本地 ClickHouse 视图，避免为一次预览调用 ``StockInfo`` 缓存/外部源。
    查不到时返回 0：阶段仍可预览，正式生成再按任务生成器自己的口径入队。
    """
    try:
        from db.db_pool import get_conn, put_conn

        conn = get_conn()
        try:
            rows = conn.execute("SELECT count() FROM default.stock_info_v")
        finally:
            put_conn(conn)
        return _as_int(rows[0][0]) if rows and rows[0] else 0
    except Exception as exc:  # noqa: BLE001
        logger.warning("[核心增量] 股票目录预览失败: %s", exc)
        return 0


def _adjust_factor_stage(*, orm, conn, dry_run: bool) -> Dict[str, Any]:
    """生成股票复权因子刷新任务，复用手工按钮的 force 口径。"""
    from stocks.tasks import AdjustFactorTask

    if dry_run:
        catalog_size = _factor_catalog_size()
        return _stage(
            "fq_factor",
            "股票复权因子",
            status="preview",
            message=f"正式生成时刷新 {catalog_size:,} 只股票的前/后复权因子",
            total=catalog_size,
        )

    try:
        result = AdjustFactorTask(orm).generate(
            AdjustFactorTask.taskID(),
            "",
            params={"force": True},
            priority=1,
            conn=conn,
            dry_run=False,
        )
        generated = _as_int(result.get("generated"))
        return _stage(
            "fq_factor",
            "股票复权因子",
            status="success",
            generated=generated,
            skipped=_skipped_count(result),
            message=(
                f"生成 {generated} 个任务"
                f"{f'，跳过 {_skipped_count(result)} 个' if _skipped_count(result) else ''}"
            ),
            total=_as_int(result.get("total")),
        )
    except Exception as exc:  # noqa: BLE001
        logger.exception("[核心增量] 股票复权因子任务生成失败")
        return _stage(
            "fq_factor",
            "股票复权因子",
            status="failed",
            message="股票复权因子任务生成失败",
            error=str(exc),
        )


def _start_sw_incremental() -> Dict[str, Any]:
    """启动现有申万增量采集器，保持其独立的 append/load 链路。"""
    from stocks.tasks import sw_akshare_update

    result = sw_akshare_update.start_update(None, None)
    return result if isinstance(result, dict) else {}


def _sw_incremental_stage(*, dry_run: bool) -> Dict[str, Any]:
    """把申万异步更新器的启动结果转换成核心增量阶段。"""
    if dry_run:
        return _stage(
            "sw_index",
            "申万指数",
            status="preview",
            message="正式执行时启动申万指数增量采集，按各指数最新日期补齐",
            started=False,
        )

    try:
        result = _start_sw_incremental()
    except Exception as exc:  # noqa: BLE001
        logger.exception("[核心增量] 申万指数启动失败")
        return _stage(
            "sw_index",
            "申万指数",
            status="failed",
            message="申万指数增量启动失败",
            error=str(exc),
            started=False,
        )

    started = bool(result.get("started"))
    message = str(result.get("message") or "")
    if started:
        status = "success"
    elif "已有更新" in message or "进行中" in message:
        status = "running"
    elif "区间为空" in message or "无需更新" in message:
        status = "skipped"
    else:
        status = "failed"

    return _stage(
        "sw_index",
        "申万指数",
        status=status,
        message=message or "申万指数增量未启动",
        error="" if status != "failed" else message,
        started=started,
        start_date=result.get("start_date"),
        end_date=result.get("end_date"),
    )


def generate_core_incremental(*, conn, dry_run: bool = False) -> Dict[str, Any]:
    """依次生成核心增量任务并启动申万增量，返回前端可直接渲染的阶段结果。"""
    from stocks.tasks import EtfUpdateTask, IncrementalUpdateTask, IndexUpdateTask
    from stocks.tasks.tasksOrm import QtasksOrm

    orm = QtasksOrm.get_instance()
    trade_day: date = latest_trading_day()
    pending_before = _as_int(orm.count_tasks(status="待处理"))
    stages = []

    if dry_run:
        registered = registry_codes(trade_day)
        suspension_message = (
            "正式生成时同步当日停牌名单（新浪实时观测 + 东财公告交叉校验），"
            "再生成股票任务"
            if trade_day == _current_local_date()
            else (
                f"正式生成时复用 {trade_day.isoformat()} 已有停牌名单，"
                "不使用实时行情回填历史"
                if registered
                else (
                    f"{trade_day.isoformat()} 没有可复用的停牌名单，"
                    "正式生成时将阻断股票任务"
                )
            )
        )
        suspension_stage = _stage(
            "suspension",
            "停牌名单",
            status="preview",
            message=suspension_message,
            count=len(registered),
        )
    else:
        try:
            if trade_day == _current_local_date():
                sync_result = sync_stock_suspension_job(trade_date=trade_day)
            else:
                sync_result = _reuse_suspension_snapshot(trade_day)
        except Exception as exc:  # noqa: BLE001
            logger.exception("[核心增量] 停牌名单同步异常")
            sync_result = {
                "status": "failed",
                "trade_date": trade_day.isoformat(),
                "suspended_count": 0,
                "error": str(exc),
            }

        sync_status = str(sync_result.get("status") or "failed")
        suspension_stage = _stage(
            "suspension",
            "停牌名单",
            status="success" if sync_status == "success" else "failed",
            message=(
                (
                    f"复用 {trade_day.isoformat()} 停牌名单，"
                    f"共 {_as_int(sync_result.get('suspended_count'))} 只"
                )
                if sync_result.get("reused")
                else f"已同步 {_as_int(sync_result.get('suspended_count'))} 只停牌股票"
                if sync_status == "success"
                else (
                    "停牌名单未就绪，股票任务已阻断："
                    f"{sync_result.get('error') or '未知原因'}"
                )
            ),
            error=str(sync_result.get("error") or ""),
            count=_as_int(sync_result.get("suspended_count")),
            trade_date=sync_result.get("trade_date"),
            reused=bool(sync_result.get("reused")),
        )
    stages.append(suspension_stage)

    if dry_run or suspension_stage["status"] == "success":
        try:
            result = _run_task_stage(
                orm, IncrementalUpdateTask, conn, dry_run
            )
            generated = _as_int(result.get("generated"))
            skipped_suspended = _as_int(result.get("skipped_suspended"))
            stages.append(_stage(
                "stock",
                "股票日线",
                status="preview" if dry_run else "success",
                generated=generated,
                skipped=_skipped_count(result),
                message=(
                    f"生成 {generated} 个任务，"
                    f"跳过 {_skipped_count(result)} 个"
                    f"（其中停牌 {skipped_suspended} 只）"
                ),
                skipped_suspended=skipped_suspended,
                total=_as_int(result.get("total")),
            ))
        except Exception as exc:  # noqa: BLE001
            logger.exception("[核心增量] 股票任务生成失败")
            stages.append(_stage(
                "stock",
                "股票日线",
                status="failed",
                message="股票任务生成失败",
                error=str(exc),
            ))
    else:
        stages.append(_stage(
            "stock",
            "股票日线",
            status="blocked",
            message="等待停牌名单恢复后重试股票任务",
        ))

    for key, label, task_class in (
        ("index", "指数日线", IndexUpdateTask),
        ("etf", "ETF 日线", EtfUpdateTask),
    ):
        try:
            result = _run_task_stage(orm, task_class, conn, dry_run)
            generated = _as_int(result.get("generated"))
            stages.append(_stage(
                key,
                label,
                status="preview" if dry_run else "success",
                generated=generated,
                skipped=_skipped_count(result),
                message=(
                    f"生成 {generated} 个任务"
                    f"{f'，跳过 {_skipped_count(result)} 个' if _skipped_count(result) else ''}"
                ),
                total=_as_int(result.get("total")),
            ))
        except Exception as exc:  # noqa: BLE001
            logger.exception("[核心增量] %s任务生成失败", label)
            stages.append(_stage(
                key,
                label,
                status="failed",
                message=f"{label}任务生成失败",
                error=str(exc),
            ))

    stages.append(_sw_incremental_stage(dry_run=dry_run))
    stages.append(_adjust_factor_stage(orm=orm, conn=conn, dry_run=dry_run))

    pending_after = _as_int(orm.count_tasks(status="待处理"))
    generated = sum(stage["generated"] for stage in stages if stage["key"] != "suspension")
    bad_stages = [
        stage for stage in stages
        if stage["status"] in {"failed", "blocked"}
    ]
    overall_status = "success" if not bad_stages else "partial"
    if dry_run:
        message = f"预览将生成 {generated} 个任务（基于库内快照）"
    elif bad_stages:
        message = (
            f"已生成 {generated} 个任务；"
            f"{len(bad_stages)} 个阶段失败或被阻断"
        )
    else:
        message = f"已生成 {generated} 个核心增量任务（含股票复权因子）"

    return {
        "success": True,
        "dry_run": dry_run,
        "fast_preview": dry_run,
        "status": overall_status,
        "trade_date": trade_day.isoformat(),
        "generated": generated,
        "pending_before": pending_before,
        "pending_after": pending_after,
        "suspension": {
            "count": _as_int(suspension_stage.get("count")),
            "status": suspension_stage["status"],
        },
        "stages": stages,
        "message": message,
    }


class CoreIncrementalGenerateView(APIView):
    """POST /api/stocks/update/core-incremental/generate

    股票/指数/ETF/股票复权因子只生成队列任务，申万阶段启动现有异步采集。
    ``dry_run=1`` 只预览，不调用停牌或申万数据源，
    并且走库内快照快速路径（不扫 CSV 归档、不刷新外部 ETF 列表、不写库）。
    """

    def post(self, request):
        from db.db_pool import get_conn, put_conn

        dry_run = str(
            (request.data or {}).get("dry_run", request.query_params.get("dry_run", ""))
        ).lower() in ("1", "true", "yes")
        conn = None
        try:
            conn = get_conn()
            result = generate_core_incremental(conn=conn, dry_run=dry_run)
            return Response(result)
        except Exception as exc:  # noqa: BLE001
            logger.exception("[核心增量] 一键生成失败")
            return Response({
                "success": False,
                "message": f"核心增量生成失败：{exc}",
            }, status=500)
        finally:
            if conn:
                put_conn(conn)
