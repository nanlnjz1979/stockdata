"""交易日历同步接口（查询状态 / 触发同步）。

路由：``GET|POST /api/stocks/trading-calendar``。同步任务由 scheduler_light
调度、记录落在 ``stocks.models.TaskRun``；本视图只读取快照状态与最近任务，
不直接执行同步逻辑。
"""

import logging

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from db.db_pool import get_conn, put_conn
from stocks.models import TaskRun
from stocks.scheduler_light import trigger_now
from stocks.trading_calendar import (
    calendar_error_message,
    get_calendar_snapshot_info,
    serialize_calendar_task,
)

from stocks.trading_calendar import (
    CalendarArgumentError,
    CalendarOutOfCoverage,
    CalendarSnapshotChanged,
    CalendarSyncError,
    get_calendar_days,
)

logger = logging.getLogger(__name__)
# 同步任务的函数路径与展示名；TaskRun.func 以此筛选本任务的历次记录
SYNC_FUNCTION = "stocks.tasks.trading_calendar.sync_trading_calendar_job"
SYNC_TASK_NAME = "手动同步交易日历"

CONTRACT_VERSION = "1.0.0"


class TradingCalendarDaysView(APIView):
    """逐日交易日历只读查询（供 Helix 模拟器消费，私网访问）。

    GET /api/stocks/trading-calendar/days?market=CN_A&start=YYYY-MM-DD&end=YYYY-MM-DD[&snapshotId=...]

    返回合同版本、快照元信息与区间内每个自然日一条的日历。参数非法 400，超出覆盖 422，
    快照冲突 409，无快照或查询失败 503；不暴露 ClickHouse 表名与数据库对象。
    """

    def get(self, request):
        market = request.query_params.get("market", "CN_A")
        start = request.query_params.get("start")
        end = request.query_params.get("end")
        snapshot_id = request.query_params.get("snapshotId")
        if snapshot_id == "":
            snapshot_id = None
        try:
            result = get_calendar_days(
                market=market, start=start, end=end, snapshot_id=snapshot_id)
        except CalendarArgumentError as exc:
            return Response(_error(CONTRACT_VERSION, "INVALID_ARGUMENT", str(exc)),
                            status=status.HTTP_400_BAD_REQUEST)
        except CalendarOutOfCoverage as exc:
            return Response(_error(CONTRACT_VERSION, "TRADING_CALENDAR_OUT_OF_COVERAGE", str(exc)),
                            status=status.HTTP_422_UNPROCESSABLE_ENTITY)
        except CalendarSnapshotChanged as exc:
            return Response(_error(CONTRACT_VERSION, "TRADING_CALENDAR_SNAPSHOT_CHANGED", str(exc)),
                            status=status.HTTP_409_CONFLICT)
        except CalendarSyncError as exc:
            logger.warning("交易日历逐日查询失败: %s", exc)
            return Response(_error(CONTRACT_VERSION, "TRADING_CALENDAR_UNAVAILABLE", str(exc)),
                            status=status.HTTP_503_SERVICE_UNAVAILABLE)
        except Exception:
            logger.exception("交易日历逐日查询未预期失败")
            return Response(_error(CONTRACT_VERSION, "TRADING_CALENDAR_UNAVAILABLE", "交易日历暂不可用"),
                            status=status.HTTP_503_SERVICE_UNAVAILABLE)

        return Response({
            "contractVersion": CONTRACT_VERSION,
            "success": True,
            "market": market,
            "snapshotId": result["snapshot_id"],
            "coverageStart": result["coverage_start"],
            "coverageEnd": result["coverage_end"],
            "publishedAt": result["published_at"],
            "days": result["days"],
        })


def _error(contract_version, code, message):
    return {
        "contractVersion": contract_version,
        "success": False,
        "code": code,
        "message": message,
    }


class TradingCalendarView(APIView):
    """交易日历快照状态 + 最近一次同步任务。

    GET  /api/stocks/trading-calendar   读取快照与最近任务（可选 ?task_id=）
    POST /api/stocks/trading-calendar   触发一次同步；已有排队/运行中的任务则直接返回

    快照读取失败不抛错，改由 ``calendar_error`` 字段回传，供前端提示。
    """

    def get(self, request):
        calendar = None
        calendar_error = None
        conn = None
        try:
            conn = get_conn()
            calendar = get_calendar_snapshot_info(conn)
        except Exception as exc:
            calendar_error = calendar_error_message(exc)
            logger.warning("读取交易日历快照状态失败: %s", calendar_error)
        finally:
            if conn:
                put_conn(conn)

        task_id = request.query_params.get("task_id")
        # serialize_calendar_task 依赖 stopped/started/success/id/result 属性，
        # TaskRun 与 django-q 的 Task 同名同义，可直接复用其序列化逻辑
        tasks = TaskRun.objects.filter(func=SYNC_FUNCTION)
        task = None
        if task_id:
            # TaskRun.id 是整型主键；非数字 task_id 直接过滤会抛 ValueError，
            # 这里兜底为「查不到」，由下方逻辑回传 queued 占位而非 500
            try:
                task = tasks.filter(id=int(task_id)).first()
            except (TypeError, ValueError):
                task = None
        else:
            task = tasks.order_by("-id").first()
        task_status = serialize_calendar_task(task)
        if task_id and task_status is None:
            task_status = {
                "id": task_id,
                "status": "queued",
                "started": None,
                "stopped": None,
                "result": None,
            }
        return Response({
            "success": True,
            "calendar": calendar,
            "calendar_error": calendar_error,
            "task": task_status,
        })

    def post(self, request):
        active = TaskRun.objects.filter(
            func=SYNC_FUNCTION,
            stopped__isnull=True,
        ).order_by("-id").first()
        if active:
            return Response({
                "success": True,
                "task": serialize_calendar_task(active),
                "message": "交易日历同步任务已在运行或排队",
            }, status=status.HTTP_202_ACCEPTED)

        try:
            run = trigger_now(SYNC_TASK_NAME, SYNC_FUNCTION)
        except Exception as exc:
            logger.exception("提交交易日历同步任务失败")
            return Response({
                "success": False,
                "message": f"同步任务未能提交: {exc}",
            }, status=status.HTTP_503_SERVICE_UNAVAILABLE)
        return Response({
            "success": True,
            "task_id": str(run.id),
            "message": "交易日历同步任务已排队",
        }, status=status.HTTP_202_ACCEPTED)
