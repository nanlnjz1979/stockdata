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

logger = logging.getLogger(__name__)
# 同步任务的函数路径与展示名；TaskRun.func 以此筛选本任务的历次记录
SYNC_FUNCTION = "stocks.tasks.trading_calendar.sync_trading_calendar_job"
SYNC_TASK_NAME = "手动同步交易日历"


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
