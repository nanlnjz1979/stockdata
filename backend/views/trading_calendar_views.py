import logging

from django_q.models import Task
from django_q.tasks import async_task
from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from db.db_pool import get_conn, put_conn
from stocks.trading_calendar import (
    calendar_error_message,
    get_calendar_snapshot_info,
    serialize_calendar_task,
)

logger = logging.getLogger(__name__)
SYNC_FUNCTION = "stocks.tasks.trading_calendar.sync_trading_calendar_job"


class TradingCalendarView(APIView):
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
        tasks = Task.objects.filter(func=SYNC_FUNCTION)
        task = tasks.filter(id=task_id).first() if task_id else tasks.order_by("-id").first()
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
        active = Task.objects.filter(
            func=SYNC_FUNCTION,
            stopped__isnull=True,
        ).order_by("-id").first()
        if active:
            return Response({
                "success": True,
                "task": serialize_calendar_task(active),
                "message": "交易日历同步任务已在运行或排队",
            }, status=status.HTTP_202_ACCEPTED)

        task_id = async_task(
            SYNC_FUNCTION,
            task_name="手动同步交易日历",
            save=True,
        )
        if not task_id:
            return Response({
                "success": False,
                "message": "同步任务未能进入队列",
            }, status=status.HTTP_503_SERVICE_UNAVAILABLE)
        return Response({
            "success": True,
            "task_id": str(task_id),
            "message": "交易日历同步任务已排队",
        }, status=status.HTTP_202_ACCEPTED)
