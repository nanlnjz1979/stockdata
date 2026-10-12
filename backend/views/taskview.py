"""任务监控接口。

数据源原为 django_q.models 的 Task / Schedule 表；改用 stocks.models 的
TaskRun / ScheduledJob（由 stocks/scheduler_light.py 维护）。响应结构与字段名
保持不变，前端无需改动。

状态取值与 django-q 一致：queued / running / success / failed。
"""

from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status
from django.utils import timezone
import logging
from stocks.models import ScheduledJob, TaskRun
from typing import List, Dict, Any


def get_task_status_display(task: TaskRun) -> str:
    """任务状态的中文显示名。"""
    return {
        'queued': '排队中',
        'running': '运行中',
        'success': '成功',
        'failed': '失败',
    }.get(task.status, '未知')


def get_schedule_type_display(schedule: ScheduledJob) -> str:
    """调度类型的中文显示名。"""
    return {
        'once': '一次性',
        'minutes': '每分钟',
        'hourly': '每小时',
        'daily': '每日',
    }.get(schedule.schedule_type, '未知')


def _serialize_task(task: TaskRun) -> Dict[str, Any]:
    """把 TaskRun 序列化成前端沿用的 django-q 字段结构（status 已转中文）。"""
    return {
        'id': task.id,
        'name': task.name or 'Unnamed Task',
        'func': task.func,
        'status': get_task_status_display(task),
        'started': task.started.isoformat() if task.started else None,
        'stopped': task.stopped.isoformat() if task.stopped else None,
        'priority': 0,
        'result': task.result or None,
    }


def get_all_tasks(status: str = None, limit: int = 100) -> List[Dict[str, Any]]:
    """获取任务列表，支持按状态过滤。

    status: 'success' / 'failed' / 'started' / 'queued'，与前端既有取值一致。
    """
    query = TaskRun.objects.all().order_by('-id')

    if status:
        if status == 'queued':
            query = query.filter(started=None, stopped=None)
        elif status == 'started':
            query = query.filter(started__isnull=False, stopped=None)
        elif status == 'success':
            query = query.filter(success=True)
        elif status == 'failed':
            query = query.filter(success=False, stopped__isnull=False)

    return [_serialize_task(task) for task in query[:limit]]


def get_recent_tasks(limit: int = 50) -> List[Dict[str, Any]]:
    """获取最近的任务。"""
    tasks = TaskRun.objects.order_by('-id')[:limit]
    result = []
    for task in tasks:
        result.append({
            'id': task.id,
            'name': task.name or 'Unnamed Task',
            'func': task.func,
            'status': get_task_status_display(task),
            'started': task.started.isoformat() if task.started else None,
            'stopped': task.stopped.isoformat() if task.stopped else None,
            'result': task.result or None,
        })
    return result


def get_all_schedules() -> List[Dict[str, Any]]:
    """获取所有定时任务。"""
    schedules = []
    for sched in ScheduledJob.objects.all().order_by('name'):
        if sched.repeats == -1:
            repeats_status = "无限重复"
        elif sched.repeats == 0:
            repeats_status = "已禁用"
        else:
            repeats_status = f"剩余{sched.repeats}次"

        if not sched.enabled:
            repeats_status = "已停用"

        schedules.append({
            'id': sched.id,
            'name': sched.name,
            'func': sched.func,
            'args': sched.args or None,
            'kwargs': None,
            'schedule_type': get_schedule_type_display(sched),
            'minutes': None,
            'repeats': sched.repeats,
            'repeats_status': repeats_status,
            'next_run': sched.next_run.isoformat() if sched.next_run else None,
            'last_run': sched.last_run.isoformat() if sched.last_run else None,
            'cluster': None,
        })
    return schedules


def get_task_statistics():
    """任务统计。"""
    return {
        'total': TaskRun.objects.count(),
        'queued': TaskRun.objects.filter(started=None, stopped=None).count(),
        'started': TaskRun.objects.filter(started__isnull=False, stopped=None).count(),
        'success': TaskRun.objects.filter(success=True).count(),
        'failed': TaskRun.objects.filter(success=False, stopped__isnull=False).count(),
        'schedules': ScheduledJob.objects.filter(enabled=True).count(),
    }


class TaskMonitorView(APIView):
    """任务统计。"""

    def get(self, request):
        logger = logging.getLogger(__name__)
        try:
            return Response({
                'success': True,
                'statistics': get_task_statistics(),
                'timestamp': timezone.now(),
            })
        except Exception:
            logger.exception("获取任务统计信息失败")
            return Response({
                'success': False,
                'error': '获取任务统计信息失败',
                'trace': None,
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class QTaskListView(APIView):
    """任务列表，支持状态过滤与条数限制。"""

    def get(self, request):
        logger = logging.getLogger(__name__)
        try:
            status_filter = request.GET.get('status', None)
            # limit 非法（非数字/空）时兜底为默认值，避免 int() 抛错被通用 except 吞成 500
            try:
                limit = int(request.GET.get('limit', 100))
            except (TypeError, ValueError):
                limit = 100
            limit = max(1, min(limit, 500))
            tasks = get_all_tasks(status=status_filter, limit=limit)
            return Response({'success': True, 'tasks': tasks, 'count': len(tasks)})
        except Exception:
            logger.exception("获取任务列表失败")
            return Response({
                'success': False,
                'error': '获取任务列表失败',
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class ScheduleListView(APIView):
    """调度任务列表。"""

    def get(self, request):
        logger = logging.getLogger(__name__)
        try:
            schedules = get_all_schedules()
            return Response({
                'success': True,
                'schedules': schedules,
                'count': len(schedules),
            })
        except Exception:
            logger.exception("获取调度任务列表失败")
            return Response({
                'success': False,
                'error': '获取调度任务列表失败',
                'trace': None,
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)


class RecentTasksView(APIView):
    """最近任务。"""

    def get(self, request):
        logger = logging.getLogger(__name__)
        try:
            # 同 QTaskListView：非法 limit 兜底为默认值而非 500
            try:
                limit = int(request.GET.get('limit', 50))
            except (TypeError, ValueError):
                limit = 50
            limit = max(1, min(limit, 200))
            tasks = get_recent_tasks(limit=limit)
            return Response({'success': True, 'tasks': tasks, 'count': len(tasks)})
        except Exception:
            logger.exception("获取最近任务失败")
            return Response({
                'success': False,
                'error': '获取最近任务失败',
                'trace': None,
            }, status=status.HTTP_500_INTERNAL_SERVER_ERROR)
