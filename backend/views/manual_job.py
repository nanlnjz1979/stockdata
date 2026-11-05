"""手动触发调度任务的通用视图。

ETF 采集、数据集发布这类「点一下就在后台跑一次」的入口，逻辑是同一套：

- GET 查最近一次（或指定）执行记录；
- POST 触发一次，已有排队/运行中的记录时不重复触发；
- 进程被重启/杀掉后留下的孤儿记录要能自己判死，否则界面会一直卡在「采集中」；
- 触发本身不能阻塞 HTTP 请求——这些任务动辄几分钟。

抽成基类是为了让上面这些细节只写一份。子类只需给出任务函数路径与展示名。
"""

import json
import logging

from django.utils import timezone
from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

logger = logging.getLogger(__name__)

# 任务被中断时写进 TaskRun.result 的说明，前端直接展示
INTERRUPTED_MESSAGE = "中断：进程退出或超时，未写入结果"

# 超过这个时长还没有结束时间，一律视为孤儿记录（正常任务都在分钟级）
STALE_RUN_SECONDS = 60 * 60

# 手动触发的记录只由本进程启动，所以「记录在跑、本进程却没在跑」且过了这个
# 宽限期，基本可以断定进程被重启过。宽限期留给记录刚创建、执行线程尚未把
# 运行标志置位的瞬间。
MANUAL_ORPHAN_GRACE_SECONDS = 180


def serialize_run(run):
    """把 TaskRun 压成前端需要的最小结构；无记录返回 None。"""
    if run is None:
        return None
    progress = None
    if run.progress:
        try:
            progress = json.loads(run.progress)
        except (TypeError, ValueError):
            progress = None
    return {
        "id": run.id,
        "status": run.status,  # queued / running / success / failed
        "started": run.started.isoformat() if run.started else None,
        "stopped": run.stopped.isoformat() if run.stopped else None,
        "result": run.result or None,
        "progress": progress,
        "progressUpdatedAt": (
            run.progress_updated_at.isoformat()
            if run.progress_updated_at else None
        ),
    }


class ManualJobView(APIView):
    """手动触发一个调度任务的基类。

    子类必须设置 ``job_func``（TaskRun.func，也是调度器解析的函数路径）与
    ``job_name``（TaskRun.name，展示用）。可选设置 ``running_check``：返回
    本进程内该任务是否正在执行，用于更早判定孤儿记录；不提供时只按超时判断。
    """

    job_func = None
    job_name = None
    running_check = None

    def job_arguments(self, request):
        """返回 (args, kwargs) 传给任务函数；默认无参数。

        子类可以读请求体/查询参数把「回填起点」之类的设置带进任务。参数会被
        写进 TaskRun.args/kwargs，所以必须能 JSON 序列化。
        """
        return [], {}

    def validation_error(self, request):
        """提交前的参数校验；返回说明字符串则直接 400，不留下注定失败的任务记录。

        默认不校验。子类（如恢复页全量装载）要检查路径/表名时覆盖它。
        """
        return None

    def extra_payload(self, request):
        """附加在 GET / POST 响应里的字段；默认没有。

        用于把任务进度这类「不在 TaskRun 里」的状态带给前端。
        """
        return {}

    def orphan_reason(self, run, now=None):
        """这条「运行中」的记录是不是已经死了；是则返回说明，否则 None。"""
        started = run.started or run.created_at
        if started is None:
            return None
        age = ((now or timezone.now()) - started).total_seconds()
        if age > STALE_RUN_SECONDS:
            return INTERRUPTED_MESSAGE
        if (self.running_check is not None
                and run.name == self.job_name
                and age > MANUAL_ORPHAN_GRACE_SECONDS
                and not self.running_check()):
            return INTERRUPTED_MESSAGE
        return None

    def active_run(self):
        """当前排队/运行中的记录；把孤儿记录标失败后返回 None。"""
        from stocks.models import TaskRun

        run = TaskRun.objects.filter(
            func=self.job_func, stopped__isnull=True
        ).order_by("-id").first()
        if run is None:
            return None

        reason = self.orphan_reason(run)
        if reason:
            TaskRun.objects.filter(id=run.id).update(
                stopped=timezone.now(), success=False, result=reason,
            )
            logger.warning("清理孤儿任务记录 name=%s id=%s started=%s",
                           self.job_name, run.id, run.started)
            return None
        return run

    def get(self, request):
        from stocks.models import TaskRun

        runs = TaskRun.objects.filter(func=self.job_func).order_by("-id")
        task_id = request.query_params.get("task_id")
        run = None
        if task_id:
            # 非数字 task_id 直接过滤会抛 ValueError，兜底为「查不到」
            try:
                run = runs.filter(id=int(task_id)).first()
            except (TypeError, ValueError):
                run = None
        else:
            run = runs.first()

        task = serialize_run(run)
        # 已死但没写结束时间的记录：这里只改回报给前端的状态，不落库——GET 不该
        # 写数据；下一次 POST 会把它标成失败并重新开始。
        if run is not None and run.stopped is None:
            reason = self.orphan_reason(run)
            if reason:
                task["status"] = "failed"
                task["result"] = reason
        return Response({"success": True, "task": task, **self.extra_payload(request)})

    def post(self, request):
        from stocks import scheduler_light

        error = self.validation_error(request)
        if error:
            return Response({"success": False, "message": error},
                            status=status.HTTP_400_BAD_REQUEST)

        active = self.active_run()
        if active:
            return Response({
                "success": True,
                "task": serialize_run(active),
                "message": f"{self.job_name}已在运行或排队",
                **self.extra_payload(request),
            }, status=status.HTTP_202_ACCEPTED)

        # 参数在提交前算好：日期不合法时直接 400，不留下一条注定失败的任务记录
        args, kwargs = self.job_arguments(request)
        try:
            if scheduler_light.is_running():
                # 有调度线程池：提交进去，请求立刻返回
                run = scheduler_light.trigger_now(self.job_name, self.job_func, args, kwargs)
            else:
                # 本进程没有调度线程（autoreload 的父进程持着锁时很常见）：
                # trigger_now 会退化成同步执行，把 HTTP 请求卡到任务跑完，
                # 所以这里自己起一个后台线程
                run = scheduler_light.trigger_in_thread(self.job_name, self.job_func, args, kwargs)
        except Exception as exc:
            logger.exception("提交任务失败 name=%s", self.job_name)
            return Response({
                "success": False,
                "message": f"任务未能提交: {exc}",
            }, status=status.HTTP_503_SERVICE_UNAVAILABLE)

        # 同步执行的分支会已跑完，刷新后才能拿到终态
        try:
            run.refresh_from_db()
        except Exception:
            pass
        return Response({
            "success": True,
            "task_id": str(run.id),
            "task": serialize_run(run),
            "message": f"{self.job_name}已排队",
            **self.extra_payload(request),
        }, status=status.HTTP_202_ACCEPTED)
