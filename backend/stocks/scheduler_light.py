"""轻量线程调度器，替代 django-q。

## 为什么替换

django-q 在本项目实际只承担两件事：

1. **定时触发**——只有交易日历每日同步与配置驱动的 CFG_* 两类。
2. **运行日志**——Task 表供前端任务监控页展示。

而真正的任务执行由自研的 QueueUpdateTask 线程池完成（django-q 调用的
run_config_job 只是往 MongoDB 写一条待处理记录）。为一个定时器与一张日志表
维持一个独立进程（qcluster）与整套依赖并不划算。

## 设计

- 单个后台线程按固定间隔轮询 ScheduledJob 表，到期则提交执行。
- 执行记录写入 TaskRun 表，字段与 django-q 的 Task 对齐，前端无需改动。
- 任务在**线程池**中执行，避免长任务阻塞调度循环（交易日历同步可能耗时较久）。

## 已知边界

- **不补跑错过的任务**。若机器在预定时间处于关机状态，该次不执行。原先
  django-q 的 catch_up 亦为 False，行为一致。
- **跨进程只跑一份**。调度线程随 Django 启动（AppConfig.ready），多 worker
  部署（如 gunicorn）下每个进程都会调用 start_scheduler。这里用一个进程级文件锁
  （fcntl.flock 非阻塞，见 start_scheduler/_acquire_process_lock）保证同一时刻只有
  一个进程真正运行调度线程；拿不到锁的进程安静退出（记一条 info 日志）。单进程/
  单实例下照常获得锁，行为与原先一致。
- 轮询间隔决定触发精度，见 POLL_INTERVAL_SECONDS。
"""

import json
import logging
import os
import threading
import traceback
from datetime import timedelta

from django.db import close_old_connections
from django.utils import timezone

logger = logging.getLogger(__name__)

# 调度循环的轮询间隔。定时任务通常按天触发，30 秒精度足够，
# 又不会因过于频繁而空耗数据库连接。
POLL_INTERVAL_SECONDS = 30

# 单次执行的最大并发，避免多个任务同时打满资源。
#
# 设为 4：池中既有 integrity_scan_job（自建 8 线程、17:00）、sw_akshare_job
# （18:00）这类耗时较久的同步任务，也有交易日历同步等短任务。原先 2 个 worker
# 时，两个长任务一旦同时在跑就会占满池，其它到期任务只能排队等待。4 个 worker
# 在保留「不无限并发」约束的同时，给短任务留出空位。调度语义（once/repeats、
# next_run 推进）不受此值影响。
MAX_WORKERS = 4

_scheduler_thread = None
_stop_event = threading.Event()
_executor = None
_lock = threading.Lock()
_started = False

# 跨进程调度锁的文件句柄。持有时表示本进程是唯一在调度的进程；非 None 即已持有。
# 由 start_scheduler 获取、stop_scheduler 释放。见 _acquire_process_lock。
_scheduler_lock_fh = None


def _scheduler_lock_path():
    """调度器跨进程锁文件路径（BASE_DIR/logs/scheduler.lock）。"""
    from django.conf import settings

    log_dir = getattr(settings, "LOG_DIR", None)
    if log_dir:
        return os.path.join(str(log_dir), "scheduler.lock")
    base = getattr(settings, "BASE_DIR", os.getcwd())
    return os.path.join(str(base), "logs", "scheduler.lock")


def _acquire_process_lock():
    """尝试获取跨进程调度锁（非阻塞）。

    成功返回 True 并持有文件句柄（存于 _scheduler_lock_fh），拿不到锁（另一进程
    已持有）返回 False。平台不支持 fcntl（如 Windows）或锁文件无法打开时，退回
    单进程语义返回 True——保守取舍：宁可多 worker 下重复调度，也不让单进程部署
    因锁文件问题起不来。
    """
    global _scheduler_lock_fh
    if _scheduler_lock_fh is not None:
        return True
    try:
        import fcntl
    except ImportError:
        logger.debug("平台不支持 fcntl，跳过跨进程调度锁")
        return True
    path = _scheduler_lock_path()
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fh = open(path, "a+")
    except OSError as exc:
        logger.warning("无法打开调度器锁文件 %s: %s（退回单进程语义）", path, exc)
        return True
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        # 已被其它进程持有：关闭句柄，交由调用方跳过启动
        fh.close()
        return False
    _scheduler_lock_fh = fh
    return True


def _release_process_lock():
    """释放跨进程调度锁（若本进程持有）。"""
    global _scheduler_lock_fh
    fh = _scheduler_lock_fh
    _scheduler_lock_fh = None
    if fh is None:
        return
    try:
        import fcntl

        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    except Exception:
        pass
    try:
        fh.close()
    except Exception:
        pass


def _resolve_callable(dotted_path):
    """按 'module.submodule:function' 或 'module.submodule.function' 解析可调用对象。"""
    if not dotted_path:
        raise ValueError("任务函数路径为空")
    if ":" in dotted_path:
        module_path, attr = dotted_path.split(":", 1)
    else:
        module_path, attr = dotted_path.rsplit(".", 1)
    module = __import__(module_path, fromlist=[attr])
    return getattr(module, attr)


def compute_next_run_for_daily(hhmmss: str, reference=None):
    """按 HH:MM:SS 计算下一次运行时间（本地时区）。

    原位于 stocks/tasks/scheduler.py，但那是纯时间计算、与任务包无依赖关系。
    放在本模块可避免调用方为了算一个时间而导入整个 stocks.tasks 包——后者会
    触发 download_daily 等模块的 `backend.` 前缀导入，对导入顺序敏感。
    """
    now = reference or timezone.now()
    try:
        hour, minute, second = [int(x) for x in hhmmss.split(':')]
    except Exception:
        hour, minute, second = 0, 0, 0
    today_run = now.replace(hour=hour, minute=minute, second=second, microsecond=0)
    if today_run > now:
        return today_run
    return today_run + timedelta(days=1)


def _compute_next_run(schedule_type, reference=None):
    """按调度类型计算下次运行时间。

    只支持项目实际用到的类型；django-q 的 minutes/hourly/weekly/monthly 等
    在当前代码中并未使用，故不实现，遇到即报错以免静默失效。
    """
    base = reference or timezone.now()
    if schedule_type == "daily":
        return base + timedelta(days=1)
    if schedule_type == "hourly":
        return base + timedelta(hours=1)
    if schedule_type == "minutes":
        return base + timedelta(minutes=1)
    if schedule_type == "once":
        # 一次性任务：本次触发后不再有下次（返回 None，由 _tick 置 enabled=False）。
        return None
    raise ValueError(f"不支持的调度类型: {schedule_type!r}")


def _record_run(job_name, func_path, args, kwargs):
    """写入一条「排队中」的运行记录，返回记录对象。"""
    from stocks.models import TaskRun

    return TaskRun.objects.create(
        name=job_name,
        func=func_path,
        args=json.dumps(args, ensure_ascii=False, default=str) if args else "",
        kwargs=json.dumps(kwargs, ensure_ascii=False, default=str) if kwargs else "",
    )


def _execute_job(job_id):
    """在后台线程中执行任务并回写结果。"""
    from stocks.models import TaskRun

    close_old_connections()
    try:
        run = TaskRun.objects.get(id=job_id)
    except TaskRun.DoesNotExist:
        logger.warning("任务记录已不存在 id=%s", job_id)
        return

    started_at = timezone.now()
    TaskRun.objects.filter(id=job_id).update(started=started_at)

    success = False
    result_text = ""
    try:
        func = _resolve_callable(run.func)
        args = json.loads(run.args) if run.args else []
        kwargs = json.loads(run.kwargs) if run.kwargs else {}
        outcome = func(*args, **kwargs)
        success = True
        result_text = "" if outcome is None else str(outcome)
    except Exception as exc:
        logger.exception("定时任务执行失败 name=%s", run.name)
        result_text = f"{type(exc).__name__}: {exc}\n{traceback.format_exc()[-800:]}"

    TaskRun.objects.filter(id=job_id).update(
        stopped=timezone.now(), success=success, result=result_text[:4000]
    )
    logger.info("定时任务完成 name=%s success=%s", run.name, success)


def _tick():
    """检查一次到期任务并提交执行。"""
    from stocks.models import ScheduledJob

    now = timezone.now()
    due = list(
        ScheduledJob.objects.filter(enabled=True, next_run__lte=now).order_by("next_run")
    )
    for job in due:
        try:
            args = json.loads(job.args) if job.args else []
            kwargs = {}
            run = _record_run(job.name, job.func, args, kwargs)
            if _executor is not None:
                _executor.submit(_execute_job, run.id)

            # 先推进 next_run 再执行，避免长任务导致同一调度被反复触发
            next_run = _compute_next_run(job.schedule_type, now)
            repeats = job.repeats
            if repeats != -1:
                repeats = max(0, repeats - 1)
            # next_run 为 None（如 once 类型）或 repeats 归零时不再启用。
            ScheduledJob.objects.filter(id=job.id).update(
                last_run=now,
                next_run=next_run if repeats != 0 else None,
                repeats=repeats,
                enabled=(next_run is not None and repeats != 0),
            )
            logger.info("已触发定时任务 name=%s 下次=%s", job.name, next_run)
        except Exception:
            logger.exception("触发定时任务失败 name=%s", job.name)
            # 出错时也推进时间，避免坏任务卡住整个循环
            ScheduledJob.objects.filter(id=job.id).update(
                next_run=now + timedelta(minutes=10)
            )


def _loop():
    """调度主循环。"""
    logger.info("轻量调度器已启动，轮询间隔 %s 秒", POLL_INTERVAL_SECONDS)
    while not _stop_event.is_set():
        try:
            close_old_connections()
            _tick()
        except Exception:
            logger.exception("调度循环异常")
        _stop_event.wait(POLL_INTERVAL_SECONDS)
    logger.info("轻量调度器已停止")


def start_scheduler():
    """启动调度线程（幂等）。由 AppConfig.ready() 调用。

    多 worker 部署时只有拿到跨进程文件锁的进程会真正启动调度线程，其余进程记一条
    info 日志后安静退出，避免重复触发同一批定时任务。
    """
    global _scheduler_thread, _executor, _started

    with _lock:
        if _started and _scheduler_thread and _scheduler_thread.is_alive():
            return False
        # 跨进程互斥：拿不到锁说明另一进程已在调度，本进程不启动
        if not _acquire_process_lock():
            logger.info("未获取到调度器进程锁，跳过启动（应由持有锁的进程调度）")
            return False
        from concurrent.futures import ThreadPoolExecutor

        _executor = ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix="sched-job")
        _stop_event.clear()
        _scheduler_thread = threading.Thread(target=_loop, daemon=True, name="scheduler-light")
        _scheduler_thread.start()
        _started = True
        return True


def stop_scheduler(timeout=5):
    """停止调度线程（用于测试与优雅退出）。"""
    global _started, _executor, _scheduler_thread
    with _lock:
        _stop_event.set()
        thread = _scheduler_thread
        _started = False
        if _executor is not None:
            # cancel_futures=True：丢弃尚未开始执行的任务，避免停机后线程池
            # 仍把排队任务跑完（wait=False 本就不等待已提交任务）。
            _executor.shutdown(wait=False, cancel_futures=True)
            _executor = None
    if thread and thread.is_alive():
        thread.join(timeout=timeout)
    with _lock:
        # 线程已停止后复位句柄，否则 is_running() 会一直看到这个已结束的线程。
        # 仅在句柄未被 start_scheduler 换成新线程时才清空，避免误清新线程。
        if _scheduler_thread is thread:
            _scheduler_thread = None
    # 释放跨进程锁，使本进程之后（或其它进程）能再次获得调度权
    _release_process_lock()


def is_running():
    return bool(_scheduler_thread and _scheduler_thread.is_alive())


def register_job(name, func, schedule_type="daily", next_run=None, repeats=-1,
                 args=None, enabled=True):
    """注册或更新一个定时任务。同名任务会被更新而非重复创建。

    首次注册时若未指定 next_run，按调度类型从当前时间推算。
    """
    from stocks.models import ScheduledJob

    now = timezone.now()
    defaults = {
        "func": func,
        "schedule_type": schedule_type,
        "repeats": repeats,
        "enabled": enabled,
        "args": json.dumps(args, ensure_ascii=False) if args else "",
    }
    job, created = ScheduledJob.objects.get_or_create(name=name, defaults={
        **defaults,
        "next_run": next_run or _compute_next_run(schedule_type, now),
    })
    if not created:
        # 已存在则只更新定义，不重置 next_run——否则每次启动都会推迟执行
        ScheduledJob.objects.filter(id=job.id).update(**defaults)
        job.refresh_from_db()
    return job


def trigger_now(name, func, args=None, kwargs=None):
    """立即在后台执行一次任务，返回 TaskRun 记录。

    供手工触发使用（如前端「立即同步交易日历」）。与定时触发共用同一套执行
    与记录逻辑，因此任务监控页能看到这些手工触发的记录。

    调用方需自行判断是否已有同类任务在跑（见 has_active_run）。
    """
    global _executor

    run = _record_run(name, func, args or [], kwargs or {})

    # 调度器未启动时（例如仅跑单元测试）退化为同步执行，避免任务被静默丢弃
    if _executor is None:
        logger.warning("调度器未启动，任务 %s 改为同步执行", name)
        _execute_job(run.id)
        return run

    _executor.submit(_execute_job, run.id)
    return run


def has_active_run(func):
    """是否存在该函数的排队中或运行中记录。"""
    from stocks.models import TaskRun

    return TaskRun.objects.filter(
        func=func, stopped__isnull=True
    ).exists()
