"""轻量线程调度器，替代 django-q。

## 为什么替换

django-q 在本项目实际只承担两件事：

1. **定时触发**——只有交易日历每日同步与配置驱动的 CFG_* 两类。
2. **运行日志**——Task 表供前端任务监控页展示。

而真正的任务执行由自研的 QueueUpdateTask 线程池完成（django-q 调用的
run_config_job 只是往 SQLite 写一条待处理记录）。为一个定时器与一张日志表
维持一个独立进程（qcluster）与整套依赖并不划算。

## 设计

- 单个后台线程按固定间隔轮询 ScheduledJob 表，到期则提交执行。
- 执行记录写入 TaskRun 表，字段与 django-q 的 Task 对齐，前端无需改动。
- 任务在**线程池**中执行，避免长任务阻塞调度循环（交易日历同步可能耗时较久）。

## 已知边界

- **错过的任务在下次启动时补跑一次**。`register_job` 重新注册时保留原
  `next_run`（否则每次重启都会把执行时间往后推），而 `_tick` 只判断
  `next_run <= now`。因此若进程在预定时刻未运行，重启后该任务会立即执行一次，
  随后推进到下一个周期。补跑是刻意保留的：日频数据更新若因重启被跳过，当天数据
  会一直缺到第二天；且现有任务（增量生成、申万更新、巡检）都是幂等的，补跑不会
  产生重复数据。原先 django-q 的 catch_up 为 False，与本实现不同。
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
import sys
import threading
import traceback
from datetime import timedelta

from django.db import close_old_connections
from django.utils import timezone

from stocks.job_context import current_task_run_id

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
_starting = False

# 跨进程调度锁的文件句柄。持有时表示本进程是唯一在调度的进程；非 None 即已持有。
# 由 start_scheduler 获取、stop_scheduler 释放。见 _acquire_process_lock。
_scheduler_lock_fh = None

# 调度循环连续失败多少次算「熔断」。单次失败可能只是数据库短暂忙，
# 连续失败通常意味着连接层已经坏了（2026-10-20 那次是 SQLite WAL 打不开，
# 每 30 秒重试一次、连错 13 小时，日志刷了 1596 份 traceback 却没人发现）。
FAILURE_THRESHOLD = 3

# TaskRun.result 的写入上限；摘要文本也要守这个上限，避免 result 字段超长。
_MAX_RESULT_TEXT = 4000

# 失败后的退避上限。指数退避到 5 分钟就够：真有长期故障时既不会刷爆日志，
# 恢复后也能在一个周期内重新跟上。
MAX_BACKOFF_SECONDS = 300

_health_lock = threading.Lock()
_health = {
    "state": "ok",                 # ok | degraded | failed
    "consecutive_failures": 0,
    "total_failures": 0,
    "last_error": None,
    "last_error_at": None,
    "last_success_at": None,
    "last_tick_at": None,
}

# 僵尸记录清理不能只在启动时执行：如果启动时记录尚未达到阈值，而进程之后
# 长期不重启，旧进程遗留的「运行中」记录会永久不结束。每小时检查一次既能让
# 记录在超过阈值后自动收敛，也避免每 30 秒都产生一次数据库写查询。
STALE_CLEANUP_INTERVAL = timedelta(hours=1)
_stale_cleanup_lock = threading.Lock()
_last_stale_cleanup_at = None


def _reset_health():
    """启动调度线程时把健康状态清零（模块级状态，测试间也要复位）。"""
    with _health_lock:
        _health.update(
            state="ok", consecutive_failures=0, total_failures=0,
            last_error=None, last_error_at=None,
            last_success_at=None, last_tick_at=None,
        )


def _mark_tick_success(now):
    """一次轮询正常完成。"""
    with _health_lock:
        if _health["state"] != "ok":
            logger.warning(
                "[调度器] 已恢复（此前连续失败 %d 次）", _health["consecutive_failures"]
            )
        _health.update(
            state="ok", consecutive_failures=0,
            last_success_at=now, last_tick_at=now,
        )


def _mark_tick_failure(now, exc):
    """一次轮询失败，返回是否应该打印完整 traceback。

    只在第 1 次和之后每 10 次打 traceback，其余打一行摘要——否则一个坏连接会把
    日志刷满，反而把真正的信息埋掉。
    """
    with _health_lock:
        _health["consecutive_failures"] += 1
        _health["total_failures"] += 1
        _health["last_error"] = f"{type(exc).__name__}: {exc}"
        _health["last_error_at"] = now
        _health["last_tick_at"] = now
        failures = _health["consecutive_failures"]
        _health["state"] = "failed" if failures >= FAILURE_THRESHOLD else "degraded"
    verbose = failures == 1 or failures % 10 == 0
    if verbose:
        logger.exception(
            "[调度器] 轮询失败（连续第 %d 次，状态=%s）", failures, _health["state"]
        )
    else:
        logger.warning(
            "[调度器] 轮询失败（连续第 %d 次）：%s", failures, _health["last_error"]
        )
    return verbose


def _discard_connections():
    """丢掉本线程已建立的数据库连接，下次用全新连接重试。

    ``close_old_connections()`` 只在 ``CONN_MAX_AGE`` 过期或连接被标记为不可用时
    才关；而 SQLite 的失败未必能让 Django 感知到连接已坏——2026-10-21 的
    ``disk I/O error`` 就是典型：连接对象看着还好，底层 ``-shm`` 映射已经废了，
    于是每一轮都用同一个坏连接报同样的错。轮询失败后强制重建，故障才有自愈机会。
    """
    from django.db import connections

    for conn in connections.all(initialized_only=True):
        try:
            conn.close()
        except Exception:
            logger.debug("[调度器] 关闭数据库连接失败", exc_info=True)


def _next_wait_seconds():
    """按连续失败次数算下一次轮询间隔：成功时是常规间隔，失败时指数退避。"""
    with _health_lock:
        failures = _health["consecutive_failures"]
    if not failures:
        return POLL_INTERVAL_SECONDS
    return min(POLL_INTERVAL_SECONDS * (2 ** (failures - 1)), MAX_BACKOFF_SECONDS)


def get_health():
    """调度器健康快照，供 /api/tasks/monitor 与前端状态页使用。

    ``thread_alive`` 为 False 且 ``holds_lock`` 为 False 表示本进程没有调度线程
    （多 worker 部署下由持锁进程调度，属于正常；单进程下则意味着调度器没起来）。
    """
    from django.utils import timezone as _tz

    with _health_lock:
        snapshot = dict(_health)
    snapshot["poll_interval_seconds"] = POLL_INTERVAL_SECONDS
    snapshot["failure_threshold"] = FAILURE_THRESHOLD
    snapshot["thread_alive"] = bool(_scheduler_thread and _scheduler_thread.is_alive())
    snapshot["holds_lock"] = _scheduler_lock_fh is not None
    snapshot["next_wait_seconds"] = _next_wait_seconds()
    now = _tz.now()
    last_success = snapshot.get("last_success_at")
    snapshot["seconds_since_success"] = (
        int((now - last_success).total_seconds()) if last_success else None
    )
    return snapshot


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


# 「错过」的判定容差：调度循环每 30 秒轮询一次，next_run 刚过期几十秒属于正常，
# 启动时补跑也允许 next_run 停留在过去。超过一个周期还没被捡起来才算真错过。
MISSED_TOLERANCE = timedelta(minutes=5)


def next_run_after_execution(job, now=None):
    """执行一次后，按「计划定义」而不是「当前时刻」推算下一次运行。

    旧实现是 ``now + 1天``，于是补跑一次就把计划永久改到补跑时刻——库里 6 个
    内置计划曾全部漂到 21:17:37。这里优先用 job.schedule_time 还原固定时刻；
    老数据没有该字段时退回 next_run 的时分，效果相同。
    """
    now = now or timezone.now()
    if job.schedule_type == "once":
        # 一次性任务：本次触发后不再有下次（由 _tick 置 enabled=False）。
        return None

    if job.schedule_type == "daily":
        anchor = (job.schedule_time or "").strip()
        if not anchor and job.next_run is not None:
            anchor = job.next_run.strftime("%H:%M:%S")
        if anchor:
            return compute_next_run_for_daily(anchor, reference=now)

    period = _SCHEDULE_PERIODS.get(job.schedule_type)
    if period is None:
        raise ValueError(f"不支持的调度类型: {job.schedule_type!r}")
    # hourly/minutes：从原定时刻顺延，避免每次执行都往后挪一点
    base = job.next_run or now
    nxt = base + period
    while nxt <= now:
        nxt += period
    return nxt


# 各调度类型的一个完整周期。once 没有周期，只用容差兜底判断。
_SCHEDULE_PERIODS = {
    "minutes": timedelta(minutes=1),
    "hourly": timedelta(hours=1),
    "daily": timedelta(days=1),
}


def overdue_info(job, now=None):
    """返回 (逾期秒数, 原因)；未逾期返回 (0, "")。

    两个信号任一命中都算错过，缺一个就会漏掉 2026-10-20 那种情况：

    - ``next_run``：已过期超过一个周期，这一轮该跑却没被调度器捡起来。
    - ``last_run``：距上次执行（从未执行过则用创建时间）超过一个周期。即使
      next_run 已被重算到下一个时刻、表面看完全正常，也能看出中间整轮丢了——
      当天 16:30 的股票更新就是这样被静默跳过的。

    一次性计划只看 next_run：它本来就可能是几天后才执行，用「上次执行时间」
    判断会把正常等待中的任务误标成错过。
    """
    if not job.enabled:
        return 0, ""

    now = now or timezone.now()
    period = _SCHEDULE_PERIODS.get(job.schedule_type, MISSED_TOLERANCE)
    limit = (period + MISSED_TOLERANCE).total_seconds()

    if job.next_run is not None:
        lag = (now - job.next_run).total_seconds()
        if lag > limit:
            return int(lag), "next_run"

    if job.schedule_type not in _SCHEDULE_PERIODS:
        return 0, ""

    baseline = job.last_run or job.created_at
    if baseline is not None:
        idle = (now - baseline).total_seconds()
        if idle > limit:
            return int(idle), "last_run"
    return 0, ""


def overdue_jobs(now=None):
    """列出已错过至少一个周期的启用计划，按逾期时长从长到短。"""
    from stocks.models import ScheduledJob

    now = now or timezone.now()
    items = []
    for job in ScheduledJob.objects.filter(enabled=True):
        seconds, reason = overdue_info(job, now)
        if not seconds:
            continue
        items.append({
            "name": job.name,
            "schedule_type": job.schedule_type,
            "next_run": job.next_run,
            "last_run": job.last_run,
            "overdue_seconds": seconds,
            "overdue_reason": reason,
        })
    items.sort(key=lambda item: item["overdue_seconds"], reverse=True)
    return items


def log_overdue_jobs(now=None):
    """启动时逐条记录已错过的计划，返回条数。

    只记日志、不自动修正：next_run 已经过期时，下一次轮询本来就会补跑；把
    next_run 往前推才是真正丢掉执行的做法。这里负责让「静默跳过」可见。
    """
    items = overdue_jobs(now)
    for item in items:
        logger.warning(
            "[调度器] 计划已错过一个周期 name=%s type=%s reason=%s next_run=%s last_run=%s 逾期=%.1f小时",
            item["name"], item["schedule_type"], item["overdue_reason"],
            item["next_run"], item["last_run"], item["overdue_seconds"] / 3600.0,
        )
    if items:
        logger.warning("[调度器] 共 %d 条计划已错过至少一个周期，详见「任务状态」页调度列表", len(items))
    return len(items)


# 启动时清理僵尸执行记录：超过这个时长仍未写结束时间的，视为进程被杀。
# 取 12 小时：比最长的正常任务（全量装载、ETF 回填）还长一截，不会误杀。
STALE_RUN_HOURS = 12
STALE_RUN_MESSAGE = "任务被中断（进程重启或崩溃），可重新触发"


def close_interrupted_runs(now=None):
    """关闭上一进程留下的所有已开始、未结束运行记录。

    新调度进程拿到跨进程锁后，旧调度进程已经不可能继续写回结果。此时不能再
    使用 12 小时阈值等待：否则短任务会长时间显示“运行中”，并可能阻塞同名的
    手动触发。尚未开始的记录不在这里处理，由 ``_resume_queued_task_runs`` 恢复。
    """
    from stocks.models import TaskRun

    now = now or timezone.now()
    count = TaskRun.objects.filter(
        started__isnull=False,
        stopped__isnull=True,
    ).update(stopped=now, success=False, result=STALE_RUN_MESSAGE)
    if count:
        logger.warning("[调度器] 启动时清理了 %d 条中断执行记录", count)
    return count


def close_stale_runs(older_than_hours=STALE_RUN_HOURS, now=None):
    """把「运行中」但早已死掉的 TaskRun 标成失败，返回清理条数。

    执行结果由任务线程回写；进程被 Ctrl-C、崩溃或 autoreload 重启时那条记录会
    永远停在 ``stopped IS NULL``，前端任务页一直显示「运行中」，还会让
    ``ManualJobView`` 的「已有任务在跑」判断命中（虽然有按 func 的孤儿判死兜底，
    但那是逐条判断、只对自己那个 func 生效）。

    由启动流程和调度线程按固定间隔调用：僵尸记录通常伴随崩溃产生，但启动时
    尚未达到阈值的记录需要由后续周期检查继续收口。
    """
    from stocks.models import TaskRun

    now = now or timezone.now()
    cutoff = now - timedelta(hours=older_than_hours)
    count = TaskRun.objects.filter(
        started__isnull=False,
        stopped__isnull=True,
        created_at__lt=cutoff,
    ).update(stopped=now, success=False, result=STALE_RUN_MESSAGE)
    if count:
        logger.warning("[调度器] 清理了 %d 条僵尸执行记录（超过 %s 小时未结束）",
                       count, older_than_hours)
    return count


def _maybe_close_stale_runs(now=None):
    """按固定间隔清理僵尸执行记录；失败时等待下个间隔再重试。"""
    global _last_stale_cleanup_at

    now = now or timezone.now()
    with _stale_cleanup_lock:
        last = _last_stale_cleanup_at
        if last is not None and now - last < STALE_CLEANUP_INTERVAL:
            return 0
        try:
            count = close_stale_runs(now=now)
        except Exception:
            logger.exception("[调度器] 周期清理僵尸执行记录失败")
            return 0
        _last_stale_cleanup_at = now
        return count


def _record_run(job_name, func_path, args, kwargs):
    """写入一条「排队中」的运行记录，返回记录对象。"""
    from stocks.models import TaskRun

    return TaskRun.objects.create(
        name=job_name,
        func=func_path,
        args=json.dumps(args, ensure_ascii=False, default=str) if args else "",
        kwargs=json.dumps(kwargs, ensure_ascii=False, default=str) if kwargs else "",
    )


def _outcome_is_success(outcome):
    """按任务返回值判定成败。

    内置任务遵循「不抛异常、返回状态字符串」的约定：失败时返回 ``"failed: ..."``
    或 ``False``（见 auto_publish_job / integrity_scan_job / run_config_job 等）。
    调度器若只看「是否抛异常」，这些被任务自己吞掉的失败会被误记为成功。
    """
    if outcome is False:
        return False
    if isinstance(outcome, str) and outcome.strip().lower().startswith("failed"):
        return False
    return True


def _format_outcome_text(outcome) -> str:
    """把任务返回值转成写进 TaskRun.result 的可读文本。

    有些任务函数返回 dict（如 ETF 复权因子刷新返回
    ``{'started': True, 'codes': 1716, 'rows': 1453728, ...}``）。直接
    ``str(dict)`` 会得到 Python repr，前端会把原始 JSON 直接显示给用户看。
    这里把 dict 转成 ``key=value`` 摘要；其余类型保持 str() 行为不变。
    """
    if outcome is None:
        return ""
    if isinstance(outcome, dict):
        parts = []
        for key, value in outcome.items():
            if isinstance(value, (dict, list, tuple, set)):
                value = f"{len(value)} 项"
            parts.append(f"{key}={value}")
        text = " · ".join(parts)
        return text[:_MAX_RESULT_TEXT]
    return str(outcome)


def _claim_task_run(job_id, started_at=None):
    """原子领取一条排队任务；只有把 started 从 NULL 写成功的线程继续执行。"""
    from stocks.models import TaskRun

    started_at = started_at or timezone.now()
    return bool(
        TaskRun.objects.filter(
            id=job_id,
            started__isnull=True,
            stopped__isnull=True,
        ).update(started=started_at)
    )


def _mark_submission_failed(job_id, exc):
    """记录线程池提交失败，避免任务永久停在 queued。"""
    from stocks.models import TaskRun

    result = f"scheduler submit failed: {type(exc).__name__}: {exc}"
    updated = TaskRun.objects.filter(
        id=job_id,
        started__isnull=True,
        stopped__isnull=True,
    ).update(
        stopped=timezone.now(),
        success=False,
        result=result[:_MAX_RESULT_TEXT],
    )
    if updated:
        logger.error("任务提交到调度线程池失败 id=%s: %s", job_id, result)


def _submit_task_run(job_id):
    """在调度器锁内提交任务，返回 True/False；无线程池时返回 None。

    读取 executor、检查停止状态和调用 submit 必须处于同一个临界区，
    否则 stop_scheduler() 可能在读取 executor 后先关闭线程池，再让 submit
    抛出 ``cannot schedule new futures``。
    """
    global _executor

    submit_error = None
    with _lock:
        executor = _executor
        if executor is None:
            return None
        if _stop_event.is_set():
            submit_error = RuntimeError("scheduler is stopping")
        else:
            try:
                executor.submit(_execute_job, job_id)
                return True
            except Exception as exc:
                submit_error = exc

    _mark_submission_failed(job_id, submit_error)
    return False


def _execute_job(job_id, manage_connection=True):
    """执行任务并回写结果。

    ``manage_connection`` 只适用于独立后台线程。``trigger_now`` 在调度器未启动
    时会同步降级到调用方线程，此时不能关闭或丢弃调用方（通常是 Web 请求）的
    数据库连接，否则后续 ORM 操作会落在已经关闭的连接上。
    """
    from stocks.models import TaskRun

    if manage_connection:
        close_old_connections()
    if not _claim_task_run(job_id):
        logger.info("任务已被其他执行线程领取，跳过重复提交 id=%s", job_id)
        return

    try:
        run = TaskRun.objects.get(id=job_id)
    except TaskRun.DoesNotExist:
        logger.warning("任务记录已不存在 id=%s", job_id)
        return

    success = False
    result_text = ""
    try:
        func = _resolve_callable(run.func)
        args = json.loads(run.args) if run.args else []
        kwargs = json.loads(run.kwargs) if run.kwargs else {}
        token = current_task_run_id.set(run.id)
        try:
            outcome = func(*args, **kwargs)
        finally:
            current_task_run_id.reset(token)
        success = _outcome_is_success(outcome)
        result_text = _format_outcome_text(outcome)
    except Exception as exc:
        logger.exception("定时任务执行失败 name=%s", run.name)
        result_text = f"{type(exc).__name__}: {exc}\n{traceback.format_exc()[-800:]}"
        # 任务失败可能就是因为连接坏了；先丢掉再回写结果，否则下面这条 update
        # 会跟着一起失败，记录永远停在「处理中」。
        if manage_connection:
            _discard_connections()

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
            submitted = _submit_task_run(run.id)
            if submitted is None:
                _mark_submission_failed(
                    run.id, RuntimeError("scheduler executor is unavailable")
                )

            # 先推进 next_run 再执行，避免长任务导致同一调度被反复触发。
            # 用计划时刻推算（而不是 now+1天），补跑/延迟不会改变后续的执行时间。
            next_run = next_run_after_execution(job, now)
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
    """调度主循环。

    轮询失败时按连续失败次数指数退避（上限 MAX_BACKOFF_SECONDS），并把健康状态
    记在模块级 ``_health`` 里，由 ``get_health`` 暴露给监控接口。这样数据库连接
    层一旦坏掉，前端能直接看到「调度器异常」，而不是等某天的数据没更新才去翻日志。
    """
    logger.info("轻量调度器已启动，轮询间隔 %s 秒", POLL_INTERVAL_SECONDS)
    while not _stop_event.is_set():
        now = timezone.now()
        try:
            close_old_connections()
            _tick()
        except Exception as exc:
            _mark_tick_failure(now, exc)
            _discard_connections()
        else:
            _mark_tick_success(now)
            _maybe_close_stale_runs(now=now)
        _stop_event.wait(_next_wait_seconds())
    logger.info("轻量调度器已停止")


def _resume_pending_queue():
    """进程重启后把没跑完的队列接上。

    队列（``QueueUpdateTask`` 的线程池）活在 Web 进程里，进程一重启——包括 dev 模式
    保存 ``.py`` 触发的自动重载——线程就全没了，剩下的「待处理」任务不会有人捡，
    页面上看着像卡住。这里在调度器启动时补一次：有积压就重新拉起队列；
    ``_start_queue_update_thread`` 内部会先调 ``reconcile_queue_state()``，把上次
    残留的「处理中」回收成「待处理」。
    """
    from stocks.tasks import QtasksOrm
    from stocks.tasks.QueueUpdateTask import (
        _start_queue_update_thread,
        reconcile_queue_state,
    )

    # 先把上次残留的「处理中」回收成「待处理」（进程被杀时它们会永远停在中间态），
    # 再数积压。注意不能直接用 get_queue_performance()：新进程里它读的是内存态，
    # 永远是 0。
    reconcile_queue_state()
    pending = int(QtasksOrm.get_instance().count_tasks(status="待处理") or 0)
    if pending <= 0:
        return
    result = _start_queue_update_thread()
    if result.get("started"):
        logger.info("[调度器] 已接上未跑完的队列 待处理=%s", pending)
    else:
        logger.info("[调度器] 队列已在运行，无需恢复: %s", result.get("message"))


def _resume_queued_task_runs():
    """重新提交旧进程留下的排队记录，返回提交条数。"""
    from stocks.models import TaskRun

    with _lock:
        if _executor is None:
            return 0

    queued_ids = list(
        TaskRun.objects.filter(
            started__isnull=True,
            stopped__isnull=True,
        ).order_by("created_at", "id").values_list("id", flat=True)
    )
    submitted = 0
    for run_id in queued_ids:
        result = _submit_task_run(run_id)
        if result:
            submitted += 1
        elif result is None:
            # stop_scheduler() 只会在同一进程主动关闭调度器时出现；此时不再
            # 继续扫描，避免在关闭窗口内反复处理排队记录。
            break
    if submitted:
        logger.warning("[调度器] 已恢复排队任务 %d 条", submitted)
    return submitted

def start_scheduler():
    """启动调度线程（幂等）。由 AppConfig.ready() 调用。

    多 worker 部署时只有拿到跨进程文件锁的进程会真正启动调度线程，其余进程记一条
    info 日志后安静退出，避免重复触发同一批定时任务。
    """
    global _scheduler_thread, _executor, _started, _starting, _last_stale_cleanup_at

    with _lock:
        if _started and _scheduler_thread and _scheduler_thread.is_alive():
            return False
        if _starting:
            return False
        # 跨进程互斥：拿不到锁说明另一进程已在调度，本进程不启动
        if not _acquire_process_lock():
            logger.info("未获取到调度器进程锁，跳过启动（应由持有锁的进程调度）")
            return False
        from concurrent.futures import ThreadPoolExecutor

        _executor = ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix="sched-job")
        _stop_event.clear()
        _reset_health()
        _last_stale_cleanup_at = None
        _starting = True
        executor = _executor

    # 启动恢复会访问数据库并提交线程池任务，不能在 _lock 内执行：恢复路径本身
    # 需要获取 _lock，且 stop_scheduler() 也必须能在恢复期间关闭线程池。
    try:
        # 只由持锁进程清理。拿到锁即说明旧调度进程已经退出；上一进程留下的
        # started-only 记录应立即收口，不能等 12 小时阈值。
        try:
            close_interrupted_runs(now=timezone.now())
        except Exception:
            logger.exception("[调度器] 启动时清理中断执行记录失败")
        # 上一次进程可能在写入 TaskRun 后、线程开始执行前退出。只有持锁进程
        # 可以恢复这些记录，否则多 worker 部署会重复执行同一任务。
        try:
            _resume_queued_task_runs()
        except Exception:
            logger.exception("[调度器] 恢复排队任务失败")
        # 只有持锁进程负责恢复队列，否则多进程部署下每个进程都会去拉一次
        try:
            _resume_pending_queue()
        except Exception:
            logger.exception("[调度器] 恢复未完成的队列失败")

        with _lock:
            # stop_scheduler() 可能在恢复期间已经接管并关闭了 executor。
            if _executor is not executor or _stop_event.is_set():
                return False
            _scheduler_thread = threading.Thread(
                target=_loop, daemon=True, name="scheduler-light"
            )
            _scheduler_thread.start()
            _started = True
            return True
    finally:
        with _lock:
            _starting = False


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
        if thread.is_alive():
            logger.warning("[调度器] 停止等待超时，调度线程仍未退出")
            frame = sys._current_frames().get(thread.ident)
            if frame is not None:
                traceback.print_stack(frame)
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
                 args=None, enabled=True, schedule_time=None):
    """注册或更新一个定时任务。同名任务会被更新而非重复创建。

    首次注册时若未指定 next_run，按调度类型从当前时间推算。

    ``schedule_time`` 是每日计划的固定时刻。已存在的行只有在时刻本身变化时才
    重排 next_run——否则每次启动都会推迟执行；反过来，内置计划被补跑改到别的
    时刻后，下一次启动会凭它校正回配置里写的时间。
    """
    from stocks.models import ScheduledJob

    now = timezone.now()
    defaults = {
        "func": func,
        "schedule_type": schedule_type,
        "repeats": repeats,
        "enabled": enabled,
        "args": json.dumps(args, ensure_ascii=False) if args else "",
        "schedule_time": (schedule_time or "").strip(),
    }
    job, created = ScheduledJob.objects.get_or_create(name=name, defaults={
        **defaults,
        "next_run": next_run or (
            compute_next_run_for_daily(defaults["schedule_time"], now)
            if defaults["schedule_time"] else _compute_next_run(schedule_type, now)
        ),
    })
    if not created:
        # 已存在则只更新定义，不重置 next_run——否则每次启动都会推迟执行
        ScheduledJob.objects.filter(id=job.id).update(**defaults)
        job.refresh_from_db()
        if defaults["schedule_time"] and job.next_run is not None:
            current = job.next_run.strftime("%H:%M:%S")
            if current != defaults["schedule_time"]:
                # 计划时刻变了（含历史漂移）：重排到下一个该时刻
                job.next_run = compute_next_run_for_daily(defaults["schedule_time"], now)
                job.save(update_fields=["next_run"])
    return job


def trigger_now(name, func, args=None, kwargs=None):
    """立即在后台执行一次任务，返回 TaskRun 记录。

    供手工触发使用（如前端「立即同步交易日历」）。与定时触发共用同一套执行
    与记录逻辑，因此任务监控页能看到这些手工触发的记录。

    调用方需自行判断是否已有同类任务在跑（见 has_active_run）。
    """
    run = _record_run(name, func, args or [], kwargs or {})

    # 调度器未启动时（例如仅跑单元测试）退化为同步执行，避免任务被静默丢弃
    submitted = _submit_task_run(run.id)
    if submitted is None:
        logger.warning("调度器未启动，任务 %s 改为同步执行", name)
        _execute_job(run.id, manage_connection=False)

    return run


def trigger_in_thread(name, func, args=None, kwargs=None):
    """不依赖调度线程池，直接在后台线程执行一次并记录 TaskRun。

    与 ``trigger_now`` 的区别：本进程没有调度线程时（多进程部署里没拿到文件锁的
    那个，runserver 的 autoreload 下很常见），``trigger_now`` 会退化成同步执行，
    把调用方一直阻塞到任务跑完。Web 请求里的手动触发不能这么干——ETF 一次要跑
    几分钟，浏览器早超时了。
    """
    run = _record_run(name, func, args or [], kwargs or {})
    threading.Thread(
        target=_execute_job, args=(run.id,), daemon=True, name=f"manual-job-{run.id}",
    ).start()
    return run


def has_active_run(func):
    """是否存在该函数的排队中或运行中记录。"""
    from stocks.models import TaskRun

    return TaskRun.objects.filter(
        func=func, stopped__isnull=True
    ).exists()
