"""轻量调度器测试。

覆盖任务注册、立即触发、到期调度、状态推导与启停。调度器替代 django-q 的
定时与日志职责，故重点验证：执行结果被正确记录、next_run 正确推进、
失败不影响调度循环。
"""

import os
import shutil
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase, TransactionTestCase
from django.utils import timezone

from stocks import scheduler_light
from stocks.models import ScheduledJob, TaskRun
from stocks.tasks.scheduler import register_schedules


class TaskRunStatusTests(TestCase):
    def test_queued_when_not_started(self):
        run = TaskRun.objects.create(name="t", func="f")
        self.assertEqual(run.status, "queued")

    def test_running_when_started_not_stopped(self):
        run = TaskRun.objects.create(name="t", func="f", started=timezone.now())
        self.assertEqual(run.status, "running")

    def test_success_when_stopped_and_successful(self):
        now = timezone.now()
        run = TaskRun.objects.create(name="t", func="f", started=now, stopped=now, success=True)
        self.assertEqual(run.status, "success")

    def test_failed_when_stopped_and_unsuccessful(self):
        now = timezone.now()
        run = TaskRun.objects.create(name="t", func="f", started=now, stopped=now, success=False)
        self.assertEqual(run.status, "failed")


class ComputeNextRunTests(TestCase):
    def test_daily(self):
        base = timezone.now()
        self.assertEqual(scheduler_light._compute_next_run("daily", base),
                         base + timedelta(days=1))

    def test_hourly(self):
        base = timezone.now()
        self.assertEqual(scheduler_light._compute_next_run("hourly", base),
                         base + timedelta(hours=1))

    def test_unsupported_type_raises(self):
        # 不静默失败：django-q 的其他类型在本项目未使用，遇到即报错
        with self.assertRaises(ValueError):
            scheduler_light._compute_next_run("weekly")


class NextRunAfterExecutionTests(TestCase):
    """执行后必须按计划时刻推进，不能按「当前时刻 + 1 天」漂移。"""

    def _job(self, **kwargs):
        defaults = {
            "name": "J", "func": "builtins:print", "schedule_type": "daily",
            "next_run": timezone.now() - timedelta(minutes=1),
            "repeats": -1, "enabled": True,
        }
        defaults.update(kwargs)
        return ScheduledJob.objects.create(**defaults)

    def test_daily_keeps_schedule_time(self):
        job = self._job(schedule_time="03:00:00")
        nxt = scheduler_light.next_run_after_execution(job)
        self.assertEqual(nxt.strftime("%H:%M:%S"), "03:00:00")
        self.assertGreater(nxt, timezone.now())

    def test_daily_realigns_drifted_next_run(self):
        # 曾经漂到 21:17 的计划，凭 schedule_time 回到 03:00
        drifted = timezone.now().replace(hour=21, minute=17, second=37, microsecond=0)
        job = self._job(next_run=drifted, schedule_time="03:00:00")
        nxt = scheduler_light.next_run_after_execution(job)
        self.assertEqual(nxt.strftime("%H:%M:%S"), "03:00:00")

    def test_daily_without_schedule_time_falls_back_to_next_run_time(self):
        anchor = timezone.now().replace(hour=6, minute=30, second=0, microsecond=0) - timedelta(days=1)
        job = self._job(next_run=anchor)
        nxt = scheduler_light.next_run_after_execution(job)
        self.assertEqual(nxt.strftime("%H:%M:%S"), "06:30:00")

    def test_hourly_keeps_minute_offset(self):
        base = timezone.now().replace(minute=15, second=0, microsecond=0) - timedelta(hours=1)
        job = self._job(schedule_type="hourly", next_run=base, schedule_time="")
        nxt = scheduler_light.next_run_after_execution(job)
        self.assertEqual(nxt.minute, 15)

    def test_once_returns_none(self):
        job = self._job(schedule_type="once")
        self.assertIsNone(scheduler_light.next_run_after_execution(job))


class ResolveCallableTests(TestCase):
    def test_colon_syntax(self):
        func = scheduler_light._resolve_callable("builtins:len")
        self.assertIs(func, len)

    def test_dotted_syntax(self):
        func = scheduler_light._resolve_callable("builtins.len")
        self.assertIs(func, len)

    def test_missing_function_raises(self):
        with self.assertRaises(AttributeError):
            scheduler_light._resolve_callable("builtins:nope")

    def test_empty_path_raises(self):
        with self.assertRaises(ValueError):
            scheduler_light._resolve_callable("")


class RegisterJobTests(TestCase):
    def test_creates_job_with_next_run(self):
        job = scheduler_light.register_job("J1", "builtins:print", "daily")
        self.assertEqual(job.name, "J1")
        self.assertIsNotNone(job.next_run)
        self.assertTrue(job.enabled)

    def test_repeat_registration_updates_not_duplicates(self):
        scheduler_light.register_job("J1", "builtins:print", "daily")
        scheduler_light.register_job("J1", "builtins:len", "hourly")
        self.assertEqual(ScheduledJob.objects.filter(name="J1").count(), 1)
        job = ScheduledJob.objects.get(name="J1")
        self.assertEqual(job.func, "builtins:len")
        self.assertEqual(job.schedule_type, "hourly")

    def test_repeat_registration_preserves_next_run(self):
        job = scheduler_light.register_job("J1", "builtins:print", "daily")
        original = job.next_run
        # 再次注册不应推迟执行时间，否则每次重启都会顺延
        scheduler_light.register_job("J1", "builtins:print", "daily")
        job.refresh_from_db()
        self.assertEqual(job.next_run, original)

    def test_args_are_persisted(self):
        job = scheduler_light.register_job("J1", "builtins:print", args=["a", 1])
        self.assertEqual(job.args, '["a", 1]')

    def test_changed_schedule_time_realigns_next_run(self):
        # 历史漂移的行：下次启动按配置里的时刻校正回来
        drifted = timezone.now().replace(hour=21, minute=17, second=37, microsecond=0)
        ScheduledJob.objects.create(
            name="J1", func="builtins:print", schedule_type="daily",
            schedule_time="21:17:37", next_run=drifted, repeats=-1, enabled=True,
        )
        job = scheduler_light.register_job(
            "J1", "builtins:print", "daily",
            next_run=drifted, schedule_time="03:00:00",
        )
        self.assertEqual(job.schedule_time, "03:00:00")
        self.assertEqual(job.next_run.strftime("%H:%M:%S"), "03:00:00")

    def test_unchanged_schedule_time_keeps_next_run(self):
        job = scheduler_light.register_job(
            "J1", "builtins:print", "daily", schedule_time="03:00:00",
        )
        original = job.next_run
        again = scheduler_light.register_job(
            "J1", "builtins:print", "daily", schedule_time="03:00:00",
        )
        self.assertEqual(again.next_run, original)


class TriggerNowTests(TestCase):
    def test_synchronous_when_scheduler_not_started(self):
        # 调度器未启动时退化为同步执行，避免任务被静默丢弃
        run = scheduler_light.trigger_now("T", "builtins:len", args=[[1, 2, 3]])
        run.refresh_from_db()
        self.assertEqual(run.status, "success")
        self.assertEqual(run.result, "3")

    def test_failure_is_recorded_not_raised(self):
        run = scheduler_light.trigger_now("T", "builtins:does_not_exist")
        run.refresh_from_db()
        self.assertEqual(run.status, "failed")
        self.assertIn("AttributeError", run.result)

    def test_exception_in_func_is_recorded(self):
        run = scheduler_light.trigger_now("T", "builtins:int", args=["not-a-number"])
        run.refresh_from_db()
        self.assertEqual(run.status, "failed")
        self.assertIn("ValueError", run.result)

    @patch.object(scheduler_light, "_discard_connections")
    @patch.object(scheduler_light, "close_old_connections")
    def test_synchronous_fallback_keeps_caller_connection(
        self, close_old_connections, discard_connections
    ):
        """同步降级在请求线程执行，不能关闭请求连接。"""
        run = scheduler_light.trigger_now(
            "T", "builtins:int", args=["not-a-number"]
        )

        run.refresh_from_db()
        self.assertEqual(run.status, "failed")
        close_old_connections.assert_not_called()
        discard_connections.assert_not_called()

    def test_execute_job_binds_current_task_run_id(self):
        from stocks.job_context import current_task_run_id

        with patch.object(
            scheduler_light,
            "_resolve_callable",
            return_value=lambda: current_task_run_id.get(),
        ):
            run = scheduler_light.trigger_now("CTX", "test:current-run")

        run.refresh_from_db()
        self.assertEqual(run.result, str(run.id))

    def test_submit_failure_is_recorded_not_raised(self):
        """线程池刚关闭时，手工触发不能把 RuntimeError 冒泡到 HTTP 请求。"""
        executor = type("ClosedExecutor", (), {})()
        executor.submit = lambda *args, **kwargs: (_ for _ in ()).throw(
            RuntimeError("cannot schedule new futures after interpreter shutdown")
        )
        with patch.object(scheduler_light, "_executor", executor), \
             patch.object(scheduler_light, "_stop_event", threading.Event()):
            run = scheduler_light.trigger_now("T", "builtins:len", args=[[1, 2, 3]])

        run.refresh_from_db()
        self.assertEqual(run.status, "failed")
        self.assertIsNotNone(run.stopped)
        self.assertIn("cannot schedule new futures", run.result)


class TriggerInThreadTests(TransactionTestCase):
    """Web 请求里的手动触发：本进程没有调度线程时也不能阻塞请求。"""

    def test_returns_immediately_and_records_result(self):
        import time

        run = scheduler_light.trigger_in_thread("T", "builtins:len", args=[[1, 2, 3]])
        # 记录已入库、由后台线程回写结果；这里轮询等待，不假设线程立刻结束
        for _ in range(100):
            run.refresh_from_db()
            if run.stopped:
                break
            time.sleep(0.02)
        self.assertEqual(run.status, "success")
        self.assertEqual(run.result, "3")

    def test_has_active_run(self):
        self.assertFalse(scheduler_light.has_active_run("builtins:print"))
        TaskRun.objects.create(name="t", func="builtins:print")
        self.assertTrue(scheduler_light.has_active_run("builtins:print"))


class OutcomeSuccessTests(TestCase):
    """任务返回值决定成败：内置任务失败时返回 "failed: ..." / False，不能记成功。"""

    def test_none_is_success(self):
        self.assertTrue(scheduler_light._outcome_is_success(None))

    def test_status_strings(self):
        self.assertTrue(scheduler_light._outcome_is_success("done: 10 rows"))
        self.assertTrue(scheduler_light._outcome_is_success("skipped: 已有任务"))
        self.assertFalse(scheduler_light._outcome_is_success("failed: boom"))
        self.assertFalse(scheduler_light._outcome_is_success("FAILED: boom"))

    def test_false_is_failure_true_is_success(self):
        self.assertFalse(scheduler_light._outcome_is_success(False))
        self.assertTrue(scheduler_light._outcome_is_success(True))

    def _run_with_outcome(self, outcome):
        with patch.object(scheduler_light, "_resolve_callable",
                          return_value=lambda: outcome):
            run = scheduler_light.trigger_now("T", "x:y")
        run.refresh_from_db()
        return run

    def test_failed_string_marks_run_failed(self):
        run = self._run_with_outcome("failed: boom")
        self.assertEqual(run.status, "failed")
        self.assertIn("failed: boom", run.result)

    def test_done_string_marks_run_success(self):
        self.assertEqual(self._run_with_outcome("done: 1 row").status, "success")

    def test_false_outcome_marks_run_failed(self):
        self.assertEqual(self._run_with_outcome(False).status, "failed")


class TickTests(TestCase):
    def test_due_job_is_executed(self):
        ScheduledJob.objects.create(
            name="DUE", func="builtins:len", args="[[1,2]]", schedule_type="daily",
            next_run=timezone.now() - timedelta(minutes=1), repeats=-1, enabled=True,
        )
        scheduler_light._tick()
        self.assertEqual(TaskRun.objects.filter(name="DUE").count(), 1)

    def test_future_job_is_not_executed(self):
        ScheduledJob.objects.create(
            name="LATER", func="builtins:print", schedule_type="daily",
            next_run=timezone.now() + timedelta(hours=1), repeats=-1, enabled=True,
        )
        scheduler_light._tick()
        self.assertEqual(TaskRun.objects.filter(name="LATER").count(), 0)

    def test_disabled_job_is_not_executed(self):
        ScheduledJob.objects.create(
            name="OFF", func="builtins:print", schedule_type="daily",
            next_run=timezone.now() - timedelta(minutes=1), repeats=-1, enabled=False,
        )
        scheduler_light._tick()
        self.assertEqual(TaskRun.objects.filter(name="OFF").count(), 0)

    def test_next_run_advances_after_execution(self):
        ScheduledJob.objects.create(
            name="DUE", func="builtins:print", schedule_type="daily",
            next_run=timezone.now() - timedelta(minutes=1), repeats=-1, enabled=True,
        )
        scheduler_light._tick()
        job = ScheduledJob.objects.get(name="DUE")
        self.assertGreater(job.next_run, timezone.now())
        self.assertIsNotNone(job.last_run)

    def test_next_run_keeps_scheduled_time(self):
        """补跑一次不能把计划改到补跑时刻（曾经全漂到 21:17）。"""
        anchor = timezone.now() - timedelta(minutes=1)
        ScheduledJob.objects.create(
            name="DUE", func="builtins:print", schedule_type="daily",
            schedule_time=anchor.strftime("%H:%M:%S"),
            next_run=anchor, repeats=-1, enabled=True,
        )
        scheduler_light._tick()
        job = ScheduledJob.objects.get(name="DUE")
        self.assertEqual(job.next_run.strftime("%H:%M:%S"), anchor.strftime("%H:%M:%S"))
        self.assertGreater(job.next_run, timezone.now())

    def test_bad_job_does_not_block_others(self):
        """坏任务（函数路径不存在）不应影响同批次的其它任务。"""
        ScheduledJob.objects.create(
            name="BAD", func="nonexistent.module:func", schedule_type="daily",
            next_run=timezone.now() - timedelta(minutes=1), repeats=-1, enabled=True,
        )
        ScheduledJob.objects.create(
            name="GOOD", func="builtins:print", schedule_type="daily",
            next_run=timezone.now() - timedelta(minutes=1), repeats=-1, enabled=True,
        )
        scheduler_light._tick()
        self.assertEqual(TaskRun.objects.filter(name="GOOD").count(), 1)
        # 坏任务的 next_run 也被推进，避免卡住循环
        bad = ScheduledJob.objects.get(name="BAD")
        self.assertGreater(bad.next_run, timezone.now())

    def test_repeats_decrement_and_disable(self):
        ScheduledJob.objects.create(
            name="ONCE", func="builtins:print", schedule_type="daily",
            next_run=timezone.now() - timedelta(minutes=1), repeats=1, enabled=True,
        )
        scheduler_light._tick()
        job = ScheduledJob.objects.get(name="ONCE")
        self.assertEqual(job.repeats, 0)
        self.assertFalse(job.enabled)

    def test_submit_failure_marks_run_failed_and_advances_schedule(self):
        """线程池关闭竞态不能让到期计划反复创建 queued 记录。"""
        ScheduledJob.objects.create(
            name="CLOSED_POOL", func="builtins:print", schedule_type="daily",
            next_run=timezone.now() - timedelta(minutes=1), repeats=-1, enabled=True,
        )
        executor = type("ClosedExecutor", (), {})()
        executor.submit = lambda *args, **kwargs: (_ for _ in ()).throw(
            RuntimeError("cannot schedule new futures after interpreter shutdown")
        )
        with patch.object(scheduler_light, "_executor", executor), \
             patch.object(scheduler_light, "_stop_event", threading.Event()):
            scheduler_light._tick()

        run = TaskRun.objects.get(name="CLOSED_POOL")
        run.refresh_from_db()
        self.assertEqual(run.status, "failed")
        self.assertIn("cannot schedule new futures", run.result)
        job = ScheduledJob.objects.get(name="CLOSED_POOL")
        self.assertGreater(job.next_run, timezone.now())


class IsolatedSchedulerLockMixin:
    """把调度器的进程锁指向临时文件。

    跨进程锁用的是 ``logs/scheduler.lock``。本机若正跑着后端服务，那个文件
    已被真实进程持有，测试就拿不到锁 —— 失败原因与被测逻辑无关。测试必须
    自带隔离，否则「本机有没有开服务」会决定回归结果。
    """

    def setUp(self):
        super().setUp()
        self._lock_dir = tempfile.mkdtemp(prefix="scheduler-lock-")
        self._lock_path = os.path.join(self._lock_dir, "scheduler.lock")
        patcher = patch(
            "stocks.scheduler_light._scheduler_lock_path",
            return_value=self._lock_path,
        )
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(shutil.rmtree, self._lock_dir, True)


class LifecycleTests(IsolatedSchedulerLockMixin, TransactionTestCase):
    def tearDown(self):
        scheduler_light.stop_scheduler()

    def test_start_and_stop(self):
        scheduler_light.stop_scheduler()
        self.assertTrue(scheduler_light.start_scheduler())
        self.assertTrue(scheduler_light.is_running())
        scheduler_light.stop_scheduler()
        self.assertFalse(scheduler_light.is_running())

    def test_start_is_idempotent(self):
        scheduler_light.stop_scheduler()
        self.assertTrue(scheduler_light.start_scheduler())
        # 二次启动不应创建第二个线程
        self.assertFalse(scheduler_light.start_scheduler())

    def test_stop_resets_thread_handle(self):
        # stop 后句柄应复位为 None，否则 is_running() 会一直看到已结束的线程
        scheduler_light.stop_scheduler()
        scheduler_light.start_scheduler()
        self.assertIsNotNone(scheduler_light._scheduler_thread)
        scheduler_light.stop_scheduler()
        self.assertIsNone(scheduler_light._scheduler_thread)
        self.assertFalse(scheduler_light.is_running())
        # 再次启动应能正常工作（句柄复位不会破坏幂等）
        self.assertTrue(scheduler_light.start_scheduler())


class QueuedRunRecoveryTests(IsolatedSchedulerLockMixin, TransactionTestCase):
    """进程重启后，已经落库但尚未开始的调度任务必须继续执行。"""

    def tearDown(self):
        scheduler_light.stop_scheduler()

    def test_start_resumes_queued_task_run(self):
        scheduler_light.stop_scheduler()
        run = TaskRun.objects.create(
            name="QUEUED_AT_RESTART",
            func="builtins:len",
            args="[[1, 2, 3]]",
        )

        self.assertTrue(scheduler_light.start_scheduler())

        deadline = time.time() + 3
        while time.time() < deadline:
            run.refresh_from_db()
            if run.stopped is not None:
                break
            time.sleep(0.02)

        self.assertEqual(run.status, "success")
        self.assertEqual(run.result, "3")

    def test_start_closes_recent_started_run_from_previous_process(self):
        """新进程拿到调度锁后，旧进程留下的 started-only 记录必须立即收口。"""
        scheduler_light.stop_scheduler()
        run = TaskRun.objects.create(
            name="INTERRUPTED_RECENTLY",
            func="builtins:len",
            started=timezone.now() - timedelta(hours=1),
        )

        self.assertTrue(scheduler_light.start_scheduler())

        run.refresh_from_db()
        self.assertEqual(run.status, "failed")
        self.assertIsNotNone(run.stopped)
        self.assertIn("中断", run.result)

    def test_duplicate_submission_executes_task_only_once(self):
        """恢复扫描与 HTTP 触发同时提交时，只能有一个执行线程领取任务。"""
        run = TaskRun.objects.create(name="DOUBLE_SUBMIT", func="builtins:len")
        calls = 0
        calls_lock = threading.Lock()

        def job():
            nonlocal calls
            with calls_lock:
                calls += 1
            time.sleep(0.05)
            return "claimed"

        with patch.object(scheduler_light, "_resolve_callable", return_value=job), \
             ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(scheduler_light._execute_job, run.id) for _ in range(2)]
            for future in futures:
                future.result(timeout=3)

        run.refresh_from_db()
        self.assertEqual(calls, 1)
        self.assertEqual(run.status, "success")
        self.assertEqual(run.result, "claimed")


class ProcessLockTests(IsolatedSchedulerLockMixin, TransactionTestCase):
    """跨进程调度锁：多 worker 部署下只有拿到锁的进程启动调度线程。"""

    def tearDown(self):
        scheduler_light.stop_scheduler()

    def test_start_acquires_and_stop_releases_lock(self):
        scheduler_light.stop_scheduler()
        self.assertIsNone(scheduler_light._scheduler_lock_fh)
        self.assertTrue(scheduler_light.start_scheduler())
        self.assertIsNotNone(scheduler_light._scheduler_lock_fh)
        scheduler_light.stop_scheduler()
        self.assertIsNone(scheduler_light._scheduler_lock_fh)

    def test_repeated_start_keeps_single_lock(self):
        # 已在运行时二次 start 不重复获取锁，句柄不变
        scheduler_light.stop_scheduler()
        self.assertTrue(scheduler_light.start_scheduler())
        fh = scheduler_light._scheduler_lock_fh
        self.assertFalse(scheduler_light.start_scheduler())
        self.assertIs(scheduler_light._scheduler_lock_fh, fh)

    def test_does_not_start_when_lock_unavailable(self):
        # 拿不到锁（flock 抛错）→ 不启动调度线程，句柄不持有
        scheduler_light.stop_scheduler()
        with patch("fcntl.flock", side_effect=OSError("held by another process")):
            self.assertFalse(scheduler_light.start_scheduler())
        self.assertFalse(scheduler_light.is_running())
        self.assertIsNone(scheduler_light._scheduler_lock_fh)

    def test_excludes_another_holder(self):
        # 另开一个 fd 持有同一把锁，模拟「另一进程在调度」→ 本进程不启动
        scheduler_light.stop_scheduler()
        path = scheduler_light._scheduler_lock_path()
        os.makedirs(os.path.dirname(path), exist_ok=True)
        holder = open(path, "a+")
        try:
            import fcntl

            fcntl.flock(holder.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assertFalse(scheduler_light.start_scheduler())
            self.assertFalse(scheduler_light.is_running())
        finally:
            holder.close()


class RegisterSchedulesTests(TestCase):
    """内置计划与默认配置型计划的注册。

    重点：内置任务必须被注册；配置定义只在缺失时创建，不覆盖用户改过的时间与
    启停状态。
    """

    # ETF_DAILY_SYNC 已在迁移 0012 中移除，改由配置型计划 CFG_ETF_Update 承担
    BUILTIN = {"TRADING_CALENDAR_SYNC", "DATASET_AUTO_PUBLISH", "INTEGRITY_SCAN",
               "INTEGRITY_PRUNE", "SW_INDEX_SYNC"}

    def test_builtin_jobs_registered(self):
        register_schedules()
        names = set(ScheduledJob.objects.values_list("name", flat=True))
        self.assertTrue(self.BUILTIN <= names, f"缺少内置任务: {self.BUILTIN - names}")

    def test_seeds_default_configs(self):
        register_schedules()
        job = ScheduledJob.objects.get(name="CFG_STOCK_Update")
        self.assertEqual(job.title, "更新新每日股票数据")
        self.assertIn('"market"', job.params)
        self.assertEqual(job.func, "stocks.tasks.scheduler.run_config_job")
        self.assertEqual(job.args, '["STOCK_Update"]')

    def test_keeps_user_edited_state(self):
        # 用户停用的计划不应在下次启动时被重新启用
        register_schedules()
        ScheduledJob.objects.filter(name="CFG_STOCK_Update").update(enabled=False)
        register_schedules()
        self.assertFalse(ScheduledJob.objects.get(name="CFG_STOCK_Update").enabled)

    def test_failed_registration_is_not_counted(self):
        # register_job 在函数内导入，故 patch 其真实来源
        with patch("stocks.scheduler_light.register_job", side_effect=RuntimeError("db down")):
            count = register_schedules()
        # 内置计划全部失败，只剩 seed 出来的**启用中**配置型计划。
        # 停用的计划（如手动触发的财务数据）不计入 —— 它本来就不该被调度。
        from stocks.schedule_configs import DEFAULT_CONFIGS
        expected = sum(1 for config in DEFAULT_CONFIGS.values() if config.get("enabled", True))
        self.assertEqual(count, expected)


class OverdueDetectionTests(TestCase):
    """「错过整轮」判定。

    两个信号：next_run 过期超过一个周期；或距上次执行超过一个周期。后者是
    2026-10-20 那次事故的关键——next_run 被重算到次日，单看 next_run 完全正常，
    但当天 16:30 的股票更新实际没有跑。
    """

    def _job(self, **kwargs):
        defaults = dict(
            name="J", func="builtins:print", schedule_type="daily",
            next_run=timezone.now() + timedelta(hours=1), repeats=-1, enabled=True,
        )
        defaults.update(kwargs)
        return ScheduledJob.objects.create(**defaults)

    def _set_last_run(self, job, moment):
        ScheduledJob.objects.filter(pk=job.pk).update(last_run=moment)
        job.refresh_from_db()
        return job

    def test_short_delay_is_not_overdue(self):
        # 调度循环 30 秒轮询一次，刚过期一分钟属正常
        job = self._job(next_run=timezone.now() - timedelta(minutes=1))
        self.assertEqual(scheduler_light.overdue_info(job), (0, ""))

    def test_next_run_missed_whole_period(self):
        job = self._job(next_run=timezone.now() - timedelta(days=2))
        seconds, reason = scheduler_light.overdue_info(job)
        self.assertEqual(reason, "next_run")
        self.assertGreater(seconds, 86400)

    def test_stale_last_run_is_overdue_even_if_next_run_is_future(self):
        job = self._job()
        self._set_last_run(job, timezone.now() - timedelta(days=1, hours=2))
        seconds, reason = scheduler_light.overdue_info(job)
        self.assertEqual(reason, "last_run")
        self.assertGreater(seconds, 86400)

    def test_recent_last_run_is_not_overdue(self):
        job = self._job()
        self._set_last_run(job, timezone.now() - timedelta(hours=2))
        self.assertEqual(scheduler_light.overdue_info(job), (0, ""))

    def test_once_job_waiting_for_future_is_not_overdue(self):
        # 一次性计划本来就可能是几天后才执行，不能按「上次执行时间」判
        job = self._job(schedule_type="once", next_run=timezone.now() + timedelta(days=3))
        self.assertEqual(scheduler_light.overdue_info(job), (0, ""))

    def test_disabled_job_is_never_overdue(self):
        job = self._job(enabled=False, next_run=timezone.now() - timedelta(days=3))
        self.assertEqual(scheduler_light.overdue_info(job), (0, ""))

    def test_overdue_jobs_sorted_and_skips_disabled(self):
        self._job(name="LATE", next_run=timezone.now() - timedelta(days=3))
        self._job(name="LATER", next_run=timezone.now() - timedelta(days=2))
        self._job(name="OFF", enabled=False, next_run=timezone.now() - timedelta(days=9))
        names = [item["name"] for item in scheduler_light.overdue_jobs()]
        self.assertEqual(names, ["LATE", "LATER"])

    def test_log_overdue_jobs_warns_and_returns_count(self):
        self._job(name="MISSED", next_run=timezone.now() - timedelta(days=2))
        with self.assertLogs("stocks.scheduler_light", level="WARNING") as logs:
            count = scheduler_light.log_overdue_jobs()
        self.assertEqual(count, 1)
        self.assertIn("MISSED", "\n".join(logs.output))

    def test_log_overdue_jobs_quiet_when_nothing_missed(self):
        self._job(next_run=timezone.now() + timedelta(hours=1))
        self.assertEqual(scheduler_light.log_overdue_jobs(), 0)


class ScheduleListOverdueTests(TestCase):
    """「任务状态」页的调度列表要能把错过的计划标出来。"""

    def test_schedule_payload_carries_overdue_flag(self):
        from views.taskview import get_all_schedules

        ScheduledJob.objects.create(
            name="MISSED", func="builtins:print", schedule_type="daily",
            next_run=timezone.now() - timedelta(days=2), repeats=-1, enabled=True,
        )
        ScheduledJob.objects.create(
            name="FINE", func="builtins:print", schedule_type="daily",
            next_run=timezone.now() + timedelta(hours=1), repeats=-1, enabled=True,
        )
        payload = {item["name"]: item for item in get_all_schedules()}

        self.assertTrue(payload["MISSED"]["overdue"])
        self.assertEqual(payload["MISSED"]["overdue_reason"], "next_run")
        self.assertGreater(payload["MISSED"]["overdue_seconds"], 0)

        self.assertFalse(payload["FINE"]["overdue"])
        self.assertEqual(payload["FINE"]["overdue_seconds"], 0)
        self.assertEqual(payload["FINE"]["overdue_reason"], "")


class StaleRunCleanupTests(TestCase):
    """进程被杀留下的「运行中」记录要在下次启动时收口。

    否则任务页永远显示「运行中」，ManualJobView 的「已有任务在跑」也会被挡。
    """

    def _make(self, hours_ago, **overrides):
        run = TaskRun.objects.create(
            name=overrides.pop("name", "t"),
            func=overrides.pop("func", "builtins:len"),
            started=timezone.now() - timedelta(hours=hours_ago),
            **overrides,
        )
        # created_at 是 auto_now_add，只能建完再改
        TaskRun.objects.filter(id=run.id).update(
            created_at=timezone.now() - timedelta(hours=hours_ago))
        run.refresh_from_db()
        return run

    def test_closes_runs_older_than_threshold(self):
        stale = self._make(13)
        fresh = self._make(1)

        count = scheduler_light.close_stale_runs()

        self.assertEqual(count, 1)
        stale.refresh_from_db()
        fresh.refresh_from_db()
        self.assertIsNotNone(stale.stopped)
        self.assertFalse(stale.success)
        self.assertIn("中断", stale.result)
        self.assertIsNone(fresh.stopped)

    def test_leaves_finished_runs_alone(self):
        done = self._make(13, stopped=timezone.now(), success=True)
        self.assertEqual(scheduler_light.close_stale_runs(), 0)
        done.refresh_from_db()
        self.assertTrue(done.success)

    def test_threshold_is_configurable(self):
        run = self._make(2)
        self.assertEqual(scheduler_light.close_stale_runs(older_than_hours=1), 1)
        run.refresh_from_db()
        self.assertFalse(run.success)

    def test_queued_runs_are_not_closed_as_stale(self):
        """尚未开始的旧排队记录必须留给恢复逻辑，不能被清理成失败。"""
        queued = TaskRun.objects.create(name="queued", func="builtins:len")
        TaskRun.objects.filter(id=queued.id).update(
            created_at=timezone.now() - timedelta(days=2)
        )

        self.assertEqual(scheduler_light.close_stale_runs(), 0)
        queued.refresh_from_db()
        self.assertEqual(queued.status, "queued")


class PeriodicStaleRunCleanupTests(TestCase):
    """僵尸记录不能只在进程启动时检查。

    如果重启时记录还没超过阈值，而服务之后长期不重启，原来的实现会一直把
    已随旧进程消失的任务显示为「运行中」。周期检查需要保留阈值，同时避免
    每 30 秒都执行一次写查询。
    """

    def setUp(self):
        scheduler_light._last_stale_cleanup_at = None

    def tearDown(self):
        scheduler_light._last_stale_cleanup_at = None

    @patch.object(scheduler_light, "close_stale_runs", return_value=2)
    def test_runs_on_first_check_and_throttles_until_interval(self, cleanup):
        now = timezone.now()

        self.assertEqual(scheduler_light._maybe_close_stale_runs(now=now), 2)
        self.assertEqual(
            scheduler_light._maybe_close_stale_runs(
                now=now + scheduler_light.STALE_CLEANUP_INTERVAL - timedelta(seconds=1)
            ),
            0,
        )
        self.assertEqual(cleanup.call_count, 1)

        self.assertEqual(
            scheduler_light._maybe_close_stale_runs(
                now=now + scheduler_light.STALE_CLEANUP_INTERVAL
            ),
            2,
        )
        self.assertEqual(cleanup.call_count, 2)


class SchedulerHealthTests(TestCase):
    """调度循环熔断：连续失败要退避、要能被监控接口看见。

    背景：2026-10-20 SQLite 连接层坏掉后，循环每 30 秒重试一次、连错 13 小时，
    日志刷了 1596 份 traceback 而前端毫无感知。这里锁住「失败计数 → 状态 →
    退避间隔」与监控接口的字段，防止回退成静默失败。
    """

    def setUp(self):
        scheduler_light._reset_health()

    def tearDown(self):
        scheduler_light._reset_health()

    def test_success_resets_failures(self):
        now = timezone.now()
        for _ in range(3):
            scheduler_light._mark_tick_failure(now, RuntimeError("disk I/O error"))
        scheduler_light._mark_tick_success(now)

        health = scheduler_light.get_health()
        self.assertEqual(health["state"], "ok")
        self.assertEqual(health["consecutive_failures"], 0)
        self.assertEqual(health["last_success_at"], now)
        # 累计失败数只增不减，便于事后判断「曾经出过几次事」
        self.assertEqual(health["total_failures"], 3)

    def test_state_degrades_then_fails(self):
        now = timezone.now()
        scheduler_light._mark_tick_failure(now, RuntimeError("boom"))
        self.assertEqual(scheduler_light.get_health()["state"], "degraded")

        scheduler_light._mark_tick_failure(now, RuntimeError("boom"))
        scheduler_light._mark_tick_failure(now, RuntimeError("boom"))
        health = scheduler_light.get_health()
        self.assertEqual(health["state"], "failed")
        self.assertEqual(health["consecutive_failures"], 3)
        self.assertIn("boom", health["last_error"])

    def test_backoff_grows_and_caps(self):
        now = timezone.now()
        self.assertEqual(
            scheduler_light._next_wait_seconds(), scheduler_light.POLL_INTERVAL_SECONDS
        )
        scheduler_light._mark_tick_failure(now, RuntimeError("x"))
        self.assertEqual(
            scheduler_light._next_wait_seconds(), scheduler_light.POLL_INTERVAL_SECONDS
        )
        scheduler_light._mark_tick_failure(now, RuntimeError("x"))
        self.assertEqual(
            scheduler_light._next_wait_seconds(), scheduler_light.POLL_INTERVAL_SECONDS * 2
        )
        for _ in range(10):
            scheduler_light._mark_tick_failure(now, RuntimeError("x"))
        self.assertEqual(
            scheduler_light._next_wait_seconds(), scheduler_light.MAX_BACKOFF_SECONDS
        )

    def test_health_reports_process_state(self):
        health = scheduler_light.get_health()
        self.assertIn("thread_alive", health)
        self.assertIn("holds_lock", health)
        self.assertIn("seconds_since_success", health)
        self.assertIsNone(health["seconds_since_success"])

    def test_monitor_endpoint_exposes_health(self):
        response = self.client.get("/api/tasks/monitor")
        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertTrue(payload["success"])
        self.assertIn("scheduler", payload)
        self.assertIn("state", payload["scheduler"])

    def test_loop_keeps_running_after_failure(self):
        """单次轮询异常不能让线程退出——这是原先唯一做对的部分，别改坏。"""
        calls = {"n": 0}

        def fake_tick():
            calls["n"] += 1
            raise RuntimeError("disk I/O error")

        with patch.object(scheduler_light, "_tick", side_effect=fake_tick), \
             patch.object(scheduler_light, "POLL_INTERVAL_SECONDS", 0), \
             patch.object(scheduler_light, "_next_wait_seconds", return_value=0):
            scheduler_light._stop_event.clear()
            thread = threading.Thread(target=scheduler_light._loop, daemon=True)
            thread.start()
            deadline = time.time() + 3
            while calls["n"] < 3 and time.time() < deadline:
                time.sleep(0.01)
            scheduler_light._stop_event.set()
            thread.join(timeout=2)

        self.assertGreaterEqual(calls["n"], 3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(scheduler_light.get_health()["state"], "failed")


class OutcomeResultTextTests(SimpleTestCase):
    """任务返回值写进 TaskRun.result 时的文本化。

    有些任务函数返回 dict（如 ETF 复权因子刷新返回 {'started': True, 'codes': 1716,
    ...}）。直接 str(dict) 会得到 Python repr，前端会把这坨原始 JSON 直接显示给
    用户看。dict 必须转成可读摘要。
    """

    def test_dict_outcome_becomes_readable_summary(self):
        text = scheduler_light._format_outcome_text(
            {'started': True, 'codes': 1716, 'rows': 1453728, 'failed': 0}
        )
        self.assertNotIn('{', text)
        self.assertNotIn("'", text)
        self.assertIn('codes=1716', text)
        self.assertIn('rows=1453728', text)
        self.assertIn('failed=0', text)

    def test_string_outcome_unchanged(self):
        self.assertEqual(
            scheduler_light._format_outcome_text('done: 1716 只，1453728 行'),
            'done: 1716 只，1453728 行',
        )

    def test_none_outcome_is_empty(self):
        self.assertEqual(scheduler_light._format_outcome_text(None), '')

    def test_bool_outcome_readable(self):
        self.assertEqual(scheduler_light._format_outcome_text(True), 'True')
        self.assertEqual(scheduler_light._format_outcome_text(False), 'False')

    def test_long_dict_is_truncated_not_broken(self):
        payload = {f'k{i}': 'x' * 200 for i in range(50)}
        text = scheduler_light._format_outcome_text(payload)
        self.assertLessEqual(len(text), 4000)
        self.assertNotIn('{', text)
