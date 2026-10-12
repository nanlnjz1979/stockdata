"""轻量调度器测试。

覆盖任务注册、立即触发、到期调度、状态推导与启停。调度器替代 django-q 的
定时与日志职责，故重点验证：执行结果被正确记录、next_run 正确推进、
失败不影响调度循环。
"""

import os
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from django.test import TestCase
from django.utils import timezone

from stocks import scheduler_light
from stocks.models import ScheduledJob, TaskRun
from stocks.tasks.scheduler import build_schedules_from_global_config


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

    def test_has_active_run(self):
        self.assertFalse(scheduler_light.has_active_run("builtins:print"))
        TaskRun.objects.create(name="t", func="builtins:print")
        self.assertTrue(scheduler_light.has_active_run("builtins:print"))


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


class LifecycleTests(TestCase):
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


class ProcessLockTests(TestCase):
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


class BuildSchedulesTests(TestCase):
    """从 MongoDB 计划配置构建 ScheduledJob。

    重点：内置的每日任务（交易日历同步、Manifest 自动发布、数据巡检）必须被注册，
    且它们的注册不应受 MongoDB 配置数量影响——否则「自动发布」会静默缺席。
    """

    BUILTIN = {"TRADING_CALENDAR_SYNC", "DATASET_AUTO_PUBLISH", "INTEGRITY_SCAN", "INTEGRITY_PRUNE"}

    def _run(self, cfgs):
        gc = SimpleNamespace(_schedule_configs=cfgs)
        conn = MagicMock()
        with patch("stocks.tasks.scheduler.GlobalConfig", return_value=gc), \
             patch("db.get_mongo_conn", return_value=conn), \
             patch("db.put_mongo_conn"):
            return build_schedules_from_global_config()

    def test_builtin_jobs_registered_with_no_configs(self):
        self._run({})
        names = set(ScheduledJob.objects.values_list("name", flat=True))
        self.assertTrue(self.BUILTIN <= names, f"缺少内置任务: {self.BUILTIN - names}")

    def test_returns_only_enabled_registered_count(self):
        # 停用的配置不计入返回值，且未注册过的配置不会凭空建行
        count = self._run({
            "a": {"enabled": 1, "schedule_time": "09:30:00"},
            "b": {"enabled": 0, "schedule_time": "10:00:00"},
        })
        self.assertEqual(count, 6)          # 1 个启用配置 + 5 个内置任务
        self.assertTrue(ScheduledJob.objects.filter(name="CFG_a").exists())
        self.assertFalse(ScheduledJob.objects.filter(name="CFG_b").exists())

    def test_failed_registration_is_not_counted(self):
        # register_job 在函数内导入，故 patch 其真实来源
        with patch("stocks.scheduler_light.register_job", side_effect=RuntimeError("db down")):
            count = self._run({"a": {"enabled": 1, "schedule_time": "09:30:00"}})
        self.assertEqual(count, 0)

    def test_disabled_config_marks_existing_job_disabled(self):
        ScheduledJob.objects.create(name="CFG_a", func="f", enabled=True)
        self._run({"a": {"enabled": 0, "schedule_time": "09:30:00"}})
        self.assertFalse(ScheduledJob.objects.get(name="CFG_a").enabled)
