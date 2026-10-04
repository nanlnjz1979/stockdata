"""轻量调度器测试。

覆盖任务注册、立即触发、到期调度、状态推导与启停。调度器替代 django-q 的
定时与日志职责，故重点验证：执行结果被正确记录、next_run 正确推进、
失败不影响调度循环。
"""

from datetime import timedelta
from unittest.mock import patch

from django.test import TestCase
from django.utils import timezone

from stocks import scheduler_light
from stocks.models import ScheduledJob, TaskRun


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
