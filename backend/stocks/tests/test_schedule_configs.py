"""配置型计划（stocks/schedule_configs.py）的解析与读写测试。

这些规则原先散在 scheduler.py 与两个页面之间，任一处写错都会让「计划任务」页
显示的时间和实际触发时间对不上，故单独覆盖。
"""

from datetime import datetime, timedelta

from django.test import SimpleTestCase, TestCase
from django.utils import timezone

from stocks.models import ScheduledJob
from stocks.schedule_configs import (
    as_bool,
    execution_context,
    format_schedule_time,
    parse_schedule_time,
)


class ParseScheduleTimeTests(SimpleTestCase):
    def test_hhmm_is_daily(self):
        next_run, schedule_type, repeats = parse_schedule_time("16:30")
        self.assertEqual(schedule_type, "daily")
        self.assertEqual(repeats, -1)
        self.assertEqual(next_run.strftime("%H:%M"), "16:30")

    def test_hhmmss_is_daily(self):
        next_run, schedule_type, _ = parse_schedule_time("09:05:00")
        self.assertEqual(schedule_type, "daily")
        self.assertEqual(next_run.strftime("%H:%M:%S"), "09:05:00")

    def test_1970_prefix_is_daily(self):
        # 老页面把每日时间存成 "1970-01-01 16:30:00"，迁移时不能当成一次性任务
        _, schedule_type, repeats = parse_schedule_time("1970-01-01 16:30:00")
        self.assertEqual((schedule_type, repeats), ("daily", -1))

    def test_datetime_is_once(self):
        moment = datetime(2026, 11, 1, 9, 0, 0)
        next_run, schedule_type, repeats = parse_schedule_time(moment)
        self.assertEqual((next_run, schedule_type, repeats), (moment, "once", 1))

    def test_empty_runs_once_soon(self):
        before = timezone.now()
        next_run, schedule_type, repeats = parse_schedule_time("")
        self.assertEqual((schedule_type, repeats), ("once", 1))
        self.assertGreaterEqual(next_run, before)
        self.assertLessEqual(next_run, before + timedelta(minutes=2))


class FormatScheduleTimeTests(TestCase):
    def _job(self, **kwargs):
        defaults = {"name": "CFG_x", "func": "f",
                    "next_run": timezone.now() + timedelta(hours=1)}
        defaults.update(kwargs)
        return ScheduledJob(**defaults)

    def test_daily_shows_hhmm(self):
        job = self._job(next_run=datetime(2026, 10, 21, 16, 30), schedule_type="daily")
        self.assertEqual(format_schedule_time(job), "16:30")

    def test_once_shows_full_datetime(self):
        job = self._job(next_run=datetime(2026, 10, 21, 16, 30), schedule_type="once")
        self.assertEqual(format_schedule_time(job), "2026-10-21 16:30:00")

    def test_missing_next_run_is_empty(self):
        self.assertEqual(format_schedule_time(self._job(next_run=None)), "")


class AsBoolTests(SimpleTestCase):
    def test_string_values(self):
        self.assertFalse(as_bool("0"))
        self.assertTrue(as_bool("1"))
        self.assertTrue(as_bool("true"))
        self.assertFalse(as_bool(""))

    def test_numeric_values(self):
        self.assertFalse(as_bool(0))
        self.assertTrue(as_bool(1))


class ExecutionContextTests(TestCase):
    def _job(self, **kwargs):
        defaults = {"name": "CFG_STOCK_Update", "func": "f",
                    "params": '{"market":"CN"}', "task_desc": "描述"}
        defaults.update(kwargs)
        return ScheduledJob.objects.create(**defaults)

    def test_returns_params_and_desc(self):
        self._job()
        params, task_desc = execution_context("STOCK_Update")
        self.assertEqual(params, {"market": "CN"})
        self.assertEqual(task_desc, "描述")

    def test_missing_config_returns_none(self):
        self.assertIsNone(execution_context("nope"))

    def test_bad_json_falls_back_to_empty_params(self):
        # 坏 JSON 不该让整条计划停摆，但必须留下 warning
        self._job(params="{not json")
        with self.assertLogs("stocks.schedule_configs", level="WARNING"):
            params, _ = execution_context("STOCK_Update")
        self.assertEqual(params, {})

    def test_non_object_json_falls_back_to_empty(self):
        self._job(params="[1,2,3]")
        params, _ = execution_context("STOCK_Update")
        self.assertEqual(params, {})

    def test_desc_falls_back_to_title(self):
        self._job(task_desc="", title="标题")
        _, task_desc = execution_context("STOCK_Update")
        self.assertEqual(task_desc, "标题")
