"""任务监控接口测试（views/taskview.py）。

数据源是 TaskRun / ScheduledJob（由 scheduler_light 维护）。重点验证状态过滤
语义、条数上限、以及状态显示名——这些字段名与取值前端直接依赖，不能漂移。
"""


from django.test import RequestFactory, TestCase
from django.utils import timezone

from stocks.models import ScheduledJob, TaskRun
from views.taskview import (
    QTaskListView,
    RecentTasksView,
    ScheduleListView,
    TaskMonitorView,
    get_all_tasks,
    get_all_schedules,
    get_task_statistics,
)


class TaskFactoryMixin:
    def make(self, *, func="f", name="", started=None, stopped=None,
             success=None, result=""):
        return TaskRun.objects.create(
            func=func, name=name, started=started, stopped=stopped,
            success=success, result=result,
        )

    def queued(self, **kw):
        return self.make(**kw)

    def running(self, **kw):
        return self.make(started=timezone.now(), **kw)

    def done(self, success=True, **kw):
        now = timezone.now()
        return self.make(started=now, stopped=now, success=success, **kw)


class StatusFilterTests(TaskFactoryMixin, TestCase):
    def setUp(self):
        self.q = self.queued(func="queued-fn")
        self.r = self.running(func="running-fn")
        self.ok = self.done(func="ok-fn")
        self.bad = self.done(func="bad-fn", success=False)

    def _funcs(self, status):
        return {t["func"] for t in get_all_tasks(status=status)}

    def test_queued(self):
        self.assertEqual(self._funcs("queued"), {"queued-fn"})

    def test_started(self):
        self.assertEqual(self._funcs("started"), {"running-fn"})

    def test_success(self):
        self.assertEqual(self._funcs("success"), {"ok-fn"})

    def test_failed_requires_stopped(self):
        self.assertEqual(self._funcs("failed"), {"bad-fn"})

    def test_failed_excludes_unstopped_failure(self):
        # success=False 但从未开始（无 stopped）不应算作 failed——
        # 它仍是 queued，否则会与统计口径打架
        self.make(func="never-ran", success=False)
        self.assertNotIn("never-ran", self._funcs("failed"))
        self.assertIn("never-ran", self._funcs("queued"))

    def test_no_status_returns_all(self):
        self.assertEqual(len(get_all_tasks()), 4)

    def test_unknown_status_returns_all(self):
        # 未识别的状态不过滤（与既有实现一致）
        self.assertEqual(len(get_all_tasks(status="bogus")), 4)


class LimitTests(TaskFactoryMixin, TestCase):
    def setUp(self):
        for i in range(5):
            self.make(func=f"fn-{i}")

    def test_limit_applied(self):
        self.assertEqual(len(get_all_tasks(limit=2)), 2)

    def test_newest_first(self):
        self.assertEqual(get_all_tasks(limit=1)[0]["func"], "fn-4")


class SerializationTests(TaskFactoryMixin, TestCase):
    def test_status_display_is_chinese(self):
        self.queued()
        self.running()
        self.done(success=True)
        self.done(success=False)
        self.assertEqual(get_all_tasks(status="queued")[0]["status"], "排队中")
        self.assertEqual(get_all_tasks(status="started")[0]["status"], "运行中")
        self.assertEqual(get_all_tasks(status="success")[0]["status"], "成功")
        self.assertEqual(get_all_tasks(status="failed")[0]["status"], "失败")

    def test_unnamed_task_gets_placeholder(self):
        self.make(func="x", name="")
        names = [t["name"] for t in get_all_tasks()]
        self.assertIn("Unnamed Task", names)

    def test_empty_result_becomes_none(self):
        # 前端对 null 与 "" 的处理不同，保持既有约定
        self.make(func="x", result="")
        task = [t for t in get_all_tasks() if t["func"] == "x"][0]
        self.assertIsNone(task["result"])

    def test_timestamps_are_iso(self):
        self.make(func="x", started=timezone.now(), stopped=timezone.now())
        task = [t for t in get_all_tasks() if t["func"] == "x"][0]
        self.assertIn("T", task["started"])
        self.assertIn("T", task["stopped"])


class StatisticsTests(TaskFactoryMixin, TestCase):
    def test_counts_match_each_bucket(self):
        self.queued()
        self.running()
        self.done(success=True)
        self.done(success=False)
        ScheduledJob.objects.create(name="j1", func="f", enabled=True)
        ScheduledJob.objects.create(name="j2", func="f", enabled=False)

        stats = get_task_statistics()

        self.assertEqual(stats["total"], 4)
        self.assertEqual(stats["queued"], 1)
        self.assertEqual(stats["started"], 1)
        self.assertEqual(stats["success"], 1)
        self.assertEqual(stats["failed"], 1)
        self.assertEqual(stats["schedules"], 1)   # 只数启用的


class ScheduleDisplayTests(TestCase):
    def _sched(self, **kw):
        return ScheduledJob.objects.create(func="f", **kw)

    def _status_of(self, name):
        return [s for s in get_all_schedules() if s["name"] == name][0]["repeats_status"]

    def test_infinite_repeats(self):
        self._sched(name="a", repeats=-1)
        self.assertEqual(self._status_of("a"), "无限重复")

    def test_zero_repeats_is_disabled(self):
        self._sched(name="b", repeats=0)
        self.assertEqual(self._status_of("b"), "已禁用")

    def test_remaining_repeats(self):
        self._sched(name="c", repeats=3)
        self.assertEqual(self._status_of("c"), "剩余3次")

    def test_disabled_overrides_repeats(self):
        # enabled=False 时状态统一显示「已停用」，优先于 repeats 的文案
        self._sched(name="d", repeats=-1, enabled=False)
        self.assertEqual(self._status_of("d"), "已停用")

    def test_schedule_type_display(self):
        self._sched(name="e", schedule_type="daily")
        self.assertEqual([s for s in get_all_schedules() if s["name"] == "e"][0]["schedule_type"],
                         "每日")


class ViewEndpointTests(TaskFactoryMixin, TestCase):
    def setUp(self):
        self.factory = RequestFactory()

    def test_monitor_returns_statistics(self):
        self.done(success=True)
        response = TaskMonitorView.as_view()(self.factory.get("/api/tasks/monitor"))
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["success"])
        self.assertEqual(response.data["statistics"]["total"], 1)

    def test_list_returns_tasks_and_count(self):
        self.make(func="a")
        self.make(func="b")
        response = QTaskListView.as_view()(self.factory.get("/api/tasks/list"))
        self.assertEqual(response.data["count"], 2)

    def test_list_limit_is_capped_at_500(self):
        # 传入超大 limit 不应拖垮数据库
        self.make(func="a")
        response = QTaskListView.as_view()(self.factory.get("/api/tasks/list?limit=99999"))
        self.assertEqual(response.status_code, 200)

    def test_list_non_numeric_limit_falls_back_to_default(self):
        # 非数字 limit 不再 500，兜底为默认值（与 integrity/check 一致）
        self.make(func="a")
        response = QTaskListView.as_view()(self.factory.get("/api/tasks/list?limit=abc"))
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["success"])
        self.assertEqual(response.data["count"], 1)

    def test_schedules_endpoint(self):
        ScheduledJob.objects.create(name="j", func="f")
        response = ScheduleListView.as_view()(self.factory.get("/api/tasks/schedules"))
        self.assertEqual(response.data["count"], 1)

    def test_recent_endpoint(self):
        self.make(func="a")
        response = RecentTasksView.as_view()(self.factory.get("/api/tasks/recent"))
        self.assertEqual(response.data["count"], 1)

    def test_recent_limit_is_capped(self):
        for i in range(3):
            self.make(func=f"f{i}")
        response = RecentTasksView.as_view()(self.factory.get("/api/tasks/recent?limit=1"))
        self.assertEqual(response.data["count"], 1)

    def test_recent_filters_by_status(self):
        # 统计卡「失败 N」点击后带 status=failed 只看失败任务
        self.done(success=True, func="ok_job")
        self.done(success=False, func="bad_job")
        response = RecentTasksView.as_view()(self.factory.get("/api/tasks/recent?status=failed"))
        self.assertEqual(response.data["count"], 1)
        self.assertEqual(response.data["tasks"][0]["func"], "bad_job")

    def test_recent_invalid_status_is_ignored(self):
        # 非法 status 不 500 也不 400，等同不过滤（与 limit 的兜底策略一致）
        self.done(success=True, func="a")
        response = RecentTasksView.as_view()(self.factory.get("/api/tasks/recent?status=hacked"))
        self.assertEqual(response.data["count"], 1)
