"""定时任务配置接口测试（views/config_views.py）。

配置型计划的定义只存在 SQLite 的 scheduled_jobs 表，接口直接读写 ORM——不再有
外部数据库替身，也不需要「立即生效」这一步。覆盖：字段映射、schedule_time 的解析
与回显、覆盖保存语义、以及保存时不该误改的 next_run。
"""

from datetime import timedelta
from unittest.mock import patch

from django.test import TestCase
from django.utils import timezone
from rest_framework.test import APIRequestFactory

from stocks.models import ScheduledJob
from views.config_views import ScheduleConfigView


class ScheduleConfigViewTestCase(TestCase):
    def setUp(self):
        self.factory = APIRequestFactory()

    def _get(self):
        return ScheduleConfigView.as_view()(self.factory.get("/api/configs/schedule"))

    def _put(self, payload):
        return ScheduleConfigView.as_view()(
            self.factory.put("/api/configs/schedule", payload, format="json")
        )

    def _create(self, config_id, **kwargs):
        defaults = {
            "func": "stocks.tasks.scheduler.run_config_job",
            "args": f'["{config_id}"]',
            "title": "名称",
            "task_desc": "描述",
            "params": "{}",
            "schedule_type": "daily",
            "next_run": timezone.now() + timedelta(hours=2),
            "enabled": True,
        }
        defaults.update(kwargs)
        return ScheduledJob.objects.create(name=f"CFG_{config_id}", **defaults)


class ReadConfigTests(ScheduleConfigViewTestCase):
    def test_returns_items(self):
        self._create("STOCK_Update", title="个股更新")
        response = self._get()
        self.assertEqual(response.status_code, 200)
        item = response.data["items"][0]
        self.assertEqual(item["id"], "STOCK_Update")
        self.assertEqual(item["name"], "个股更新")

    def test_schedule_time_is_rendered_from_next_run(self):
        # 只存 next_run，页面上回显 HH:MM，避免同一事实存两份
        moment = timezone.now().replace(hour=16, minute=30, second=0, microsecond=0)
        moment += timedelta(days=1)
        self._create("STOCK_Update", next_run=moment)
        self.assertEqual(self._get().data["items"][0]["schedule_time"], "16:30")

    def test_only_cfg_rows_are_listed(self):
        # 内置计划也在这张表里，但不属于「参数配置」页
        ScheduledJob.objects.create(name="ETF_DAILY_SYNC", func="f")
        self._create("STOCK_Update")
        ids = [item["id"] for item in self._get().data["items"]]
        self.assertEqual(ids, ["STOCK_Update"])

    def test_empty_returns_empty_list(self):
        self.assertEqual(self._get().data["items"], [])

    def test_query_error_returns_500(self):
        with patch("views.config_views.list_configs", side_effect=RuntimeError("db down")):
            response = self._get()
        self.assertEqual(response.status_code, 500)
        self.assertIn("查询失败", response.data["error"])


class WriteConfigTests(ScheduleConfigViewTestCase):
    def test_saves_items_list(self):
        response = self._put({"items": [{"id": "a", "name": "A", "enabled": True}]})
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["saved"])
        job = ScheduledJob.objects.get(name="CFG_a")
        self.assertEqual(job.title, "A")
        self.assertEqual(job.func, "stocks.tasks.scheduler.run_config_job")
        self.assertEqual(job.args, '["a"]')

    def test_accepts_configs_dict_form(self):
        # 前端另一处传的是 {configs: {id: {...}}}，两种格式都要认
        response = self._put({"configs": {"a": {"name": "A"}, "b": {"name": "B"}}})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            set(ScheduledJob.objects.filter(name__startswith="CFG_")
                .values_list("name", flat=True)),
            {"CFG_a", "CFG_b"},
        )

    def test_schedule_time_becomes_next_run(self):
        self._put({"items": [{"id": "a", "schedule_time": "09:30"}]})
        job = ScheduledJob.objects.get(name="CFG_a")
        self.assertEqual(job.schedule_type, "daily")
        self.assertEqual(job.next_run.strftime("%H:%M"), "09:30")

    def test_unchanged_time_keeps_next_run(self):
        # 整表保存会重算每一行；时刻没变就必须保留原 next_run，否则一条「已过期
        # 等待补跑」的计划会被推到明天，白白丢掉一次执行
        due = timezone.now() - timedelta(minutes=5)
        self._create("a", next_run=due)
        self._put({"items": [{"id": "a", "schedule_time": due.strftime("%H:%M")}]})
        self.assertEqual(ScheduledJob.objects.get(name="CFG_a").next_run, due)

    def test_changed_time_recomputes_next_run(self):
        due = timezone.now() - timedelta(minutes=5)
        self._create("a", next_run=due)
        self._put({"items": [{"id": "a", "schedule_time": "23:59"}]})
        self.assertEqual(
            ScheduledJob.objects.get(name="CFG_a").next_run.strftime("%H:%M"), "23:59"
        )

    def test_replaces_existing_configs(self):
        # 「覆盖保存」语义：本次没提交的 CFG_* 行要删掉，否则会残留
        self._create("old")
        self._put({"items": [{"id": "new"}]})
        self.assertFalse(ScheduledJob.objects.filter(name="CFG_old").exists())
        self.assertTrue(ScheduledJob.objects.filter(name="CFG_new").exists())

    def test_keeps_builtin_jobs(self):
        # 删除范围必须限定在 CFG_*，否则保存一次参数配置会顺手删掉内置计划
        ScheduledJob.objects.create(name="ETF_DAILY_SYNC", func="f")
        self._put({"items": [{"id": "new"}]})
        self.assertTrue(ScheduledJob.objects.filter(name="ETF_DAILY_SYNC").exists())

    def test_entries_without_id_are_skipped(self):
        self._put({"items": [{"id": "a"}, {"name": "no id"}, {"id": "  "}]})
        self.assertEqual(
            list(ScheduledJob.objects.filter(name__startswith="CFG_")
                 .values_list("name", flat=True)),
            ["CFG_a"],
        )

    def test_count_reflects_written_items(self):
        response = self._put({"items": [{"id": "a"}, {"name": "no id"}]})
        self.assertEqual(response.data["count"], 1)

    def test_empty_items_removes_all_configs(self):
        self._create("a")
        response = self._put({"items": []})
        self.assertEqual(response.status_code, 200)
        self.assertFalse(ScheduledJob.objects.filter(name__startswith="CFG_").exists())

    def test_string_enabled_is_parsed(self):
        # 前端复选框可能提交字符串；bool("0") 会得到 True，必须按字面量解析
        self._put({"items": [{"id": "a", "enabled": "0"}]})
        self.assertFalse(ScheduledJob.objects.get(name="CFG_a").enabled)

    def test_missing_both_forms_rejected(self):
        response = self._put({})
        self.assertEqual(response.status_code, 400)
        self.assertIn("items", response.data["error"])

    def test_items_wrong_type_rejected(self):
        response = self._put({"items": "not-a-list"})
        self.assertEqual(response.status_code, 400)

    def test_save_error_returns_500(self):
        with patch("views.config_views.save_configs", side_effect=RuntimeError("write failed")):
            response = self._put({"items": [{"id": "a"}]})
        self.assertEqual(response.status_code, 500)
        self.assertIn("保存失败", response.data["error"])
