"""增量更新任务生成接口测试（views/views.py: IncrementalTaskGenerateView）。

重点覆盖 dry_run 预览：dry_run 时只返回将生成/跳过的数量、不真正入队，
响应里带 dry_run 标记与预览文案。
"""

from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory

from views.views import IncrementalTaskGenerateView


class IncrementalGenerateDryRunTests(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()

    def _post(self, query="", dry_run_result=None):
        orm = MagicMock()
        orm.count_tasks.return_value = 7
        task = MagicMock()
        task.generate.return_value = dry_run_result or {
            "generated": 120, "skipped_no_range": 3,
            "skipped_non_trading": 2, "skipped_duplicate": 5, "total": 130,
            "dry_run": True,
        }
        with patch("stocks.tasks.QtasksOrm.get_instance", return_value=orm), \
             patch("stocks.tasks.IncrementalUpdateTask", return_value=task), \
             patch("db.db_pool.get_conn", return_value=MagicMock()), \
             patch("db.db_pool.put_conn"):
            request = self.factory.post(f"/api/stocks/update/incremental/generate{query}")
            response = IncrementalTaskGenerateView.as_view()(request)
        self.task = task
        return response

    def test_dry_run_flag_forwarded_to_task(self):
        self._post("?dry_run=1")
        _, kwargs = self.task.generate.call_args
        self.assertTrue(kwargs.get("dry_run"))

    def test_dry_run_response_marked_and_preview_message(self):
        response = self._post("?dry_run=1")
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["dry_run"])
        self.assertEqual(response.data["generated"], 120)
        self.assertIn("将生成", response.data["message"])

    def test_real_run_message_says_generated(self):
        response = self._post("")
        self.assertFalse(response.data["dry_run"])
        self.assertIn("已生成", response.data["message"])
        _, kwargs = self.task.generate.call_args
        self.assertFalse(kwargs.get("dry_run"))

    def test_dry_run_exposes_suspended_skip_count_to_browser(self):
        response = self._post("?dry_run=1", dry_run_result={
            "generated": 120,
            "skipped_no_range": 3,
            "skipped_non_trading": 2,
            "skipped_duplicate": 5,
            "skipped_delisted": 0,
            "skipped_non_stock": 0,
            "skipped_suspended": 6,
            "total": 136,
            "dry_run": True,
        })

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["skipped_suspended"], 6)
