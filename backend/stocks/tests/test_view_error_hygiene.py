"""views 层两类中危问题的回归测试（2026-10-11 审计）。

错误响应不再回传内部异常文本/堆栈——只给归类后的用户可读文案。

这些断言刻意用「内部细节字符串不出现在响应里」的方式验证，避免实现细节
变动时测试跟着漂移。
"""

from unittest.mock import patch

from django.test import SimpleTestCase
from rest_framework.test import APIClient, APIRequestFactory

from views import taskview


class TaskViewErrorSanitizationTests(SimpleTestCase):
    def test_monitor_error_hides_internal_detail(self):
        factory = APIRequestFactory()
        with patch.object(taskview, "get_task_statistics",
                          side_effect=RuntimeError("secret-internal-detail")):
            response = taskview.TaskMonitorView.as_view()(factory.get("/api/tasks/monitor"))

        self.assertEqual(response.status_code, 500)
        self.assertFalse(response.data["success"])
        self.assertNotIn("secret-internal-detail", str(response.data))
        self.assertNotIn("Traceback", str(response.data))


class AnalysisViewErrorSanitizationTests(SimpleTestCase):
    def test_financial_error_message_is_generic(self):
        class BrokenConnection:
            def execute(self, sql, params=None):
                raise RuntimeError("secret-internal-detail")

        with patch("db.db_pool.get_conn", return_value=BrokenConnection()), \
             patch("db.db_pool.put_conn"):
            with self.assertLogs("views.analysis_views", level="ERROR"):
                response = APIClient().get("/api/stocks/analysis/stocks/000001/financials")

        self.assertEqual(response.status_code, 500)
        self.assertNotIn("secret-internal-detail", response.data["error"])
