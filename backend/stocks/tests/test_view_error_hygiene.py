"""views 层两类中危问题的回归测试（2026-10-11 审计）。

1. 错误响应不再回传内部异常文本/堆栈——只给归类后的用户可读文案。
2. adjust_factor 状态字典改为就地更新，读写的仍是同一个对象。

这些断言刻意用「内部细节字符串不出现在响应里」的方式验证，避免实现细节
变动时测试跟着漂移。
"""

from unittest.mock import patch

from django.test import SimpleTestCase
from rest_framework.test import APIClient, APIRequestFactory

from views import adjust_factor_views, taskview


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


class AdjustFactorStatusIdentityTests(SimpleTestCase):
    """状态字典必须始终是同一个对象——重绑定会让 pause/resume 写到旧字典。"""

    def test_start_failure_keeps_status_dict_identity(self):
        original = adjust_factor_views.adjust_factor_update_status
        with patch("global_config.stock_info.StockInfo.get_all_stocks",
                   side_effect=RuntimeError("no stock list")):
            response = adjust_factor_views.AdjustFactorUpdateView.as_view()(
                APIRequestFactory().post("/start", {}, format="json"))

        self.assertEqual(response.status_code, 500)
        self.assertIs(adjust_factor_views.adjust_factor_update_status, original)
