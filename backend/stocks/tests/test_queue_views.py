"""队列与状态接口测试（views/views.py）。

覆盖队列启停的守卫条件（未运行时暂停应无效）、停止时的计数降级，
以及状态接口在依赖不可用时的兜底。
"""

from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory

from views.views import (
    DataStatusView,
    QueueUpdatePauseView,
    QueueUpdateResumeView,
    QueueUpdateStopView,
)


class QueueControlTestCase(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()

    def _ctrl(self, running=False, paused=False, **extra):
        state = {"running": running, "paused": paused, "stopping": False}
        state.update(extra)
        return {"state": state}

    def _post(self, view, ctrl):
        with patch("views.views.get_queue_ctrl", return_value=ctrl):
            return view.as_view()(self.factory.post("/x"))


class QueuePauseTests(QueueControlTestCase):
    def test_pauses_running_queue(self):
        ctrl = self._ctrl(running=True, paused=False)
        response = self._post(QueueUpdatePauseView, ctrl)
        self.assertIs(response.data["paused"], True)
        self.assertIs(ctrl["state"]["paused"], True)

    def test_noop_when_not_running(self):
        # 守卫：未运行时暂停不应把 paused 置真，否则下次启动即处于暂停态
        ctrl = self._ctrl(running=False, paused=False)
        response = self._post(QueueUpdatePauseView, ctrl)
        self.assertIs(response.data["paused"], False)
        self.assertIs(ctrl["state"]["paused"], False)

    def test_idempotent_when_already_paused(self):
        ctrl = self._ctrl(running=True, paused=True)
        response = self._post(QueueUpdatePauseView, ctrl)
        self.assertIs(response.data["paused"], True)


class QueueResumeTests(QueueControlTestCase):
    def test_resumes_paused_running_queue(self):
        ctrl = self._ctrl(running=True, paused=True)
        response = self._post(QueueUpdateResumeView, ctrl)
        self.assertIs(response.data["paused"], False)
        self.assertIs(ctrl["state"]["paused"], False)

    def test_noop_when_not_running(self):
        ctrl = self._ctrl(running=False, paused=True)
        self._post(QueueUpdateResumeView, ctrl)
        self.assertIs(ctrl["state"]["paused"], True)

    def test_noop_when_not_paused(self):
        ctrl = self._ctrl(running=True, paused=False)
        self._post(QueueUpdateResumeView, ctrl)
        self.assertIs(ctrl["state"]["paused"], False)


class QueueStopTests(QueueControlTestCase):
    def test_reports_counts_from_orm(self):
        ctrl = self._ctrl(running=True, paused=False, stopping=True)
        orm = MagicMock()
        orm.count_tasks.side_effect = lambda status: 3 if status == "待处理" else 2

        with patch("views.views.get_queue_ctrl", return_value=ctrl), \
             patch("views.views.request_queue_stop", return_value={"stopping": True}), \
             patch("stocks.tasks.QtasksOrm.get_instance", return_value=orm):
            response = QueueUpdateStopView.as_view()(self.factory.post("/x"))

        self.assertEqual(response.data["pending_count"], 3)
        self.assertEqual(response.data["processing_count"], 2)
        self.assertTrue(response.data["stopping"])

    def test_count_failure_degrades_to_zero(self):
        # 计数失败不应让停止接口报错——停止本身已生效
        ctrl = self._ctrl(running=True)

        with patch("views.views.get_queue_ctrl", return_value=ctrl), \
             patch("views.views.request_queue_stop", return_value={"stopping": True}), \
             patch("stocks.tasks.QtasksOrm.get_instance",
                   side_effect=RuntimeError("mongo down")):
            response = QueueUpdateStopView.as_view()(self.factory.post("/x"))

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["pending_count"], 0)
        self.assertEqual(response.data["processing_count"], 0)

    def test_stop_result_fields_are_merged(self):
        ctrl = self._ctrl(running=False)
        with patch("views.views.get_queue_ctrl", return_value=ctrl), \
             patch("views.views.request_queue_stop",
                   return_value={"stopping": True, "message": "已停止"}), \
             patch("stocks.tasks.QtasksOrm.get_instance", return_value=MagicMock()):
            response = QueueUpdateStopView.as_view()(self.factory.post("/x"))
        self.assertEqual(response.data["message"], "已停止")


class UpdateFullGuardTests(SimpleTestCase):
    """全量更新接口的守卫：状态已在跑时不再启动新线程（读状态走加锁路径）。"""

    def setUp(self):
        self.factory = APIRequestFactory()

    def test_already_running_is_rejected(self):
        from views import views as views_module

        with views_module._update_ctrl_lock:
            views_module._update_ctrl['thread'] = object()
            views_module._update_ctrl['state']['running'] = True
        try:
            response = views_module.UpdateFullView.as_view()(
                self.factory.post("/api/stocks/update/full", {}, format="json")
            )
            self.assertFalse(response.data["started"])
            self.assertTrue(response.data["already_running"])
        finally:
            with views_module._update_ctrl_lock:
                views_module._update_ctrl['thread'] = None
                views_module._update_ctrl['state']['running'] = False


class DataStatusTests(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()

    def test_reports_stock_count_and_pool(self):
        with patch("db.db_pool.get_pool_stats", return_value={"size": 5}), \
             patch("global_config.stock_info.StockInfo.get_stock_count", return_value=5300):
            response = DataStatusView.as_view()(self.factory.get("/api/stocks/status"))
        self.assertEqual(response.data["stock_count"], 5300)
        self.assertEqual(response.data["connection_pool"], {"size": 5})

    def test_stock_count_failure_degrades_to_zero(self):
        with patch("db.db_pool.get_pool_stats", return_value={}), \
             patch("global_config.stock_info.StockInfo.get_stock_count",
                   side_effect=RuntimeError("clickhouse down")):
            response = DataStatusView.as_view()(self.factory.get("/api/stocks/status"))
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["stock_count"], 0)

    def test_pool_stats_failure_degrades_to_empty(self):
        with patch("db.db_pool.get_pool_stats", side_effect=RuntimeError("pool down")), \
             patch("global_config.stock_info.StockInfo.get_stock_count", return_value=10):
            response = DataStatusView.as_view()(self.factory.get("/api/stocks/status"))
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["connection_pool"], {})
        self.assertEqual(response.data["stock_count"], 10)
