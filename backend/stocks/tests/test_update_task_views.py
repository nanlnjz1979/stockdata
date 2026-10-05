"""三个「更新任务」接口族的 status / pause / resume 测试。

views/{financial_data,adjust_factor,index_components}_views.py 的这三个端点
结构完全同构：读写一个模块级状态字典，按 running/paused 推导 status。这里用
参数化方式一次覆盖三份实现，避免逐份复制测试。

注意：这三个视图通过 `from ... import financial_update_status` 引用状态字典。
由于是原地修改（下标赋值），字典对象本身不变，故测试直接读模块属性即可。
"""

from unittest.mock import patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory

from views import (
    adjust_factor_views,
    financial_data_views,
    index_components_views,
)

# (模块, 状态字典名, StatusView, PauseView, ResumeView, 额外字段)
FAMILIES = [
    (
        financial_data_views,
        "financial_update_status",
        financial_data_views.FinancialDataStatusView,
        financial_data_views.FinancialDataPauseView,
        financial_data_views.FinancialDataResumeView,
        "current_code",
    ),
    (
        adjust_factor_views,
        "adjust_factor_update_status",
        adjust_factor_views.AdjustFactorStatusView,
        adjust_factor_views.AdjustFactorPauseView,
        adjust_factor_views.AdjustFactorResumeView,
        "current_code",
    ),
    (
        index_components_views,
        "index_components_update_status",
        index_components_views.IndexComponentsStatusView,
        index_components_views.IndexComponentsPauseView,
        index_components_views.IndexComponentsResumeView,
        "current_index",
    ),
]


class StatusEndpointTests(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()

    def _status(self, module, status_view):
        request = self.factory.get("/status")
        return status_view.as_view()(request)

    def test_reports_module_state(self):
        for module, dictname, StatusView, *_ in FAMILIES:
            with self.subTest(module=module.__name__):
                state = getattr(module, dictname)
                snapshot = dict(state)
                state.update({
                    "running": True, "paused": True, "total_count": 10,
                    "updated_count": 4, "status": "running",
                })
                try:
                    response = self._status(module, StatusView)
                    self.assertEqual(response.status_code, 200)
                    self.assertTrue(response.data["success"])
                    data = response.data["data"]
                    self.assertEqual(data["running"], True)
                    self.assertEqual(data["paused"], True)
                    self.assertEqual(data["total_count"], 10)
                    self.assertEqual(data["updated_count"], 4)
                finally:
                    state.clear()
                    state.update(snapshot)

    def test_exposes_family_specific_field(self):
        # 各接口跟踪「当前处理对象」的字段名不同，需各自暴露
        for module, dictname, StatusView, _, _, extra_field in FAMILIES:
            with self.subTest(module=module.__name__):
                state = getattr(module, dictname)
                snapshot = dict(state)
                state[extra_field] = "000001"
                try:
                    data = self._status(module, StatusView).data["data"]
                    self.assertEqual(data[extra_field], "000001")
                finally:
                    state.clear()
                    state.update(snapshot)


class PauseResumeTests(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()

    def _call(self, view):
        return view.as_view()(self.factory.post("/x"))

    def test_pause_sets_paused_and_status(self):
        for module, dictname, _, PauseView, *_ in FAMILIES:
            with self.subTest(module=module.__name__):
                state = getattr(module, dictname)
                snapshot = dict(state)
                state.update({"running": True, "paused": False, "status": "running"})
                try:
                    response = self._call(PauseView)
                    self.assertTrue(response.data["success"])
                    self.assertIs(response.data["paused"], True)
                    self.assertIs(state["paused"], True)
                    self.assertEqual(state["status"], "paused")
                finally:
                    state.clear()
                    state.update(snapshot)

    def test_resume_restores_running_status_only_when_running(self):
        for module, dictname, _, _, ResumeView, _ in FAMILIES:
            with self.subTest(module=module.__name__):
                state = getattr(module, dictname)
                snapshot = dict(state)
                state.update({"running": True, "paused": True, "status": "paused"})
                try:
                    response = self._call(ResumeView)
                    self.assertIs(response.data["paused"], False)
                    self.assertIs(state["paused"], False)
                    self.assertEqual(state["status"], "running")
                finally:
                    state.clear()
                    state.update(snapshot)

    def test_resume_leaves_status_alone_when_not_running(self):
        # 任务没在跑时恢复，不应把状态改成 running
        for module, dictname, _, _, ResumeView, _ in FAMILIES:
            with self.subTest(module=module.__name__):
                state = getattr(module, dictname)
                snapshot = dict(state)
                state.update({"running": False, "paused": True, "status": "idle"})
                try:
                    self._call(ResumeView)
                    self.assertIs(state["paused"], False)
                    self.assertEqual(state["status"], "idle")
                finally:
                    state.clear()
                    state.update(snapshot)

    def test_pause_is_idempotent(self):
        for module, dictname, _, PauseView, *_ in FAMILIES:
            with self.subTest(module=module.__name__):
                state = getattr(module, dictname)
                snapshot = dict(state)
                state.update({"running": True, "paused": False})
                try:
                    self._call(PauseView)
                    self._call(PauseView)
                    self.assertIs(state["paused"], True)
                finally:
                    state.clear()
                    state.update(snapshot)


class StartEndpointTests(SimpleTestCase):
    """三个 start 端点都会在依赖缺失时返回结构化错误，而不是抛异常。"""

    def setUp(self):
        self.factory = APIRequestFactory()

    def test_financial_start_reports_fetch_failure(self):
        from views.financial_data_views import FinancialDataUpdateView
        with patch("global_config.stock_info.StockInfo.get_all_stocks",
                   side_effect=RuntimeError("no stock list")):
            response = FinancialDataUpdateView.as_view()(
                self.factory.post("/start", {}, format="json")
            )
        self.assertEqual(response.status_code, 500)
        self.assertFalse(response.data["success"])

    def test_adjust_factor_start_reports_fetch_failure(self):
        from views.adjust_factor_views import AdjustFactorUpdateView
        with patch("global_config.stock_info.StockInfo.get_all_stocks",
                   side_effect=RuntimeError("no stock list")):
            response = AdjustFactorUpdateView.as_view()(
                self.factory.post("/start", {}, format="json")
            )
        self.assertEqual(response.status_code, 500)
        self.assertFalse(response.data["success"])

    def test_index_components_start_reports_fetch_failure(self):
        from views.index_components_views import IndexComponentsUpdateView
        with patch("global_config.data_fetch.AkshareFetcher.get_all_indices",
                   side_effect=RuntimeError("akshare down")):
            response = IndexComponentsUpdateView.as_view()(
                self.factory.post("/start", {}, format="json")
            )
        self.assertEqual(response.status_code, 500)
        self.assertFalse(response.data["success"])
