"""三个「更新任务」接口族的 status / pause / resume 测试。

views/{financial_data,adjust_factor,index_components}_views.py 的这三个端点
结构完全同构：读写一个模块级状态字典，按 running/paused 推导 status。这里用
参数化方式一次覆盖三份实现，避免逐份复制测试。

注意：这三个视图通过 `from ... import financial_update_status` 引用状态字典。
由于是原地修改（下标赋值），字典对象本身不变，故测试直接读模块属性即可。
"""

import tempfile
import threading
import time
from datetime import datetime
from unittest.mock import patch

from django.conf import settings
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


# (模块, 状态字典名, start 视图, 后台函数名, 线程句柄名, 依赖打桩目标, 依赖返回值, 计数键)
START_FAMILIES = [
    (
        adjust_factor_views, "adjust_factor_update_status",
        adjust_factor_views.AdjustFactorUpdateView,
        "_run_adjust_factor_update", "adjust_factor_thread",
        "global_config.stock_info.StockInfo.get_all_stocks",
        [{"code": "000001"}, {"code": "600000"}], "total_stocks",
    ),
    (
        financial_data_views, "financial_update_status",
        financial_data_views.FinancialDataUpdateView,
        "_run_financial_update", "financial_thread",
        "global_config.stock_info.StockInfo.get_all_stocks",
        [{"code": "000001"}, {"code": "600000"}], "total_stocks",
    ),
    (
        index_components_views, "index_components_update_status",
        index_components_views.IndexComponentsUpdateView,
        "_run_index_components_update", "index_components_thread",
        "global_config.data_fetch.AkshareFetcher.get_all_indices",
        [{"code": "399999", "name": "测试指数"}], "total_indices",
    ),
]


class StartBackgroundTests(SimpleTestCase):
    """start 改为「起后台线程 + 立即返回」后的行为。

    覆盖三件事：接口不等抓取完成就返回、重复 start 被拒且不起第二个线程、
    后台抓取函数跑完后状态落到 completed。
    """

    def setUp(self):
        self.factory = APIRequestFactory()

    def _reset(self, module, dictname):
        state = getattr(module, dictname)
        snapshot = dict(state)
        state.update({
            "running": False, "paused": False, "total_count": 0,
            "updated_count": 0, "status": "idle", "current_code": "-",
            "current_index": "-", "message": "",
        })
        return state, snapshot

    def test_start_returns_before_background_finishes(self):
        for module, dictname, StartView, runner, thread_attr, target, value, _ in START_FAMILIES:
            with self.subTest(module=module.__name__):
                state, snapshot = self._reset(module, dictname)
                entered = threading.Event()
                release = threading.Event()

                def blocking_runner(*args, **kwargs):
                    entered.set()
                    release.wait(timeout=5)

                try:
                    # 财务增量模式会按本地已有 CSV 过滤股票，用临时目录避免命中真实数据
                    with tempfile.TemporaryDirectory() as directory, \
                         patch.object(settings, "BASE_DIR", directory), \
                         patch(target, return_value=value), \
                         patch.object(module, runner, side_effect=blocking_runner):
                        start = time.monotonic()
                        response = StartView.as_view()(
                            self.factory.post("/start", {}, format="json"))
                        elapsed = time.monotonic() - start

                    self.assertEqual(response.status_code, 200)
                    self.assertTrue(response.data["started"])
                    # 后台线程仍阻塞在 blocking_runner 里，接口却已返回
                    self.assertLess(elapsed, 1.0)
                    self.assertTrue(entered.wait(timeout=5))
                    self.assertTrue(state["running"])
                finally:
                    release.set()
                    thread = getattr(module, thread_attr, None)
                    if thread:
                        thread.join(timeout=5)
                    state.clear()
                    state.update(snapshot)

    def test_duplicate_start_is_rejected(self):
        for module, dictname, StartView, runner, _, target, value, _ in START_FAMILIES:
            with self.subTest(module=module.__name__):
                state, snapshot = self._reset(module, dictname)
                state["running"] = True
                try:
                    with patch(target, return_value=value), \
                         patch.object(module, runner) as mocked:
                        response = StartView.as_view()(
                            self.factory.post("/start", {}, format="json"))

                    self.assertEqual(response.status_code, 200)
                    self.assertFalse(response.data["started"])
                    self.assertTrue(response.data.get("already_running"))
                    self.assertEqual(response.data["message"], "已有更新在进行中")
                    mocked.assert_not_called()
                finally:
                    state.clear()
                    state.update(snapshot)


class BackgroundCompletionTests(SimpleTestCase):
    """后台抓取函数跑完后，状态字典落到 completed（同步调用，不起线程）。"""

    def _restore(self, module, dictname, snapshot):
        state = getattr(module, dictname)
        state.clear()
        state.update(snapshot)

    def test_adjust_factor_background_completes(self):
        import pandas as pd

        state = adjust_factor_views.adjust_factor_update_status
        snapshot = dict(state)
        qfq = pd.DataFrame({"日期": ["2026-01-02"], "复权因子": [1.0]})
        hfq = pd.DataFrame({"日期": ["2026-01-02"], "复权因子": [2.0]})
        try:
            with tempfile.TemporaryDirectory() as directory, \
                 patch.object(settings, "BASE_DIR", directory), \
                 patch.object(adjust_factor_views, "AkshareFetcher") as fetcher:
                fetcher.return_value.fetch_stock_adjust_factor.side_effect = [qfq, hfq]
                adjust_factor_views._run_adjust_factor_update(["000001"], auto_load=False)

            self.assertEqual(state["status"], "completed")
            self.assertFalse(state["running"])
            self.assertEqual(state["updated_count"], 1)
        finally:
            self._restore(adjust_factor_views, "adjust_factor_update_status", snapshot)

    def test_financial_background_completes(self):
        import pandas as pd

        state = financial_data_views.financial_update_status
        snapshot = dict(state)
        df = pd.DataFrame({"科目": ["营收"], "金额": [100]})
        try:
            with tempfile.TemporaryDirectory() as directory, \
                 patch.object(settings, "BASE_DIR", directory), \
                 patch.object(financial_data_views, "AkshareFetcher") as fetcher:
                fetcher.return_value.fetch_stock_financial_data.return_value = df
                financial_data_views._run_financial_update(["000001"], auto_load=False)

            self.assertEqual(state["status"], "completed")
            self.assertFalse(state["running"])
            self.assertEqual(state["updated_count"], 1)
        finally:
            self._restore(financial_data_views, "financial_update_status", snapshot)

    def test_index_components_background_completes(self):
        state = index_components_views.index_components_update_status
        snapshot = dict(state)
        # 399999 不在 SUPPORTED_INDEX_CODES，走不到快照入库分支
        indices = [{"code": "399999", "name": "测试指数"}]
        try:
            with tempfile.TemporaryDirectory() as directory, \
                 patch.object(settings, "BASE_DIR", directory), \
                 patch.object(index_components_views, "AkshareFetcher") as fetcher:
                fetcher.return_value.fetch_index_stock_cons.return_value = [
                    {"代码": "000001", "名称": "平安银行"},
                ]
                index_components_views._run_index_components_update(
                    indices, "incremental", False, False, datetime.now())

            self.assertEqual(state["status"], "completed")
            self.assertFalse(state["running"])
            self.assertEqual(state["updated_count"], 1)
        finally:
            self._restore(index_components_views, "index_components_update_status", snapshot)
