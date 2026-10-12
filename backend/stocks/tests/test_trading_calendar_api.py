from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory

from views.trading_calendar_views import TradingCalendarView


class TradingCalendarApiTests(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()
        self.view = TradingCalendarView.as_view()

    @patch("views.trading_calendar_views.TaskRun.objects.filter")
    @patch("views.trading_calendar_views.get_calendar_snapshot_info")
    @patch("views.trading_calendar_views.put_conn")
    @patch("views.trading_calendar_views.get_conn")
    def test_status_returns_calendar_snapshot_and_latest_task(
        self, get_conn, put_conn, get_snapshot, task_filter
    ):
        query = MagicMock()
        query.order_by.return_value.first.return_value = None
        task_filter.return_value = query
        get_conn.return_value = object()
        get_snapshot.return_value = {"coverage_start": "1990-12-19"}

        response = self.view(self.factory.get("/api/stocks/trading-calendar"))

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["calendar"], {"coverage_start": "1990-12-19"})
        self.assertIsNone(response.data["task"])
        put_conn.assert_called_once()

    @patch("views.trading_calendar_views.trigger_now")
    @patch("views.trading_calendar_views.TaskRun.objects.filter")
    def test_sync_request_queues_a_persisted_task(self, task_filter, trigger_now):
        query = MagicMock()
        query.order_by.return_value.first.return_value = None
        task_filter.return_value = query
        trigger_now.return_value = SimpleNamespace(id=123)

        response = self.view(self.factory.post("/api/stocks/trading-calendar"))

        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.data["task_id"], "123")
        trigger_now.assert_called_once_with(
            "手动同步交易日历",
            "stocks.tasks.trading_calendar.sync_trading_calendar_job",
        )

    @patch("views.trading_calendar_views.TaskRun.objects.filter")
    def test_sync_request_reuses_an_existing_active_task(self, task_filter):
        active = SimpleNamespace(
            id="task-active",
            started=None,
            stopped=None,
            success=False,
            result=None,
        )
        query = MagicMock()
        query.order_by.return_value.first.return_value = active
        task_filter.return_value = query

        response = self.view(self.factory.post("/api/stocks/trading-calendar"))

        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.data["task"]["id"], "task-active")
        self.assertEqual(response.data["task"]["status"], "queued")

    @patch("views.trading_calendar_views.get_calendar_snapshot_info", return_value={})
    @patch("views.trading_calendar_views.put_conn")
    @patch("views.trading_calendar_views.get_conn", return_value=object())
    @patch("views.trading_calendar_views.TaskRun.objects.filter")
    def test_numeric_task_id_filters_by_int(
        self, task_filter, get_conn, put_conn, get_snapshot
    ):
        query = MagicMock()
        query.filter.return_value.first.return_value = None
        task_filter.return_value = query

        response = self.view(self.factory.get("/api/stocks/trading-calendar?task_id=7"))

        self.assertEqual(response.status_code, 200)
        query.filter.assert_called_once_with(id=7)

    @patch("views.trading_calendar_views.get_calendar_snapshot_info", return_value={})
    @patch("views.trading_calendar_views.put_conn")
    @patch("views.trading_calendar_views.get_conn", return_value=object())
    @patch("views.trading_calendar_views.TaskRun.objects.filter")
    def test_non_numeric_task_id_falls_back_without_error(
        self, task_filter, get_conn, put_conn, get_snapshot
    ):
        # 非数字 task_id 不应让整型过滤抛错变 500，而是回传 queued 占位
        task_filter.return_value = MagicMock()

        response = self.view(self.factory.get("/api/stocks/trading-calendar?task_id=abc"))

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["task"]["id"], "abc")
        self.assertEqual(response.data["task"]["status"], "queued")

    @patch("views.trading_calendar_views.trigger_now")
    @patch("views.trading_calendar_views.TaskRun.objects.filter")
    def test_sync_failure_returns_503(self, task_filter, trigger_now):
        query = MagicMock()
        query.order_by.return_value.first.return_value = None
        task_filter.return_value = query
        trigger_now.side_effect = RuntimeError("调度器不可用")

        response = self.view(self.factory.post("/api/stocks/trading-calendar"))

        self.assertEqual(response.status_code, 503)
        self.assertFalse(response.data["success"])
