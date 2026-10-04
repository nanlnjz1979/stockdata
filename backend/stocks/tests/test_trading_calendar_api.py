from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory

from views.trading_calendar_views import TradingCalendarView


class TradingCalendarApiTests(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()
        self.view = TradingCalendarView.as_view()

    @patch("views.trading_calendar_views.Task.objects.filter")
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

    @patch("views.trading_calendar_views.async_task", return_value="task-123")
    @patch("views.trading_calendar_views.Task.objects.filter")
    def test_sync_request_queues_a_persisted_task(self, task_filter, async_task):
        query = MagicMock()
        query.order_by.return_value.first.return_value = None
        task_filter.return_value = query

        response = self.view(self.factory.post("/api/stocks/trading-calendar"))

        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.data["task_id"], "task-123")
        async_task.assert_called_once_with(
            "stocks.tasks.trading_calendar.sync_trading_calendar_job",
            task_name="手动同步交易日历",
            save=True,
        )

    @patch("views.trading_calendar_views.Task.objects.filter")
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
