"""申万行业拥挤度手动重算入口测试。"""

from unittest.mock import MagicMock, patch

from django.test import TestCase
from django.utils import timezone
from rest_framework.test import APIClient

from stocks.models import TaskRun
from stocks.trading_calendar import CalendarSyncError


JOB_FUNC = "stocks.tasks.sw_congestion_update:sw_congestion_job"
URL = "/api/stocks/sw/congestion/refresh"


def source_result(status="ready", *, message=None, issues=None, checks=None):
    return {
        "ready": status == "ready",
        "status": status,
        "message": message or {
            "ready": "源数据完整，可以重算",
            "incomplete": "源数据尚未完整",
            "not_trading_day": "非交易日，无需重算",
        }.get(status, status),
        "checks": checks or {
            "targetDate": "2026-11-17",
            "stockDailyLatest": "2026-11-17",
            "targetDateHasData": True,
            "industryMappingReady": True,
            "secondLevelMappingReady": True,
            "matchedStocks": 96,
            "dailyStocks": 100,
            "mappingRate": 96.0,
        },
        "issues": list(issues or []),
    }


class SwCongestionRefreshViewTests(TestCase):
    def setUp(self):
        TaskRun.objects.filter(func=JOB_FUNC).delete()
        self.client = APIClient()
        self.conn = MagicMock()

    def _patches(self, checks=None, error=None):
        return (
            patch("views.sw_congestion_api.get_conn", return_value=self.conn),
            patch("views.sw_congestion_api.put_conn"),
            patch("views.sw_congestion_api._available_range",
                  return_value=("2026-01-05", "2026-11-17")),
            patch("views.sw_congestion_api.validate_congestion_sources",
                  return_value=checks or source_result(), side_effect=error),
            patch("stocks.scheduler_light.is_running", return_value=True),
            patch("stocks.scheduler_light.trigger_now"),
            patch("stocks.scheduler_light.trigger_in_thread"),
        )

    def test_get_returns_recent_task_and_source_checks(self):
        run = TaskRun.objects.create(
            name="申万行业拥挤度重算",
            func=JOB_FUNC,
            started=timezone.now(),
            stopped=timezone.now(),
            success=True,
            result="done: rows=3",
        )
        patches = self._patches()
        with patches[0] as get_conn, patches[1] as put_conn, patches[2], patches[3], \
             patches[4], patches[5], patches[6]:
            response = self.client.get(URL)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["task"]["id"], run.id)
        self.assertEqual(response.data["checks"]["status"], "ready")
        self.assertEqual(response.data["coverageStart"], "2026-01-05")
        self.assertEqual(response.data["coverageEnd"], "2026-11-17")
        get_conn.assert_called_once()
        put_conn.assert_called_once_with(self.conn)

    def test_get_remains_available_when_calendar_is_unavailable(self):
        patches = self._patches(error=CalendarSyncError("日历快照不可用"))
        with patches[0], patches[1], patches[2], patches[3], patches[4], patches[5], patches[6]:
            response = self.client.get(URL)

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["success"])
        self.assertEqual(response.data["checks"]["status"], "unavailable")
        self.assertIn("交易日历不可用", response.data["checks"]["message"])

    def test_post_ready_sources_submits_background_job(self):
        def trigger_now(name, func, args, kwargs):
            return TaskRun.objects.create(
                name=name, func=func, started=timezone.now(),
            )

        patches = self._patches()
        with patches[0], patches[1], patches[2], patches[3], patches[4], \
             patches[5] as trigger, patches[6]:
            trigger.side_effect = trigger_now
            response = self.client.post(URL)

        self.assertEqual(response.status_code, 202)
        self.assertTrue(response.data["success"])
        self.assertEqual(response.data["checks"]["status"], "ready")
        # 手动入口必须强制重算：用户明确要求补算时不能被「已是最新」挡住。
        trigger.assert_called_once_with(
            "申万行业拥挤度重算", JOB_FUNC, [], {"force": True},
        )
        self.assertEqual(TaskRun.objects.filter(func=JOB_FUNC).count(), 1)

    def test_post_incomplete_sources_returns_400_without_submitting(self):
        incomplete = source_result(
            "incomplete",
            issues=["股票日线最新日期落后"],
        )
        patches = self._patches(checks=incomplete)
        with patches[0], patches[1], patches[2], patches[3], \
             patches[4], patches[5] as trigger, patches[6]:
            response = self.client.post(URL)

        self.assertEqual(response.status_code, 400)
        self.assertFalse(response.data["success"])
        self.assertEqual(response.data["checks"]["status"], "incomplete")
        self.assertEqual(response.data["checks"]["issues"], ["股票日线最新日期落后"])
        self.assertEqual(response.data["coverageStart"], "2026-01-05")
        self.assertEqual(response.data["coverageEnd"], "2026-11-17")
        trigger.assert_not_called()

    def test_post_non_trading_day_returns_400_without_submitting(self):
        result = source_result("not_trading_day")
        patches = self._patches(checks=result)
        with patches[0], patches[1], patches[2], patches[3], \
             patches[4], patches[5] as trigger, patches[6]:
            response = self.client.post(URL)

        self.assertEqual(response.status_code, 400)
        self.assertFalse(response.data["success"])
        self.assertEqual(response.data["checks"]["status"], "not_trading_day")
        trigger.assert_not_called()

    def test_post_calendar_error_returns_503_without_submitting(self):
        patches = self._patches(error=CalendarSyncError("日历快照不可用"))
        with patches[0], patches[1], patches[2], patches[3], \
             patches[4], patches[5] as trigger, patches[6]:
            response = self.client.post(URL)

        self.assertEqual(response.status_code, 503)
        self.assertFalse(response.data["success"])
        self.assertEqual(response.data["checks"]["status"], "unavailable")
        self.assertIn("交易日历不可用", response.data["checks"]["message"])
        self.assertEqual(response.data["coverageStart"], "2026-01-05")
        self.assertEqual(response.data["coverageEnd"], "2026-11-17")
        trigger.assert_not_called()

    def test_post_returns_202_when_job_is_already_active(self):
        active = TaskRun.objects.create(
            name="申万行业拥挤度重算",
            func=JOB_FUNC,
            started=timezone.now(),
        )
        patches = self._patches()
        with patches[0], patches[1], patches[2], patches[3], \
             patches[4], patches[5] as trigger, patches[6]:
            response = self.client.post(URL)

        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.data["task"]["id"], active.id)
        trigger.assert_not_called()
        self.assertEqual(TaskRun.objects.filter(func=JOB_FUNC).count(), 1)
