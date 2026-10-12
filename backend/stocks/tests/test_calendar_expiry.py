"""交易日历覆盖边界与到期可见性测试。

边界由**数据源**决定（原先硬编码年份），故重点验证：
- 数据源扩展时边界自动跟随，无需改代码
- 数据源未覆盖的日期仍拒绝投影（不猜）
- 到期状态与告警时机
"""

from datetime import date, timedelta
from unittest.mock import patch

from django.test import SimpleTestCase

from global_config.utils import is_all_holiday
from stocks.trading_calendar import (
    EXPIRY_WARNING_DAYS,
    OFFICIAL_CLOSURES_CN_A,
    CalendarSyncError,
    build_calendar_rows,
    calendar_expiry_info,
    official_closure_years,
    supported_calendar_end,
)
from stocks.tasks.trading_calendar import sync_trading_calendar_job

CLOSURE_YEAR = max(day.year for day in OFFICIAL_CLOSURES_CN_A)
CLOSURE_END = date(CLOSURE_YEAR, 12, 31)


class SupportedCalendarEndTests(SimpleTestCase):
    """边界推导：取数据源终点与已公布休市安排的较大者。"""

    def test_uses_closures_when_no_source(self):
        self.assertEqual(supported_calendar_end(), CLOSURE_END)

    def test_source_within_closure_year(self):
        self.assertEqual(supported_calendar_end(date(2026, 6, 30)), CLOSURE_END)

    def test_source_beyond_closure_year_extends_boundary(self):
        # 关键行为：数据源发布新年度后边界自动扩展，无需改代码
        self.assertEqual(supported_calendar_end(date(2027, 12, 31)),
                         date(2027, 12, 31))

    def test_boundary_is_never_before_closures(self):
        self.assertGreaterEqual(supported_calendar_end(date(2020, 1, 1)), CLOSURE_END)


class ProjectionSafetyTests(SimpleTestCase):
    """超出可用边界时仍拒绝投影——保持原有安全语义。"""

    def test_rejects_projection_beyond_boundary(self):
        with self.assertRaises(CalendarSyncError):
            build_calendar_rows(
                {date(2026, 1, 5)}, date(2026, 1, 5), CLOSURE_END + timedelta(days=4)
            )

    def test_rejects_dates_before_source_coverage(self):
        with self.assertRaises(CalendarSyncError):
            build_calendar_rows(
                {date(1990, 12, 20)}, date(1990, 12, 19), date(1990, 12, 20)
            )

    def test_accepts_up_to_boundary(self):
        rows = build_calendar_rows(
            {date(2026, 1, 5)}, date(2026, 1, 5), date(2026, 1, 5)
        )
        self.assertEqual(len(rows), 1)

    def test_boundary_follows_extended_source(self):
        # 数据源覆盖到 2027 时，请求 2027 的日期应被接受
        rows = build_calendar_rows(
            {date(2027, 1, 4)}, date(2027, 1, 4), date(2027, 1, 4)
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["is_open"], 1)


class ExpiryInfoTests(SimpleTestCase):
    def test_ok_when_far_from_expiry(self):
        info = calendar_expiry_info(date(CLOSURE_YEAR, 1, 1))
        self.assertEqual(info["state"], "ok")
        self.assertGreater(info["days_remaining"], EXPIRY_WARNING_DAYS)

    def test_expiring_soon_within_warning_window(self):
        info = calendar_expiry_info(CLOSURE_END - timedelta(days=EXPIRY_WARNING_DAYS - 1))
        self.assertEqual(info["state"], "expiring_soon")

    def test_exactly_at_warning_boundary(self):
        info = calendar_expiry_info(CLOSURE_END - timedelta(days=EXPIRY_WARNING_DAYS))
        self.assertEqual(info["state"], "expiring_soon")

    def test_expired_after_coverage_end(self):
        info = calendar_expiry_info(CLOSURE_END + timedelta(days=1))
        self.assertEqual(info["state"], "expired")
        self.assertLess(info["days_remaining"], 0)
        self.assertIn("静默跳过", info["message"])

    def test_explicit_coverage_end_is_used(self):
        # 状态接口传入已发布快照的 coverage_end，而非代码支持的边界
        info = calendar_expiry_info(date(2026, 1, 1), coverage_end=date(2026, 6, 30))
        self.assertEqual(info["coverage_end"], "2026-06-30")
        self.assertEqual(info["state"], "ok")

    def test_published_coverage_shorter_than_boundary_is_reported(self):
        # 数据源已更新但尚未重新同步时，应以快照为准提示到期
        info = calendar_expiry_info(CLOSURE_END, coverage_end=CLOSURE_END)
        self.assertEqual(info["state"], "expiring_soon")

    def test_exposes_closure_years(self):
        info = calendar_expiry_info(date(CLOSURE_YEAR, 1, 1))
        self.assertIn(CLOSURE_YEAR, info["closure_years"])
        self.assertEqual(info["closure_years"], official_closure_years())

    def test_unknown_when_no_boundary(self):
        with patch("stocks.trading_calendar.supported_calendar_end",
                   side_effect=CalendarSyncError("no data")):
            info = calendar_expiry_info(date(2026, 1, 1))
        self.assertEqual(info["state"], "unknown")
        self.assertIsNone(info["coverage_end"])


class IsAllHolidayTests(SimpleTestCase):
    """改用已发布日历后，农历节日不再漏判。"""

    CALENDAR = {
        date(2026, 4, 4): False,   # 周六
        date(2026, 4, 5): False,   # 周日
        date(2026, 4, 6): False,   # 清明补休
        date(2026, 2, 17): False,  # 春节
        date(2026, 1, 5): True,    # 普通周一
    }

    def _run(self, start, end):
        with patch("stocks.trading_calendar.get_published_calendar",
                   return_value=self.CALENDAR):
            return is_all_holiday(start, end)

    def test_full_holiday_range_is_true(self):
        self.assertTrue(self._run(date(2026, 4, 4), date(2026, 4, 6)))

    def test_lunar_holiday_is_detected(self):
        # 旧硬编码表只有阳历节日，春节会被漏判为「有交易日」
        self.assertTrue(self._run(date(2026, 2, 17), date(2026, 2, 17)))

    def test_qingming_makeup_day_is_detected(self):
        # 2026 清明官方休市为 4/6；旧表写的是 0404，会漏判
        self.assertTrue(self._run(date(2026, 4, 6), date(2026, 4, 6)))

    def test_range_containing_trading_day_is_false(self):
        self.assertFalse(self._run(date(2026, 1, 5), date(2026, 1, 5)))

    def test_inverted_range_is_false(self):
        self.assertFalse(self._run(date(2026, 4, 6), date(2026, 4, 4)))

    def test_accepts_yyyymmdd_strings(self):
        self.assertTrue(self._run("20260406", "20260406"))

    def test_date_beyond_calendar_is_conservative_false(self):
        # 超出覆盖范围时按「有交易日」处理：误判为 True 会静默漏数据
        self.assertFalse(self._run(date(2026, 4, 4), date(2027, 1, 5)))

    def test_calendar_unavailable_is_conservative_false(self):
        with patch("stocks.trading_calendar.get_published_calendar",
                   side_effect=RuntimeError("日历不可用")):
            self.assertFalse(is_all_holiday(date(2026, 4, 6), date(2026, 4, 6)))


class SyncJobAlertTests(SimpleTestCase):
    """同步任务：到期检查与同步解耦——同步失败也不应吞掉到期告警。"""

    @patch("stocks.tasks.trading_calendar._alert_if_expiring")
    @patch("stocks.tasks.trading_calendar.put_conn")
    @patch("stocks.tasks.trading_calendar.get_conn")
    @patch("stocks.tasks.trading_calendar.sync_trading_calendar")
    def test_alert_runs_and_sync_error_reraises(self, sync, get_conn, put_conn, alert):
        sync.side_effect = RuntimeError("sync boom")
        with self.assertRaises(RuntimeError):
            sync_trading_calendar_job()
        alert.assert_called_once()      # 同步失败仍执行到期检查
        put_conn.assert_called_once()   # 连接仍被归还

    @patch("stocks.tasks.trading_calendar._alert_if_expiring")
    @patch("stocks.tasks.trading_calendar.put_conn")
    @patch("stocks.tasks.trading_calendar.get_conn")
    @patch("stocks.tasks.trading_calendar.sync_trading_calendar")
    def test_returns_snapshot_id_and_alerts_on_success(self, sync, get_conn, put_conn, alert):
        sync.return_value = "snap-1"
        self.assertEqual(sync_trading_calendar_job(), "snap-1")
        alert.assert_called_once()
