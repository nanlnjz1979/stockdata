"""交易日历到期可见性与非交易日判断测试。

跨年问题的核心风险是**静默降级**：日历到期后 is_trading_day 抛异常，调用方
捕获后跳过，依赖日历的检查会无声失效。故需要主动暴露剩余天数，并把
is_all_holiday 从硬编码假日表改为读已发布日历。
"""

from datetime import date
from unittest.mock import patch

from django.test import SimpleTestCase

from global_config.utils import is_all_holiday
from stocks.trading_calendar import (
    DEFAULT_END_DATE,
    EXPIRY_WARNING_DAYS,
    OFFICIAL_CLOSURES_CN_A,
    SUPPORTED_CALENDAR_YEAR,
    calendar_expiry_info,
)


class SupportedYearConsistencyTests(SimpleTestCase):
    def test_end_date_derives_from_supported_year(self):
        self.assertEqual(DEFAULT_END_DATE.year, SUPPORTED_CALENDAR_YEAR)
        self.assertEqual(DEFAULT_END_DATE, date(SUPPORTED_CALENDAR_YEAR, 12, 31))

    def test_official_closures_cover_supported_year(self):
        # 提升 SUPPORTED_CALENDAR_YEAR 却忘记补假日表，投影会把节假日当交易日
        years = {day.year for day in OFFICIAL_CLOSURES_CN_A}
        self.assertIn(SUPPORTED_CALENDAR_YEAR, years)

    def test_closures_are_within_supported_year(self):
        for day in OFFICIAL_CLOSURES_CN_A:
            self.assertEqual(day.year, SUPPORTED_CALENDAR_YEAR,
                             f"{day} 不在支持年份内，属多余或误填")


class ExpiryInfoTests(SimpleTestCase):
    def test_ok_when_far_from_expiry(self):
        info = calendar_expiry_info(date(SUPPORTED_CALENDAR_YEAR, 1, 1))
        self.assertEqual(info["state"], "ok")
        self.assertGreater(info["days_remaining"], EXPIRY_WARNING_DAYS)

    def test_expiring_soon_within_warning_window(self):
        info = calendar_expiry_info(DEFAULT_END_DATE - __import__("datetime").timedelta(
            days=EXPIRY_WARNING_DAYS - 1))
        self.assertEqual(info["state"], "expiring_soon")
        self.assertIn("到期", info["message"])

    def test_exactly_at_warning_boundary_is_expiring_soon(self):
        import datetime as dt
        info = calendar_expiry_info(DEFAULT_END_DATE - dt.timedelta(days=EXPIRY_WARNING_DAYS))
        self.assertEqual(info["state"], "expiring_soon")

    def test_expired_after_coverage_end(self):
        import datetime as dt
        info = calendar_expiry_info(DEFAULT_END_DATE + dt.timedelta(days=1))
        self.assertEqual(info["state"], "expired")
        self.assertLess(info["days_remaining"], 0)
        self.assertIn("静默跳过", info["message"])

    def test_info_exposes_supported_year_and_end(self):
        info = calendar_expiry_info(date(SUPPORTED_CALENDAR_YEAR, 1, 1))
        self.assertEqual(info["supported_year"], SUPPORTED_CALENDAR_YEAR)
        self.assertEqual(info["coverage_end"], DEFAULT_END_DATE.isoformat())
        self.assertEqual(info["warning_days"], EXPIRY_WARNING_DAYS)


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
