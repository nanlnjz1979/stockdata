"""完整性检查接口的输入校验与 SQL 参数化测试。

原先 stock_code 只做非空检查、且被直接拼进 SQL，形如
{"stock_code": "x' OR '1'='1"} 即可注入。现改为白名单校验 + 参数化查询。

另含两类回归：GET 返回缺失股票差集（missing_stocks）；缺失交易日判定统一
走交易日历（_find_missing_dates），阈值不再有 >2 / >3 两套写法。
"""

from datetime import date, datetime
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase

from views.integrity_views import (
    DataIntegrityCheckView,
    _find_missing_dates,
    _normalize_dates,
)


class StockCodeValidationTests(SimpleTestCase):
    """代码格式白名单。"""

    def setUp(self):
        self.view = DataIntegrityCheckView()

    def _validate(self, raw):
        request = MagicMock()
        request.data = {"stock_code": raw}
        return self.view._validate_stock_code(request)

    def test_accepts_six_digit_code(self):
        self.assertEqual(self._validate("000001"), "000001")
        self.assertEqual(self._validate("600000"), "600000")

    def test_accepts_sw_index_code(self):
        self.assertEqual(self._validate("600000.SI"), "600000.SI")

    def test_strips_surrounding_whitespace(self):
        self.assertEqual(self._validate("  000001  "), "000001")

    def test_rejects_sql_injection_attempts(self):
        for payload in (
            "x' OR '1'='1",
            "000001' OR '1'='1",
            "000001'; DROP TABLE stock_daily; --",
            "000001' UNION SELECT 1 --",
            "' OR 1=1 --",
        ):
            self.assertIsNone(self._validate(payload), f"应拒绝: {payload}")

    def test_rejects_non_code_shapes(self):
        for payload in ("abc", "12345", "1234567", "", "   ", "000001.XX",
                        "000001.SI.extra", "00-0001", "000001 OR 1=1"):
            self.assertIsNone(self._validate(payload), f"应拒绝: {payload}")

    def test_rejects_missing_or_none(self):
        request = MagicMock()
        request.data = {}
        self.assertIsNone(self.view._validate_stock_code(request))
        request.data = {"stock_code": None}
        self.assertIsNone(self.view._validate_stock_code(request))

    def test_rejects_non_string_types(self):
        self.assertIsNone(self._validate(["000001"]))
        self.assertIsNone(self._validate({"a": 1}))


class ParameterisedQueryTests(SimpleTestCase):
    """确认查询使用参数化而非字符串拼接。"""

    class RecordingConn:
        def __init__(self, rows):
            self.rows = rows
            self.calls = []

        def execute(self, sql, params=None, *args, **kwargs):
            self.calls.append((sql, params))
            return self.rows

    def test_record_count_uses_parameters(self):
        conn = self.RecordingConn([(42,)])
        result = DataIntegrityCheckView()._get_record_count(conn, "000001")
        self.assertEqual(result, 42)
        sql, params = conn.calls[0]
        self.assertIn("%(code)s", sql)
        self.assertNotIn("000001", sql)          # 值不得出现在 SQL 文本里
        self.assertEqual(params, {"code": "000001"})

    def test_injection_payload_stays_in_parameters(self):
        """即便有人绕过校验直接调用，payload 也只会作为参数值，不进 SQL 文本。"""
        conn = self.RecordingConn([(0,)])
        payload = "x' OR '1'='1"
        DataIntegrityCheckView()._get_record_count(conn, payload)
        sql, params = conn.calls[0]
        self.assertNotIn(payload, sql)
        self.assertEqual(params["code"], payload)


class NormalizeDatesTests(SimpleTestCase):
    """查询返回的日期列归一化。"""

    def test_accepts_datetime_like(self):
        class FakeDT:
            def date(self):
                return date(2026, 9, 30)

        self.assertEqual(_normalize_dates([(FakeDT(),)]), [date(2026, 9, 30)])

    def test_parses_string_with_time(self):
        self.assertEqual(
            _normalize_dates([("2026-09-30 00:00:00",)]), [date(2026, 9, 30)]
        )

    def test_skips_unparsable(self):
        self.assertEqual(_normalize_dates([("not-a-date",)]), [])


class FindMissingDatesTests(SimpleTestCase):
    """缺失交易日判定：只计日历判为开市、数据里缺失的日期。"""

    def test_no_gap_within_threshold(self):
        # 相邻两个交易日间隔不超过阈值时不检查
        self.assertEqual(_find_missing_dates([date(2026, 9, 29), date(2026, 9, 30)]), [])

    def test_detects_trading_day_gap(self):
        # 9/28(一) -> 10/9(五) 之间跨越长假；把 9/29..9/30 视为开市，应报缺失
        dates = [date(2026, 9, 28), date(2026, 10, 9)]
        with patch("global_config.data_fetch.is_trading_day",
                   side_effect=lambda d: d in {date(2026, 9, 29), date(2026, 9, 30)}):
            missing = _find_missing_dates(dates)
        self.assertEqual(missing, ["2026-09-29", "2026-09-30"])

    def test_calendar_unknown_does_not_infer(self):
        from global_config.data_fetch import DataFetchError

        dates = [date(2026, 9, 1), date(2026, 9, 30)]
        with patch("global_config.data_fetch.is_trading_day",
                   side_effect=DataFetchError("日历不可用")):
            self.assertEqual(_find_missing_dates(dates), [])

    def test_weekend_gap_alone_not_reported(self):
        # 9/4(五) -> 9/7(一) 只隔周末，间隔不超过阈值，不检查
        dates = [date(2026, 9, 4), date(2026, 9, 7)]
        with patch("global_config.data_fetch.is_trading_day",
                   side_effect=lambda d: d.weekday() < 5):
            self.assertEqual(_find_missing_dates(dates), [])

    def test_only_trading_days_in_gap_reported(self):
        # 9/4(五) -> 9/8(二)：中间 9/5(六)、9/6(日) 是周末，9/7(一) 是交易日
        # 只有 9/7 应报为缺失
        dates = [date(2026, 9, 4), date(2026, 9, 8)]
        with patch("global_config.data_fetch.is_trading_day",
                   side_effect=lambda d: d.weekday() < 5):
            self.assertEqual(_find_missing_dates(dates), ["2026-09-07"])


class MissingStocksTests(SimpleTestCase):
    """GET 返回基础股票与日线数据的差集，并分页返回代码列表。"""

    class Conn:
        def execute(self, sql, params=None, *a, **k):
            return [("600000",), ("600001",)]

    def _request(self, **params):
        request = MagicMock()
        request.GET = params
        return request

    def test_missing_stocks_is_difference(self):
        view = DataIntegrityCheckView()
        with patch("views.integrity_views.get_conn", return_value=self.Conn()), \
             patch("views.integrity_views.put_conn"), \
             patch("views.integrity_views.StockInfo.get_stock_count", return_value=3), \
             patch("views.integrity_views.StockInfo.get_all_stocks",
                   return_value=[{"code": "600000"}, {"code": "600001"}, {"code": "600002"}]):
            response = view.get(self._request())
        self.assertEqual(response.data["missing_stocks"], ["600002"])
        self.assertEqual(response.data["total"], 3)
        self.assertEqual(response.data["missing"], 1)
        self.assertEqual(response.data["stocks_with_data_count"], 2)
        self.assertEqual(response.data["missing_stocks_count"], 1)

    def test_list_none_omits_code_lists(self):
        """list=none 时只回统计，不带任何代码列表（供只统计的调用方使用）。"""
        view = DataIntegrityCheckView()
        with patch("views.integrity_views.get_conn", return_value=self.Conn()), \
             patch("views.integrity_views.put_conn"), \
             patch("views.integrity_views.StockInfo.get_stock_count", return_value=3), \
             patch("views.integrity_views.StockInfo.get_all_stocks",
                   return_value=[{"code": "600000"}]):
            response = view.get(self._request(list='none'))
        self.assertNotIn("stocks_with_data", response.data)
        self.assertNotIn("missing_stocks", response.data)
        self.assertEqual(response.data["stocks_with_data_count"], 2)

    def test_pagination_limits_and_flags_more(self):
        """分页：page_size 限制单页数量，has_more 标记是否还有下一页。"""
        view = DataIntegrityCheckView()
        many = [{"code": f"{i:06d}"} for i in range(5)]
        with patch("views.integrity_views.get_conn", return_value=self.Conn()), \
             patch("views.integrity_views.put_conn"), \
             patch("views.integrity_views.StockInfo.get_stock_count", return_value=5), \
             patch("views.integrity_views.StockInfo.get_all_stocks", return_value=many):
            page1 = view.get(self._request(list='missing', page=1, page_size=2)).data
        self.assertEqual(len(page1["missing_stocks"]), 2)
        self.assertTrue(page1["missing_stocks_has_more"])
        with patch("views.integrity_views.get_conn", return_value=self.Conn()), \
             patch("views.integrity_views.put_conn"), \
             patch("views.integrity_views.StockInfo.get_stock_count", return_value=5), \
             patch("views.integrity_views.StockInfo.get_all_stocks", return_value=many):
            page3 = view.get(self._request(list='missing', page=3, page_size=2)).data
        self.assertEqual(len(page3["missing_stocks"]), 1)
        self.assertFalse(page3["missing_stocks_has_more"])


class AnalyzeIssuesTests(SimpleTestCase):
    """DataIntegrityCheckView 现在会返回 details.date_gaps。"""

    class Conn:
        def __init__(self):
            self.calls = []

        def execute(self, sql, params=None, *a, **k):
            self.calls.append(sql)
            if "MAX(date)" in sql:
                return [(datetime(2026, 9, 30),)]
            if "DISTINCT" in sql:
                return [(date(2026, 9, 28),), (date(2026, 10, 9),)]
            return []

    def test_date_gaps_present_in_details(self):
        view = DataIntegrityCheckView()
        conn = self.Conn()
        with patch("global_config.data_fetch.is_trading_day",
                   side_effect=lambda d: d in {date(2026, 9, 29)}):
            issues, details = view._analyze_integrity_issues(conn, "600000", 2)
        self.assertIn("date_gaps", details)
        self.assertEqual(details["date_gaps"], ["2026-09-29"])
        self.assertTrue(any("缺失交易日" in i for i in issues))
