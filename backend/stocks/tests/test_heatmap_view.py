"""热力图/更新健康看板接口测试（views/heatmap.py）。

覆盖：参数校验、SQL 拼接、交易日历驱动的状态判定（含法定节假日）、
基准日解析、排序、以及数据库/股票列表异常时的降级行为。
"""

from datetime import date, datetime, time, timedelta
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase, RequestFactory

from views.heatmap import (
    HeatmapDataView,
    MAX_HEATMAP_LIMIT,
    classify_status,
    count_trading_days_between,
    resolve_reference_date,
)


class HeatmapTestCase(SimpleTestCase):
    def setUp(self):
        self.factory = RequestFactory()
        self.stocks = [
            {"code": "600000", "name": "浦发银行", "market": "SH"},
            {"code": "000001", "name": "平安银行", "market": "SZ"},
        ]
        # 一段包含国庆假期的开市日序列（10-01..10-07 休市，10-08 复市）
        self.open_days = [
            date(2026, 9, 28),
            date(2026, 9, 29),
            date(2026, 9, 30),
            date(2026, 10, 8),
            date(2026, 10, 9),
        ]

    def _get(self, query="", rows=None, conn_error=None, stocks=None,
             open_days=None, reference=date(2026, 10, 8)):
        """发起 GET，返回 (status_code, payload, conn_mock)。"""
        conn = MagicMock()
        if conn_error:
            conn.execute.side_effect = conn_error
        else:
            conn.execute.return_value = rows or []

        request = self.factory.get(f"/api/stocks/data/heatmap{query}")
        with patch("views.heatmap.get_conn", return_value=conn), \
             patch("views.heatmap.put_conn") as put_conn, \
             patch("views.heatmap.load_open_days",
                   return_value=(self.open_days if open_days is None else open_days, True)), \
             patch("views.heatmap.resolve_reference_date", return_value=reference), \
             patch("global_config.stock_info.StockInfo.get_all_stocks",
                   return_value=self.stocks if stocks is None else stocks):
            response = HeatmapDataView.as_view()(request)
        self.put_conn = put_conn
        return response.status_code, response.data, conn


class ParameterValidationTests(HeatmapTestCase):
    def test_non_numeric_period_rejected(self):
        status, payload, _ = self._get("?period=abc")
        self.assertEqual(status, 400)
        self.assertEqual(payload["error"], "Invalid parameters")

    def test_non_numeric_limit_rejected(self):
        status, payload, _ = self._get("?limit=abc")
        self.assertEqual(status, 400)

    def test_defaults_are_10_and_100(self):
        status, payload, _ = self._get()
        self.assertEqual(status, 200)
        self.assertEqual(payload["period"], 10)

    def test_echoes_parsed_params(self):
        _, payload, _ = self._get("?period=20&limit=5")
        self.assertEqual(payload["period"], 20)
        self.assertEqual(payload["type"], "none")

    def test_period_is_clamped(self):
        _, payload, _ = self._get("?period=99999")
        self.assertEqual(payload["period"], 250)


class QueryConstructionTests(HeatmapTestCase):
    def test_limit_is_interpolated_as_int(self):
        _, _, conn = self._get("?limit=42")
        sql = conn.execute.call_args[0][0]
        self.assertIn("LIMIT 42", sql)

    def test_orders_most_lagged_first_in_sql(self):
        # 必须按滞后（last_date 升序）取 top-N；若按 code 截断，只会取到代码最小的 N 只
        _, _, conn = self._get("?limit=10")
        sql = conn.execute.call_args[0][0]
        self.assertIn("ORDER BY last_date ASC", sql)

    def test_limit_is_capped(self):
        _, _, conn = self._get("?limit=999999")
        sql = conn.execute.call_args[0][0]
        self.assertIn(f"LIMIT {MAX_HEATMAP_LIMIT}", sql)

    def test_queries_base_table_with_partition_pruning(self):
        _, _, conn = self._get()
        sql = conn.execute.call_args[0][0]
        self.assertIn("FROM stock_daily", sql)
        self.assertIn("date >= today() - 365", sql)

    def test_connection_is_returned(self):
        self._get()
        self.put_conn.assert_called_once()

    def test_connection_returned_even_on_error(self):
        self._get(conn_error=RuntimeError("clickhouse down"))
        self.put_conn.assert_called_once()


class ReferenceMetadataTests(HeatmapTestCase):
    def test_payload_exposes_reference_metadata(self):
        _, payload, _ = self._get()
        self.assertEqual(payload["reference_date"], "2026-10-08")
        self.assertEqual(payload["lagged_threshold"], 10)
        self.assertTrue(payload["calendar_available"])
        self.assertIn("data_update_time", payload)


class ResultMappingTests(HeatmapTestCase):
    def test_maps_code_to_stock_name(self):
        _, payload, _ = self._get(rows=[("600000", date(2026, 10, 8))])
        self.assertEqual(payload["data"][0]["name"], "浦发银行")

    def test_unknown_code_falls_back_to_code(self):
        _, payload, _ = self._get(rows=[("999999", date(2026, 10, 8))])
        self.assertEqual(payload["data"][0]["name"], "999999")

    def test_same_day_is_fresh(self):
        _, payload, _ = self._get(rows=[("600000", date(2026, 10, 8))])
        self.assertEqual(payload["data"][0]["status"], "fresh")
        self.assertEqual(payload["data"][0]["trading_days_diff"], 0)

    def test_previous_open_day_is_good(self):
        # 09-30 是 10-08 前的最后一个开市日 -> 交易日差 1
        _, payload, _ = self._get(rows=[("600000", date(2026, 9, 30))])
        self.assertEqual(payload["data"][0]["trading_days_diff"], 1)
        self.assertEqual(payload["data"][0]["status"], "good")

    def test_holiday_is_not_counted_as_trading_day(self):
        # 09-29 -> 10-08：中间的 10-01..10-07 全为休市，只应计 09-30 与 10-08
        _, payload, _ = self._get(rows=[("600000", date(2026, 9, 29))])
        self.assertEqual(payload["data"][0]["trading_days_diff"], 2)

    def test_lagged_beyond_threshold(self):
        _, payload, _ = self._get("?period=1", rows=[("600000", date(2026, 9, 28))])
        self.assertEqual(payload["data"][0]["status"], "lagged")

    def test_missing_last_update_is_unknown(self):
        _, payload, _ = self._get(rows=[("600000", None)])
        self.assertEqual(payload["data"][0]["status"], "unknown")
        self.assertIsNone(payload["data"][0]["trading_days_diff"])

    def test_ordering_most_lagged_first(self):
        rows = [
            ("600000", date(2026, 10, 8)),  # diff 0
            ("000001", date(2026, 9, 28)),  # diff 4
        ]
        _, payload, _ = self._get(rows=rows)
        self.assertEqual([d["code"] for d in payload["data"]], ["000001", "600000"])

    def test_accepts_string_dates_from_clickhouse(self):
        _, payload, _ = self._get(rows=[("600000", "2026-10-08")])
        self.assertEqual(payload["data"][0]["status"], "fresh")

    def test_total_matches_returned_count(self):
        _, payload, _ = self._get(rows=[("600000", date(2026, 10, 8))])
        self.assertEqual(payload["total"], len(payload["data"]))


class DegradationTests(HeatmapTestCase):
    def test_database_error_returns_empty_not_500(self):
        status, payload, _ = self._get(conn_error=RuntimeError("clickhouse down"))
        self.assertEqual(status, 200)
        self.assertEqual(payload["data"], [])
        self.assertEqual(payload["total"], 0)

    def test_stock_info_error_returns_empty_not_500(self):
        request = self.factory.get("/api/stocks/data/heatmap")
        with patch("views.heatmap.get_conn", return_value=MagicMock()), \
             patch("views.heatmap.put_conn"), \
             patch("views.heatmap.load_open_days", return_value=(self.open_days, True)), \
             patch("views.heatmap.resolve_reference_date", return_value=date(2026, 10, 8)), \
             patch("global_config.stock_info.StockInfo.get_all_stocks",
                   side_effect=RuntimeError("stock list unavailable")):
            response = HeatmapDataView.as_view()(request)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["data"], [])


class PureHelperTests(SimpleTestCase):
    """纯函数判定逻辑，不依赖 Django/数据库。"""

    OPEN = [date(2026, 9, 28), date(2026, 9, 29), date(2026, 9, 30),
            date(2026, 10, 8), date(2026, 10, 9)]

    def test_count_skips_holidays(self):
        self.assertEqual(
            count_trading_days_between(date(2026, 9, 30), date(2026, 10, 8), self.OPEN, True),
            1,
        )

    def test_count_same_day_is_zero(self):
        self.assertEqual(
            count_trading_days_between(date(2026, 10, 8), date(2026, 10, 8), self.OPEN, True),
            0,
        )

    def test_count_missing_returns_none(self):
        self.assertIsNone(count_trading_days_between(None, date(2026, 10, 8), self.OPEN, True))

    def test_count_fallback_uses_weekdays(self):
        # 无日历时按工作日近似：09-30(三) -> 10-08(四) 之间有 10-01,02,05,06,07,08 = 6 个工作日
        self.assertEqual(
            count_trading_days_between(date(2026, 9, 30), date(2026, 10, 8), None, False),
            6,
        )

    def test_reference_before_update_time_uses_prior_open_day(self):
        # 2026-10-08 10:00，未过 16:30 -> 基准日回退到 09-30（假期后首个交易日之前）
        ref = resolve_reference_date(
            datetime(2026, 10, 8, 10, 0), self.OPEN, True
        )
        self.assertEqual(ref, date(2026, 9, 30))

    def test_reference_after_update_time_uses_today(self):
        ref = resolve_reference_date(
            datetime(2026, 10, 8, 17, 0), self.OPEN, True
        )
        self.assertEqual(ref, date(2026, 10, 8))

    def test_reference_on_holiday_uses_last_open_day(self):
        # 2026-10-05（周一）是国庆休市，基准日应回退到 09-30
        ref = resolve_reference_date(
            datetime(2026, 10, 5, 20, 0), self.OPEN, True
        )
        self.assertEqual(ref, date(2026, 9, 30))

    def test_reference_without_calendar_uses_weekday(self):
        # 无日历时 2026-10-05 10:00 -> 回退到最近工作日 10-02（周五）
        ref = resolve_reference_date(datetime(2026, 10, 5, 10, 0), None, False)
        self.assertEqual(ref, date(2026, 10, 2))

    def test_classify_status_boundaries(self):
        self.assertEqual(classify_status(0, 10), "fresh")
        self.assertEqual(classify_status(1, 10), "good")
        self.assertEqual(classify_status(2, 10), "recent")
        self.assertEqual(classify_status(10, 10), "stale")
        self.assertEqual(classify_status(11, 10), "lagged")
        self.assertEqual(classify_status(None, 10), "unknown")
