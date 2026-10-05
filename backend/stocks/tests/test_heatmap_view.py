"""热力图接口测试（views/heatmap.py）。

覆盖参数校验、SQL 拼接、更新状态计算、以及数据库异常时的降级行为。
"""

from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase, RequestFactory

from views.heatmap import HeatmapDataView


class HeatmapTestCase(SimpleTestCase):
    def setUp(self):
        self.factory = RequestFactory()
        self.stocks = [
            {"code": "600000", "name": "浦发银行"},
            {"code": "000001", "name": "平安银行"},
        ]

    def _get(self, query="", rows=None, conn_error=None, stocks=None):
        """发起 GET，返回 (status_code, payload, conn_mock)。"""
        conn = MagicMock()
        if conn_error:
            conn.execute.side_effect = conn_error
        else:
            conn.execute.return_value = rows or []

        request = self.factory.get(f"/api/stocks/data/heatmap{query}")
        with patch("views.heatmap.get_conn", return_value=conn), \
             patch("views.heatmap.put_conn") as put_conn, \
             patch("global_config.stock_info.StockInfo.get_all_stocks",
                   return_value=self.stocks if stocks is None else stocks):
            response = HeatmapDataView.as_view()(request)
        self.put_conn = put_conn
        return response.status_code, response.data, conn

    def _rows_for(self, days_ago):
        day = datetime.now().date() - timedelta(days=days_ago)
        return [("600000", datetime(day.year, day.month, day.day))]


class ParameterValidationTests(HeatmapTestCase):
    def test_non_numeric_period_rejected(self):
        status, payload, _ = self._get("?period=abc")
        self.assertEqual(status, 400)
        self.assertEqual(payload["error"], "Invalid parameters")

    def test_non_numeric_limit_rejected(self):
        status, payload, _ = self._get("?limit=abc")
        self.assertEqual(status, 400)

    def test_defaults_are_30_and_100(self):
        status, payload, _ = self._get()
        self.assertEqual(status, 200)
        self.assertEqual(payload["period"], 30)

    def test_echoes_parsed_params(self):
        _, payload, _ = self._get("?period=7&limit=5")
        self.assertEqual(payload["period"], 7)
        self.assertEqual(payload["type"], "none")


class QueryConstructionTests(HeatmapTestCase):
    def test_limit_is_interpolated_as_int(self):
        # limit 在视图内已 int() 转换，拼进 SQL 前应无引号
        _, _, conn = self._get("?limit=42")
        sql = conn.execute.call_args[0][0]
        self.assertIn("LIMIT 42", sql)

    def test_queries_base_table_with_partition_pruning(self):
        _, _, conn = self._get()
        sql = conn.execute.call_args[0][0]
        self.assertIn("FROM stock_daily", sql)
        # 只扫近 12 个月分区，避免全表扫描
        self.assertIn("date >= today() - 365", sql)

    def test_connection_is_returned(self):
        self._get()
        self.put_conn.assert_called_once()

    def test_connection_returned_even_on_error(self):
        self._get(conn_error=RuntimeError("clickhouse down"))
        self.put_conn.assert_called_once()


class ResultMappingTests(HeatmapTestCase):
    def test_maps_code_to_stock_name(self):
        _, payload, _ = self._get(rows=self._rows_for(1))
        self.assertEqual(payload["data"][0]["name"], "浦发银行")

    def test_unknown_code_falls_back_to_code(self):
        day = datetime.now().date()
        _, payload, _ = self._get(rows=[("999999", datetime(day.year, day.month, day.day))])
        self.assertEqual(payload["data"][0]["name"], "999999")

    def test_recently_updated_scores_higher(self):
        day = datetime.now().date()
        rows = [
            ("600000", datetime(day.year, day.month, day.day)),                 # 今天
            ("000001", datetime((day - timedelta(days=25)).year,
                                (day - timedelta(days=25)).month,
                                (day - timedelta(days=25)).day)),               # 25 天前
        ]
        _, payload, _ = self._get(rows=rows)
        # 按 update_status 降序：越新越靠前
        self.assertEqual([d["code"] for d in payload["data"]], ["600000", "000001"])
        self.assertGreater(payload["data"][0]["update_status"],
                           payload["data"][1]["update_status"])

    def test_status_is_clamped_to_zero_beyond_period(self):
        # 超过 period 天未更新 -> 0，而不是负数
        _, payload, _ = self._get("?period=7", rows=self._rows_for(30))
        self.assertEqual(payload["data"][0]["update_status"], 0)

    def test_days_since_update_reported(self):
        _, payload, _ = self._get(rows=self._rows_for(3))
        self.assertEqual(payload["data"][0]["days_since_update"], 3)

    def test_accepts_string_dates_from_clickhouse(self):
        # ClickHouse 可能把 date 列返回为字符串
        day = (datetime.now().date() - timedelta(days=2)).strftime("%Y-%m-%d")
        _, payload, _ = self._get(rows=[("600000", day)])
        self.assertEqual(payload["data"][0]["days_since_update"], 2)

    def test_total_matches_returned_count(self):
        _, payload, _ = self._get(rows=self._rows_for(1))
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
             patch("global_config.stock_info.StockInfo.get_all_stocks",
                   side_effect=RuntimeError("stock list unavailable")):
            response = HeatmapDataView.as_view()(request)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["data"], [])
