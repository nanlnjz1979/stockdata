"""申万行业拥挤度矩阵查询接口测试。

覆盖旧实现缺失的三类边界：日期参数校验、显式区间上限、越界区间。
"""

from datetime import date
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase
from rest_framework.test import APIClient

from views import sw_congestion_api as api


URL = "/api/stocks/sw/congestion"

PAYLOAD = {
    "dates": ["2026-11-12", "2026-11-13"],
    "levels": {
        "1": [{
            "code": "L1:传媒",
            "name": "传媒",
            "level": "1",
            "parent": "",
            "constituentCount": 129,
            "latestTurnoverRate": 0.0736,
            "latestAmountRatio": 5.057,
            "latestTurnoverRateFQuantile": 97.35,
            "latestAmountCongestionQuantile": 89.09,
            "series": {
                "turnoverRateFQuantile": [[0, 91.42], [1, 97.35]],
                "amountCongestionQuantile": [[0, 84.17], [1, 89.09]],
            },
        }],
    },
}


class SwCongestionViewTests(TestCase):
    def setUp(self):
        self.client = APIClient()

    def _patches(self, *, dates=5, payload=None, load_error=None):
        return (
            patch("views.sw_congestion_api.get_conn"),
            patch("views.sw_congestion_api.put_conn"),
            patch("views.sw_congestion_api._available_range",
                  return_value=("2010-01-04", "2026-11-17")),
            patch("views.sw_congestion_api._count_dates", return_value=dates),
            patch("views.sw_congestion_api._load_matrix",
                  return_value=payload if payload is not None else PAYLOAD,
                  side_effect=load_error),
        )

    def test_get_returns_contract_envelope(self):
        patches = self._patches()
        with patches[0] as get_conn, patches[1] as put_conn, patches[2], patches[3], patches[4] as load:
            response = self.client.get(URL)

        self.assertEqual(response.status_code, 200)
        data = response.data
        self.assertEqual(data["contractVersion"], "1.0.0")
        self.assertTrue(data["success"])
        self.assertEqual(data["market"], "CN_A")
        self.assertEqual(data["coverageStart"], "2010-01-04")
        self.assertEqual(data["coverageEnd"], "2026-11-17")
        self.assertEqual(data["dates"], PAYLOAD["dates"])
        self.assertIn("1", data["levels"])
        load.assert_called_once()
        get_conn.assert_called_once()
        put_conn.assert_called_once()

    def test_invalid_start_returns_400_without_querying(self):
        patches = self._patches()
        with patches[0], patches[1], patches[2], patches[3], patches[4] as load:
            response = self.client.get(URL, {"start": "not-a-date"})

        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")
        load.assert_not_called()

    def test_start_after_end_returns_400(self):
        patches = self._patches()
        with patches[0], patches[1], patches[2], patches[3], patches[4] as load:
            response = self.client.get(URL, {"start": "2026-11-17", "end": "2026-11-01"})

        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")
        load.assert_not_called()

    def test_window_outside_coverage_returns_404(self):
        patches = self._patches()
        with patches[0], patches[1], patches[2], patches[3], patches[4] as load:
            response = self.client.get(URL, {"start": "2030-01-01"})

        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.data["code"], "SW_CONGESTION_NOT_FOUND")
        load.assert_not_called()

    def test_explicit_range_over_limit_returns_400(self):
        patches = self._patches(dates=251)
        with patches[0], patches[1], patches[2], patches[3], patches[4] as load:
            response = self.client.get(URL, {"start": "2010-01-01", "end": "2026-11-17"})

        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")
        self.assertIn("250", response.data["message"])
        load.assert_not_called()

    def test_days_is_capped_at_250(self):
        patches = self._patches()
        with patches[0], patches[1], patches[2], patches[3] as count, patches[4] as load:
            response = self.client.get(URL, {"days": "999"})

        self.assertEqual(response.status_code, 200)
        count.assert_not_called()
        self.assertEqual(load.call_args.args[4], 250)

    def test_end_only_uses_days_window_instead_of_full_history(self):
        patches = self._patches()
        with patches[0], patches[1], patches[2], patches[3] as count, patches[4] as load:
            response = self.client.get(URL, {"end": "2026-11-17", "days": "250"})

        self.assertEqual(response.status_code, 200)
        count.assert_not_called()
        self.assertEqual(load.call_args.args[4], 250)

    def test_empty_payload_returns_404(self):
        patches = self._patches(payload={"dates": [], "levels": {}})
        with patches[0], patches[1], patches[2], patches[3], patches[4]:
            response = self.client.get(URL)

        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.data["code"], "SW_CONGESTION_NOT_FOUND")

    def test_unexpected_error_returns_503(self):
        patches = self._patches(load_error=RuntimeError("clickhouse down"))
        with patches[0], patches[1], patches[2], patches[3], patches[4]:
            response = self.client.get(URL)

        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.data["code"], "SW_CONGESTION_UNAVAILABLE")


class LoadMatrixTests(SimpleTestCase):
    """矩阵装配：日期轴、点位下标、两级排序。"""

    class _Conn:
        def execute(self, sql, params=None):
            return [
                ("2026-11-12", "L1:传媒", "传媒", "1", "", 129, 0.0600, 4.500, 91.42, 84.17),
                ("2026-11-12", "L1:银行", "银行", "1", "", 120, 0.0200, 1.100, 28.00, 41.00),
                ("2026-11-13", "L1:传媒", "传媒", "1", "", 129, 0.0736, 5.057, 97.35, 89.09),
                ("2026-11-13", "L1:银行", "银行", "1", "", 120, 0.0200, 1.200, 30.10, 40.20),
            ]

    def test_series_use_date_axis_indices_and_latest_is_sorted_first(self):
        payload = api._load_matrix(
            self._Conn(), date(2026, 11, 12), date(2026, 11, 13), None, 2)

        self.assertEqual(payload["dates"], ["2026-11-12", "2026-11-13"])
        industries = payload["levels"]["1"]
        self.assertEqual([item["name"] for item in industries], ["传媒", "银行"])
        self.assertEqual(
            industries[0]["series"]["turnoverRateFQuantile"], [[0, 91.42], [1, 97.35]])
        self.assertEqual(industries[0]["latestTurnoverRateFQuantile"], 97.35)
        self.assertEqual(industries[1]["latestAmountCongestionQuantile"], 40.2)
