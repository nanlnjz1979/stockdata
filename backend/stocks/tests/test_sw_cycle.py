"""申万行业周期状态计算与接口测试。

覆盖状态判定规则（拥挤度档 × 价格方向）、缺数据时不得臆造状态，
以及接口的参数校验与错误映射。
"""

from datetime import date
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase
from rest_framework.test import APIClient

from stocks.sw_cycle import (
    PHASE_COLD,
    PHASE_COOL,
    PHASE_EXIT,
    PHASE_MAIN,
    PHASE_START,
    PHASE_UNKNOWN,
    PHASE_WARM,
    CycleError,
    _momentum,
    build_payload,
    classify,
)
from views import sw_cycle_api as api


URL = "/api/stocks/sw/cycle"


class ClassifyTests(SimpleTestCase):
    """状态判定：拥挤度分档 × 价格方向。"""

    def test_hot_and_rising_is_main(self):
        self.assertEqual(classify(80.0, 0.05), PHASE_MAIN)

    def test_hot_and_falling_is_exit(self):
        self.assertEqual(classify(80.0, -0.05), PHASE_EXIT)

    def test_mid_and_rising_is_start(self):
        self.assertEqual(classify(50.0, 0.01), PHASE_START)

    def test_mid_and_falling_is_cool(self):
        self.assertEqual(classify(50.0, -0.01), PHASE_COOL)

    def test_cold_and_rising_is_warm(self):
        self.assertEqual(classify(20.0, 0.03), PHASE_WARM)

    def test_cold_and_falling_is_cold(self):
        self.assertEqual(classify(20.0, -0.03), PHASE_COLD)

    def test_boundary_at_75_is_hot(self):
        self.assertEqual(classify(75.0, 0.01), PHASE_MAIN)

    def test_boundary_at_40_is_mid(self):
        self.assertEqual(classify(40.0, 0.01), PHASE_START)

    def test_missing_values_produce_unknown_not_a_signal(self):
        """算不出来必须显式标未知，不能拿缺数据凑一个状态。"""
        self.assertEqual(classify(None, 0.05), PHASE_UNKNOWN)
        self.assertEqual(classify(80.0, None), PHASE_UNKNOWN)
        self.assertEqual(classify(None, None), PHASE_UNKNOWN)

    def test_zero_momentum_counts_as_falling(self):
        """零涨跌算「没涨」，归入下跌一侧，避免与上涨状态混淆。"""
        self.assertEqual(classify(80.0, 0.0), PHASE_EXIT)
        self.assertEqual(classify(20.0, 0.0), PHASE_COLD)


class MomentumTests(SimpleTestCase):
    """20 日涨跌幅按交易日下标计算。"""

    def test_insufficient_history_is_none(self):
        dates = ["2026-01-01", "2026-01-02"]
        closes = {"2026-01-01": 100.0, "2026-01-02": 101.0}

        result = _momentum(closes, dates)

        self.assertEqual(result["2026-01-01"], None)
        self.assertEqual(result["2026-01-02"], None)

    def test_return_uses_trading_day_index_not_calendar_days(self):
        dates = [f"2026-01-{index:02d}" for index in range(1, 23)]
        closes = {day: 100.0 for day in dates}
        closes[dates[-1]] = 110.0

        result = _momentum(closes, dates)

        self.assertAlmostEqual(result[dates[-1]], 0.1)
        # 前 20 天不足窗口；第 21 天（窗口刚好满足）收益为 0。
        self.assertIsNone(result[dates[19]])
        self.assertEqual(result[dates[20]], 0.0)

    def test_missing_close_makes_that_day_none(self):
        dates = [f"2026-01-{index:02d}" for index in range(1, 23)]
        closes = {day: 100.0 for day in dates}
        closes.pop(dates[-1])

        result = _momentum(closes, dates)

        self.assertIsNone(result[dates[-1]])


class _FakeConn:
    """按 SQL 关键字分发的假连接，避免依赖真实 ClickHouse。"""

    def __init__(self, congestion_rows=(), close_rows=(), industry_rows=()):
        self.congestion_rows = list(congestion_rows)
        self.close_rows = list(close_rows)
        self.industry_rows = list(industry_rows)

    def execute(self, sql, params=None):
        text = " ".join(sql.split())
        if "sw_industry_data" in text:
            return list(self.industry_rows)
        if "sw_index" in text:
            return list(self.close_rows)
        if "sw_congestion" in text:
            return list(self.congestion_rows)
        return []


def _daily(days, start=date(2026, 1, 1)):
    """生成连续交易日（跳过周末）。"""
    out = []
    day = start
    while len(out) < days:
        if day.weekday() < 5:
            out.append(day.isoformat())
        day = day.fromordinal(day.toordinal() + 1)
    return out


class BuildPayloadTests(SimpleTestCase):
    """请求时计算：状态、拥挤度、收益都从既有表读出来。"""

    def _conn(self):
        days = _daily(30)
        congestion_rows = [
            (day, "传媒", 90.0) for day in days
        ]
        close_rows = [
            (day, "801760", 100.0 + index) for index, day in enumerate(days)
        ]
        industry_rows = [("传媒", "801760.SI")]
        return _FakeConn(congestion_rows, close_rows, industry_rows)

    def test_payload_contains_phase_and_returns(self):
        payload = build_payload(self._conn(), level="2", days=10, end=date(2026, 1, 30))

        self.assertEqual(payload["contractVersion"], "1.1.0")
        self.assertTrue(payload["success"])
        self.assertIn("2", payload["levels"])
        industry = payload["levels"]["2"][0]
        self.assertEqual(industry["name"], "传媒")
        self.assertEqual(industry["phase"], PHASE_MAIN)
        self.assertEqual(industry["congestion"], 90.0)
        self.assertGreater(industry["momentum20"], 0)
        # 收益单位统一为百分数，与 momentum20 一致。
        self.assertGreater(industry["return20"], 0)
        self.assertGreater(industry["return5"], 0)

    def test_dates_axis_is_capped_by_days(self):
        payload = build_payload(self._conn(), level="2", days=5, end=date(2026, 1, 30))

        self.assertEqual(len(payload["dates"]), 5)

    def test_phase_series_covers_the_date_axis(self):
        """热力图需要逐日状态：点位下标必须与 dates 轴对齐。"""
        payload = build_payload(self._conn(), level="2", days=10, end=date(2026, 1, 30))

        industry = payload["levels"]["2"][0]
        self.assertEqual(len(industry["phaseSeries"]), len(payload["dates"]))
        self.assertEqual(len(industry["congestionSeries"]), len(payload["dates"]))
        # 点位是 [下标, 值]，下标从 0 开始且连续。
        self.assertEqual([point[0] for point in industry["phaseSeries"]],
                         list(range(len(payload["dates"]))))
        self.assertEqual(industry["phaseSeries"][-1][1], PHASE_MAIN)

    def test_phase_series_marks_unknown_when_direction_missing(self):
        """没有指数行情的日期标未知，不能拿缺数据凑一个状态。"""
        days = _daily(30)
        congestion_rows = [(day, "传媒", 90.0) for day in days]
        # 只给最后一天的收盘价，方向全程算不出来。
        close_rows = [(days[-1], "801760", 100.0)]
        conn = _FakeConn(congestion_rows, close_rows, [("传媒", "801760.SI")])

        payload = build_payload(conn, level="2", days=10, end=date(2026, 1, 30))

        industry = payload["levels"]["2"][0]
        self.assertTrue(all(point[1] == PHASE_UNKNOWN for point in industry["phaseSeries"]))

    def test_invalid_level_raises(self):
        with self.assertRaises(CycleError):
            build_payload(self._conn(), level="3", days=10)

    def test_no_congestion_data_raises(self):
        with self.assertRaises(CycleError):
            build_payload(_FakeConn(), level="2", days=10)

    def test_industry_without_index_data_is_unknown_not_guessed(self):
        """没有指数行情的行业必须报未知，不能猜涨跌。"""
        days = _daily(30)
        congestion_rows = [(day, "传媒", 90.0) for day in days]
        conn = _FakeConn(congestion_rows, [], [("传媒", "801760.SI")])

        payload = build_payload(conn, level="2", days=10, end=date(2026, 1, 30))

        industry = payload["levels"]["2"][0]
        self.assertEqual(industry["phase"], PHASE_UNKNOWN)
        self.assertIsNone(industry["momentum20"])


class SwCycleViewTests(TestCase):
    def setUp(self):
        self.client = APIClient()

    def test_get_returns_contract_envelope(self):
        payload = {
            "contractVersion": "1.1.0",
            "success": True,
            "market": "CN_A",
            "coverageEnd": "2026-11-18",
            "dates": ["2026-11-18"],
            "levels": {"2": [{
                "name": "传媒",
                "indexCode": "801760",
                "date": "2026-11-18",
                "phase": "主升",
                "congestion": 90.0,
                "momentum20": 5.2,
                "return5": 1.1,
                "return20": 5.2,
            }]},
        }
        with patch("views.sw_cycle_api.get_conn"), \
                patch("views.sw_cycle_api.put_conn"), \
                patch("views.sw_cycle_api.build_payload", return_value=payload):
            response = self.client.get(URL, {"level": "2", "days": "30"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["contractVersion"], "1.1.0")
        self.assertEqual(response.data["levels"]["2"][0]["phase"], "主升")

    def test_invalid_level_returns_400(self):
        with patch("views.sw_cycle_api.get_conn") as get_conn:
            response = self.client.get(URL, {"level": "9"})

        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")
        get_conn.assert_not_called()

    def test_invalid_days_returns_400(self):
        with patch("views.sw_cycle_api.get_conn") as get_conn:
            response = self.client.get(URL, {"days": "abc"})

        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")
        get_conn.assert_not_called()

    def test_missing_data_returns_404(self):
        with patch("views.sw_cycle_api.get_conn"), \
                patch("views.sw_cycle_api.put_conn"), \
                patch("views.sw_cycle_api.build_payload",
                      side_effect=CycleError("所选区间没有申万行业拥挤度数据")):
            response = self.client.get(URL)

        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.data["code"], "SW_CYCLE_NOT_FOUND")

    def test_unexpected_error_returns_503(self):
        with patch("views.sw_cycle_api.get_conn"), \
                patch("views.sw_cycle_api.put_conn"), \
                patch("views.sw_cycle_api.build_payload",
                      side_effect=RuntimeError("clickhouse down")):
            response = self.client.get(URL)

        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.data["code"], "SW_CYCLE_UNAVAILABLE")

