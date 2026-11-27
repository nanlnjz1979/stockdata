"""申万行业成分股抽屉的计算与接口测试。

覆盖：当日 / 5 日 / 20 日涨跌幅、历史不足与停牌口径、汇总统计，
以及接口的参数校验和错误映射。全部使用既有表的假连接，不依赖真实
ClickHouse。
"""

from datetime import date
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase
from rest_framework.test import APIClient

from stocks.sw_constituents import (
    ConstituentsNotFound,
    SwConstituentsError,
    _distribution,
    build_payload,
)
from views import sw_constituents_api as api


URL = "/api/stocks/sw/constituents"


def _daily(days, start=date(2026, 10, 1)):
    """生成连续交易日（跳过周末）。"""
    out = []
    day = start
    while len(out) < days:
        if day.weekday() < 5:
            out.append(day.isoformat())
        day = day.fromordinal(day.toordinal() + 1)
    return out


class _FakeConn:
    """按 SQL 关键字分发的假连接。"""

    def __init__(self, members=(), history_rows=()):
        self.members = list(members)
        self.history_rows = list(history_rows)

    def execute(self, sql, params=None):
        text = " ".join(sql.split())
        if "sw_industry_stocks_v" in text:
            return list(self.members)
        if "stock_daily" in text:
            return list(self.history_rows)
        return []


def _history(code, closes, amounts=None):
    amounts = amounts or [1_0000_0000.0] * len(closes)
    return [
        (code, day, close, amount)
        for day, close, amount in zip(_daily(len(closes)), closes, amounts)
    ]


class BuildPayloadTests(SimpleTestCase):
    def test_distribution_includes_flat_and_has_no_boundary_double_count(self):
        flat_counts = {
            item["label"]: item["count"]
            for item in _distribution([0.0])
        }
        upper_boundary_counts = {
            item["label"]: item["count"]
            for item in _distribution([5.0])
        }

        self.assertEqual(flat_counts["0 ~ 5%"], 1)
        self.assertEqual(sum(flat_counts.values()), 1)
        self.assertEqual(upper_boundary_counts["0 ~ 5%"], 0)
        self.assertEqual(upper_boundary_counts["≥ 5%"], 1)
        self.assertEqual(sum(upper_boundary_counts.values()), 1)

    def test_computes_one_five_and_twenty_day_returns(self):
        days = _daily(21)
        closes = [100.0 + index for index in range(21)]
        conn = _FakeConn(
            members=[("000001", "测试股份", "家用电器")],
            history_rows=_history("000001", closes),
        )

        payload = build_payload(conn, level="1", industry="家用电器", end=date(2026, 11, 30))

        self.assertEqual(payload["date"], days[-1])
        stock = payload["stocks"][0]
        self.assertAlmostEqual(stock["pct1d"], round((120.0 / 119.0 - 1.0) * 100, 2))
        self.assertAlmostEqual(stock["pct5d"], round((120.0 / 115.0 - 1.0) * 100, 2))
        self.assertAlmostEqual(stock["pct20d"], round((120.0 / 100.0 - 1.0) * 100, 2))

    def test_insufficient_history_returns_null_not_zero(self):
        conn = _FakeConn(
            members=[("000001", "测试股份", "家用电器")],
            history_rows=_history("000001", [100.0, 101.0, 102.0]),
        )

        payload = build_payload(conn, level="1", industry="家用电器", end=date(2026, 11, 30))

        stock = payload["stocks"][0]
        self.assertIsNotNone(stock["pct1d"])
        self.assertIsNone(stock["pct5d"])
        self.assertIsNone(stock["pct20d"])

    def test_stock_without_current_day_quote_is_excluded_from_counts(self):
        days = _daily(21)
        history = _history("000001", [100.0] * 21)
        # 第二只股票最后一条行情不在行业最新交易日，按停牌处理。
        history += _history("000002", [50.0] * 20)[:-1]
        conn = _FakeConn(
            members=[
                ("000001", "测试股份", "家用电器"),
                ("000002", "停牌股份", "家用电器"),
            ],
            history_rows=history,
        )

        payload = build_payload(conn, level="1", industry="家用电器", end=date(2026, 11, 30))

        suspended = next(item for item in payload["stocks"] if item["code"] == "000002")
        self.assertEqual(payload["date"], days[-1])
        self.assertIsNone(suspended["close"])
        self.assertIsNone(suspended["amount"])
        self.assertIsNone(suspended["pct1d"])
        self.assertIsNone(suspended["pct5d"])
        self.assertIsNone(suspended["pct20d"])
        self.assertEqual(payload["summary"]["noQuote"], 1)
        self.assertEqual(payload["summary"]["flat"], 1)

    def test_summary_counts_median_average_and_amount(self):
        conn = _FakeConn(
            members=[
                ("000001", "测试股份", "家用电器"),
                ("000002", "另一股份", "家用电器"),
                ("000003", "无行情股份", "家用电器"),
            ],
            history_rows=(
                _history("000001", [100.0] * 20 + [110.0], [0.0] * 20 + [2_0000_0000.0])
                + _history("000002", [100.0] * 20 + [90.0], [0.0] * 20 + [1_0000_0000.0])
            ),
        )

        payload = build_payload(conn, level="1", industry="家用电器", end=date(2026, 11, 30))

        summary = payload["summary"]
        self.assertEqual(summary["up"], 1)
        self.assertEqual(summary["down"], 1)
        self.assertEqual(summary["flat"], 0)
        self.assertEqual(summary["noQuote"], 1)
        self.assertAlmostEqual(summary["medianPct1d"], 0.0)
        self.assertAlmostEqual(summary["avgPct1d"], 0.0)
        self.assertAlmostEqual(summary["amount"], 3.0)
        # 110 / 100 - 1 = 10%，90 / 100 - 1 = -10%。
        counts = {item["label"]: item["count"] for item in summary["distribution"]}
        self.assertEqual(counts["≥ 5%"], 1)
        self.assertEqual(counts["≤ -9%"], 1)

    def test_parent_is_returned_for_second_level_industry(self):
        conn = _FakeConn(
            members=[("000001", "测试股份", "家用电器")],
            history_rows=_history("000001", [100.0] * 21),
        )

        payload = build_payload(conn, level="2", industry="小家电", end=date(2026, 11, 30))

        self.assertEqual(payload["level"], "2")
        self.assertEqual(payload["industry"], "小家电")
        self.assertEqual(payload["parent"], "家用电器")

    def test_unknown_industry_raises_not_found(self):
        with self.assertRaises(ConstituentsNotFound):
            build_payload(_FakeConn(), level="1", industry="不存在", end=date(2026, 11, 30))

    def test_invalid_level_raises(self):
        with self.assertRaises(SwConstituentsError):
            build_payload(_FakeConn(), level="3", industry="家用电器")

    def test_blank_industry_raises(self):
        with self.assertRaises(SwConstituentsError):
            build_payload(_FakeConn(), level="1", industry="  ")


class SwConstituentsViewTests(TestCase):
    def setUp(self):
        self.client = APIClient()

    def test_get_returns_contract_envelope(self):
        payload = {
            "contractVersion": "1.0.0",
            "success": True,
            "market": "CN_A",
            "date": "2026-11-20",
            "level": "1",
            "industry": "家用电器",
            "parent": "",
            "constituentCount": 1,
            "quotedCount": 1,
            "summary": {
                "up": 1, "down": 0, "flat": 0, "noQuote": 0,
                "medianPct1d": 1.0, "avgPct1d": 1.0, "amount": 1.0,
                "distribution": [],
            },
            "stocks": [{
                "code": "000001", "name": "测试股份", "close": 10.0,
                "amount": 1.0, "pct1d": 1.0, "pct5d": None, "pct20d": None,
            }],
        }
        with patch("views.sw_constituents_api.get_conn"), \
                patch("views.sw_constituents_api.put_conn"), \
                patch("views.sw_constituents_api.build_payload", return_value=payload):
            response = self.client.get(URL, {"level": "1", "industry": "家用电器"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["contractVersion"], "1.0.0")
        self.assertEqual(response.data["stocks"][0]["code"], "000001")

    def test_invalid_level_returns_400(self):
        with patch("views.sw_constituents_api.get_conn") as get_conn:
            response = self.client.get(URL, {"level": "9", "industry": "家用电器"})

        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")
        get_conn.assert_not_called()

    def test_missing_industry_returns_400(self):
        response = self.client.get(URL, {"level": "1"})

        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")

    def test_unknown_industry_returns_404(self):
        with patch("views.sw_constituents_api.get_conn"), \
                patch("views.sw_constituents_api.put_conn"), \
                patch("views.sw_constituents_api.build_payload",
                      side_effect=ConstituentsNotFound("没有找到该申万行业")):
            response = self.client.get(URL, {"level": "1", "industry": "不存在"})

        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.data["code"], "SW_CONSTITUENTS_NOT_FOUND")

    def test_unexpected_failure_returns_503(self):
        with patch("views.sw_constituents_api.get_conn"), \
                patch("views.sw_constituents_api.put_conn"), \
                patch("views.sw_constituents_api.build_payload",
                      side_effect=RuntimeError("boom")):
            response = self.client.get(URL, {"level": "1", "industry": "家用电器"})

        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.data["code"], "SW_CONSTITUENTS_UNAVAILABLE")

    def test_invalid_end_returns_400(self):
        response = self.client.get(URL, {
            "level": "1", "industry": "家用电器", "end": "2026/11/20",
        })

        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")

    def test_contract_version_is_exposed_in_error(self):
        response = self.client.get(URL, {"level": "1"})

        self.assertEqual(response.data["contractVersion"], api.CONTRACT_VERSION)
