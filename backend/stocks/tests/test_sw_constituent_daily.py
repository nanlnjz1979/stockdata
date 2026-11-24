"""单只股票日线序列（拥挤度抽屉展开个股用）的计算与接口测试。

覆盖：复权口径、交易日窗口截断、无效收盘价过滤、名称缺失不失败，
以及接口的参数校验与错误映射。全部使用假连接，不依赖真实 ClickHouse。
"""

from datetime import date
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase
from rest_framework.test import APIClient

from stocks.sw_constituent_daily import (
    DEFAULT_DAYS,
    MAX_DAYS,
    StockDailySeriesError,
    StockDailySeriesNotFound,
    _normalize_code,
    _normalize_days,
    load_series,
)
from views import sw_constituent_daily_api as api


URL = "/api/stocks/sw/constituents/603696/daily"


def _bars(count, start=date(2026, 10, 12)):
    """生成 count 根连续交易日 K 线（跳过周末）。"""
    out = []
    day = start
    while len(out) < count:
        if day.weekday() < 5:
            out.append((day.isoformat(), 10.0, 12.0, 9.0, 11.0,
                        1000, 1_000_000.0, 0.02))
        day = date.fromordinal(day.toordinal() + 1)
    return out


class _FakeConn:
    """按 SQL 关键字分发的假连接。"""

    def __init__(self, bars=(), name="安记食品"):
        self.bars = list(bars)
        self.name = name

    def execute(self, sql, params=None):
        text = " ".join(sql.split())
        if "stock_daily_qfq_v" in text:
            return list(self.bars)
        if "stock_info_v" in text:
            return [(self.name,)] if self.name else []
        return []


class NormalizeInputTests(SimpleTestCase):
    def test_code_must_be_six_digits(self):
        self.assertEqual(_normalize_code("603696"), "603696")
        for bad in (None, "", "abc", "12345", "1234567", "603696x"):
            with self.assertRaises(StockDailySeriesError):
                _normalize_code(bad)

    def test_days_default_and_bounds(self):
        self.assertEqual(_normalize_days(None), DEFAULT_DAYS)
        self.assertEqual(_normalize_days(""), DEFAULT_DAYS)
        self.assertEqual(_normalize_days("10"), 10)
        self.assertEqual(_normalize_days(MAX_DAYS + 100), MAX_DAYS)
        for bad in ("0", "-1", "abc"):
            with self.assertRaises(StockDailySeriesError):
                _normalize_days(bad)


class LoadSeriesTests(SimpleTestCase):
    def test_series_is_ascending_and_sliced_to_trading_days(self):
        conn = _FakeConn(_bars(40))
        payload = load_series(conn, "603696", end=date(2026, 11, 20), days=30)

        self.assertEqual(payload["code"], "603696")
        self.assertEqual(payload["name"], "安记食品")
        self.assertEqual(payload["adjust"], "qfq")
        self.assertEqual(len(payload["series"]), 30)
        dates = [bar["date"] for bar in payload["series"]]
        self.assertEqual(dates, sorted(dates))
        # 保留的是最后 N 个交易日
        self.assertEqual(payload["date"], dates[-1])

    def test_rows_without_valid_close_are_dropped(self):
        bars = _bars(5)
        # 插一行收盘价为 0：K 线画出来是断的，必须整行丢掉
        broken = bars[:2] + [("2026-10-14", 1.0, 1.0, 1.0, 0.0, 0, 0.0, 0.0)] + bars[2:]
        payload = load_series(_FakeConn(broken), "603696", end=date(2026, 11, 20), days=30)

        self.assertEqual(len(payload["series"]), 5)
        self.assertTrue(all(bar["close"] > 0 for bar in payload["series"]))

    def test_missing_name_does_not_fail(self):
        """查不到名称不是错误：抽屉里代码已够用。"""
        payload = load_series(_FakeConn(_bars(3), name=""), "603696",
                              end=date(2026, 11, 20), days=30)
        self.assertEqual(payload["name"], "")

    def test_no_market_data_raises_not_found(self):
        with self.assertRaises(StockDailySeriesNotFound):
            load_series(_FakeConn([]), "603696", end=date(2026, 11, 20), days=30)


class SwConstituentDailyViewTests(TestCase):
    def setUp(self):
        self.client = APIClient()

    def test_get_returns_series(self):
        bars = _bars(10)
        with patch("views.sw_constituent_daily_api.get_conn",
                   return_value=_FakeConn(bars)), \
             patch("views.sw_constituent_daily_api.put_conn"):
            response = self.client.get(URL, {"days": 10, "end": "2026-11-20"})

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["success"])
        self.assertEqual(response.data["contractVersion"], "1.0.0")
        self.assertEqual(response.data["code"], "603696")
        self.assertEqual(len(response.data["series"]), 10)
        self.assertEqual(response.data["series"][0]["date"], bars[0][0])

    def test_invalid_code_returns_400(self):
        response = self.client.get("/api/stocks/sw/constituents/abc/daily")
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")

    def test_invalid_end_returns_400(self):
        response = self.client.get(URL, {"end": "2026/11/20"})
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")

    def test_invalid_days_returns_400(self):
        response = self.client.get(URL, {"days": "0"})
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")

    def test_no_market_data_returns_404(self):
        with patch("views.sw_constituent_daily_api.get_conn",
                   return_value=_FakeConn([])), \
             patch("views.sw_constituent_daily_api.put_conn"):
            response = self.client.get(URL)

        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.data["code"], "STOCK_DAILY_SERIES_NOT_FOUND")

    def test_unexpected_failure_returns_503(self):
        conn = _FakeConn(_bars(3))
        conn.execute = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom"))
        with patch("views.sw_constituent_daily_api.get_conn", return_value=conn), \
             patch("views.sw_constituent_daily_api.put_conn"):
            response = self.client.get(URL)

        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.data["code"], "STOCK_DAILY_SERIES_UNAVAILABLE")
