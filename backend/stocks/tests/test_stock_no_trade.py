"""无成交名单采集、覆盖护栏与调度测试。"""

from datetime import date, datetime
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase, TestCase

from stocks.models import StockNoTradeDaily, StockNoTradeSyncRun
from stocks.tasks.stock_no_trade import (
    _fetch_tencent_quotes,
    infer_market,
    is_no_trade,
    parse_tencent_quotes,
    sync_stock_no_trade,
    sync_stock_no_trade_job,
)


TRADE_DATE = date(2026, 10, 27)


def quote(code, *, volume=100, open_price=10.0, high=10.2, low=9.8,
          quote_time="20261027150000", market=None, field_count=35):
    return {
        "code": code,
        "market": market or infer_market(code),
        "name": "测试股票",
        "volume": volume,
        "open": open_price,
        "high": high,
        "low": low,
        "quote_time": quote_time,
        "_field_count": field_count,
    }


class TencentQuoteParsingTests(SimpleTestCase):
    def test_infer_market_by_code_prefix(self):
        self.assertEqual(infer_market("600200"), "sh")
        self.assertEqual(infer_market("000001"), "sz")
        self.assertEqual(infer_market("300001"), "sz")
        self.assertEqual(infer_market("430001"), "bj")
        self.assertEqual(infer_market("830001"), "bj")
        self.assertEqual(infer_market("920680"), "bj")
        self.assertEqual(infer_market("ABC"), "")

    def test_parse_tencent_quote_fields_and_datetime(self):
        text = (
            'v_sh600200="1~退市苏吴~600200~0.29~0.29~0.00~0~0~0~'
            '0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~'
            '0.00~0~0.00~0~~20261027090000~0.00~0.00~0.00~0.00~0.29/0/0~";\n'
            'v_sz000001="51~平安银行~000001~11.47~11.30~11.27~913222~607988~'
            '305235~11.46~1804~11.45~4572~11.44~4119~11.43~1774~11.42~1093~'
            '11.47~42~11.48~3020~11.49~427~11.50~3910~11.51~8359~~'
            '20261027120545~0.17~1.50~11.52~11.24~11.47/913222/1041059711~";'
        )
        parsed = parse_tencent_quotes(text)
        self.assertEqual(set(parsed), {"600200", "000001"})
        self.assertEqual(parsed["600200"]["market"], "sh")
        self.assertEqual(parsed["600200"]["quote_time"], "20261027090000")
        self.assertEqual(parsed["600200"]["volume"], 0)
        self.assertEqual(parsed["600200"]["open"], 0.0)
        self.assertEqual(parsed["000001"]["volume"], 913222)
        self.assertEqual(parsed["000001"]["high"], 11.52)
        self.assertEqual(parsed["000001"]["low"], 11.24)

    def test_parse_ignores_invalid_assignments(self):
        self.assertEqual(parse_tencent_quotes('v_pv_none_match="1";'), {})


class NoTradeRuleTests(SimpleTestCase):
    def test_zero_volume_quote_is_no_trade(self):
        item = quote("600200", volume=0, open_price=0, high=0, low=0,
                     quote_time="20261027090000")
        self.assertTrue(is_no_trade(item, TRADE_DATE))

    def test_traded_quote_is_not_no_trade(self):
        self.assertFalse(is_no_trade(quote("600200"), TRADE_DATE))

    def test_old_quote_date_is_not_no_trade(self):
        item = quote("600200", volume=0, open_price=0, high=0, low=0,
                     quote_time="20261026090000")
        self.assertFalse(is_no_trade(item, TRADE_DATE))

    def test_zero_volume_after_cutoff_is_not_no_trade(self):
        item = quote("600200", volume=0, open_price=0, high=0, low=0,
                     quote_time="20261027090600")
        self.assertFalse(is_no_trade(item, TRADE_DATE))


class SyncStockNoTradeTests(TestCase):
    def setUp(self):
        self.stocks = [
            {"code": "600200", "name": "退市苏吴", "market": "SH"},
            {"code": "000001", "name": "平安银行", "market": "SZ"},
        ]
        self.stock_patch = patch(
            "global_config.stock_info.StockInfo.get_all_stocks",
            return_value=self.stocks,
        )
        self.stock_patch.start()
        self.addCleanup(self.stock_patch.stop)
        self.alert_patch = patch("stocks.tasks.stock_no_trade.send_alert")
        self.send_alert = self.alert_patch.start()
        self.addCleanup(self.alert_patch.stop)

    def fetch(self, mapping):
        return lambda codes: {
            "quotes": {code: mapping[code] for code in codes if code in mapping},
            "missing": [code for code in codes if code not in mapping],
            "duplicates": [],
        }

    @patch(
        "stocks.tasks.stock_no_trade.timezone.now",
        return_value=datetime(2026, 10, 29, 15, 10),
    )
    def test_sync_defaults_to_local_date_with_use_tz_false(self, _now):
        result = sync_stock_no_trade(
            fetch=self.fetch({
                "600200": quote("600200", quote_time="20261029150000"),
                "000001": quote("000001", quote_time="20261029150000"),
            }),
            sleep=lambda _: None,
        )

        self.assertEqual(result["trade_date"], "2026-10-29")
        self.assertEqual(result["status"], "success")

    def test_success_replaces_rows_and_writes_one_run_per_market(self):
        result = sync_stock_no_trade(
            trade_date=TRADE_DATE,
            fetch=self.fetch({
                "600200": quote("600200", volume=0, open_price=0, high=0, low=0,
                                quote_time="20261027090000"),
                "000001": quote("000001"),
            }),
            sleep=lambda _: None,
        )

        self.assertEqual(result["status"], "success")
        self.assertEqual(StockNoTradeDaily.objects.count(), 1)
        row = StockNoTradeDaily.objects.get()
        self.assertEqual((row.code, row.market), ("600200", "sh"))
        self.assertEqual(
            set(StockNoTradeSyncRun.objects.values_list("market", "status")),
            {("sh", "success"), ("sz", "success")},
        )
        self.send_alert.assert_not_called()

    def test_partial_market_does_not_replace_previous_success(self):
        old = StockNoTradeDaily.objects.create(
            trade_date=TRADE_DATE, market="sh", code="600200", volume=0,
            quote_time="20261027090000",
        )
        result = sync_stock_no_trade(
            trade_date=TRADE_DATE,
            fetch=lambda codes: {"quotes": {}, "missing": codes, "duplicates": []},
            sleep=lambda _: None,
        )

        self.assertEqual(result["status"], "failed")
        self.assertEqual(StockNoTradeDaily.objects.filter(pk=old.pk).count(), 1)
        self.assertEqual(
            StockNoTradeSyncRun.objects.filter(status="failed").count(), 2
        )
        self.assertEqual(self.send_alert.call_count, 2)

    def test_missing_one_code_invalidates_the_whole_market(self):
        self.stocks.append({"code": "600201", "name": "测试沪股", "market": "SH"})
        result = sync_stock_no_trade(
            trade_date=TRADE_DATE,
            fetch=self.fetch({"600200": quote("600200")}),
            sleep=lambda _: None,
        )

        self.assertIn(result["status"], {"partial", "failed"})
        self.assertFalse(StockNoTradeDaily.objects.filter(market="sh").exists())
        self.assertTrue(
            StockNoTradeSyncRun.objects.filter(market="sh", status="partial").exists()
        )

    def test_duplicate_code_invalidates_market(self):
        def fetch(codes):
            quotes = {code: quote(code) for code in codes}
            return {"quotes": quotes, "missing": [], "duplicates": ["600200"]}

        result = sync_stock_no_trade(
            trade_date=TRADE_DATE, fetch=fetch, sleep=lambda _: None
        )

        self.assertEqual(result["status"], "partial")
        self.assertFalse(StockNoTradeDaily.objects.exists())

    def test_old_quote_date_invalidates_market(self):
        result = sync_stock_no_trade(
            trade_date=TRADE_DATE,
            fetch=self.fetch({
                "600200": quote("600200", quote_time="20261026090000"),
                "000001": quote("000001"),
            }),
            sleep=lambda _: None,
        )

        self.assertEqual(result["status"], "partial")
        self.assertFalse(StockNoTradeDaily.objects.exists())

    def test_truncated_quote_fields_invalidate_market(self):
        result = sync_stock_no_trade(
            trade_date=TRADE_DATE,
            fetch=self.fetch({
                "600200": quote("600200", field_count=34),
                "000001": quote("000001"),
            }),
            sleep=lambda _: None,
        )

        self.assertEqual(result["status"], "partial")
        self.assertFalse(StockNoTradeDaily.objects.exists())

    def test_zero_no_trade_rows_is_still_successful_coverage(self):
        result = sync_stock_no_trade(
            trade_date=TRADE_DATE,
            fetch=self.fetch({"600200": quote("600200"), "000001": quote("000001")}),
            sleep=lambda _: None,
        )

        self.assertEqual(result["status"], "success")
        self.assertFalse(StockNoTradeDaily.objects.exists())
        self.assertEqual(
            set(StockNoTradeSyncRun.objects.values_list("status", flat=True)),
            {"success"},
        )

    def test_rerun_is_idempotent_and_records_attempts(self):
        fetch = self.fetch({
            "600200": quote("600200", volume=0, open_price=0, high=0, low=0,
                            quote_time="20261027090000"),
            "000001": quote("000001"),
        })
        first = sync_stock_no_trade(trade_date=TRADE_DATE, fetch=fetch, sleep=lambda _: None)
        second = sync_stock_no_trade(trade_date=TRADE_DATE, fetch=fetch, sleep=lambda _: None)

        self.assertEqual(first["status"], "success")
        self.assertEqual(second["status"], "success")
        self.assertEqual(StockNoTradeDaily.objects.count(), 1)
        self.assertEqual(StockNoTradeSyncRun.objects.filter(status="success").count(), 4)
        self.assertEqual(
            set(StockNoTradeSyncRun.objects.filter(market="sh").values_list("attempt_no", flat=True)),
            {1, 2},
        )

    def test_fetch_exception_records_failure_without_deleting_rows(self):
        StockNoTradeDaily.objects.create(
            trade_date=TRADE_DATE, market="sh", code="600200", volume=0,
            quote_time="20261027090000",
        )

        def fail(_codes):
            raise RuntimeError("network down")

        result = sync_stock_no_trade(
            trade_date=TRADE_DATE, fetch=fail, sleep=lambda _: None
        )

        self.assertEqual(result["status"], "failed")
        self.assertEqual(StockNoTradeDaily.objects.count(), 1)
        self.assertEqual(
            StockNoTradeSyncRun.objects.filter(status="failed").count(), 2
        )


class FetchBatchTests(SimpleTestCase):
    def test_fetches_in_batches_of_800_and_sleeps_between_batches(self):
        codes = [f"6{index:05d}" for index in range(801)]
        responses = []

        def fake_get(url, **kwargs):
            query = url.split("q=", 1)[1]
            batch_symbols = query.split(",")
            lines = []
            for symbol in batch_symbols:
                item = symbol[2:]
                fields = [""] * 35
                fields[0] = "1"
                fields[1] = "测试"
                fields[2] = item
                fields[3] = fields[4] = fields[5] = "10"
                fields[6] = "100"
                fields[30] = "20261027150000"
                fields[33] = fields[34] = "10"
                lines.append(f'v_{symbol}="{"~".join(fields)}";')
            response = MagicMock()
            response.status_code = 200
            response.content = "\n".join(lines).encode("gb18030")
            responses.append((url, kwargs))
            return response

        with patch("stocks.tasks.stock_no_trade.requests.get", side_effect=fake_get):
            result = _fetch_tencent_quotes(codes, sleep=lambda _: None)

        self.assertEqual(len(responses), 2)
        self.assertEqual(result["missing"], [])
        self.assertEqual(len(result["quotes"]), 801)
        self.assertEqual(responses[0][1]["timeout"], 15)
        self.assertEqual(responses[0][1]["proxies"], {"http": None, "https": None})

    def test_fetch_sleeps_half_second_between_batches(self):
        codes = [f"6{index:05d}" for index in range(801)]
        sleeps = []
        response = MagicMock(status_code=200, content=b"")

        with patch("stocks.tasks.stock_no_trade.requests.get", return_value=response):
            _fetch_tencent_quotes(codes, sleep=sleeps.append)

        self.assertEqual(sleeps, [0.5])


class TradingDayJobTests(SimpleTestCase):
    @patch(
        "stocks.tasks.stock_no_trade.timezone.now",
        return_value=datetime(2026, 10, 29, 15, 10),
    )
    @patch("stocks.tasks.stock_no_trade.is_trading_day", return_value=False)
    def test_job_defaults_to_local_date_with_use_tz_false(
        self, _is_trading_day, _now
    ):
        result = sync_stock_no_trade_job(fetch=MagicMock())
        self.assertEqual(result["status"], "skipped")
        self.assertEqual(result["trade_date"], "2026-10-29")

    @patch("stocks.tasks.stock_no_trade.is_trading_day", return_value=False)
    def test_non_trading_day_is_skipped_without_fetching(self, _is_trading_day):
        result = sync_stock_no_trade_job(trade_date=TRADE_DATE, fetch=MagicMock())
        self.assertEqual(result["status"], "skipped")
        self.assertEqual(result["reason"], "non_trading_day")

    @patch("stocks.tasks.stock_no_trade.is_trading_day", side_effect=RuntimeError("calendar unavailable"))
    def test_unknown_calendar_is_skipped_without_fetching(self, _is_trading_day):
        result = sync_stock_no_trade_job(trade_date=TRADE_DATE, fetch=MagicMock())
        self.assertEqual(result["status"], "skipped")
        self.assertEqual(result["reason"], "calendar_unavailable")


class SchedulerRegistrationTests(SimpleTestCase):
    def test_schedule_is_registered_at_1510(self):
        from stocks.tasks.scheduler import BUILTIN_SCHEDULES

        entry = next(item for item in BUILTIN_SCHEDULES if item[0] == "SYNC_STOCK_NO_TRADE")
        self.assertEqual(entry[1], "stocks.tasks.stock_no_trade:sync_stock_no_trade_job")
        self.assertEqual(entry[2], "15:10:00")

    def test_suspension_schedule_is_registered_at_1520(self):
        from stocks.tasks.scheduler import BUILTIN_SCHEDULES

        entries = {name: (func, time) for name, func, time in BUILTIN_SCHEDULES}
        self.assertEqual(
            entries['SYNC_STOCK_SUSPENSION'],
            (
                'stocks.tasks.stock_suspension:sync_stock_suspension_job',
                '15:20:00',
            ),
        )
