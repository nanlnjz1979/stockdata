"""股票基础信息同步：绕过缓存刷新 stock_info，供 QWeSDK 选股器读取。"""

from datetime import date
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase

from global_config import stock_info
from global_config.stock_info import StockInfo, _normalize_listing_date
from stocks.tasks import stock_info_sync


class NormalizeListingDateTests(SimpleTestCase):
    def test_date_object(self):
        self.assertEqual(_normalize_listing_date(date(2020, 1, 2)), date(2020, 1, 2))

    def test_string_with_time(self):
        self.assertEqual(_normalize_listing_date("2020-01-02 00:00:00"), date(2020, 1, 2))

    def test_empty_falls_back_to_epoch(self):
        self.assertEqual(_normalize_listing_date(""), date(1970, 1, 1))
        self.assertEqual(_normalize_listing_date(None), date(1970, 1, 1))

    def test_invalid_falls_back_to_epoch(self):
        self.assertEqual(_normalize_listing_date("not-a-date"), date(1970, 1, 1))


class RefreshAllTests(SimpleTestCase):
    def test_refresh_filters_non_a_share_before_cache_and_database(self):
        stocks = [
            {"code": "600000", "name": "浦发银行", "market": "SH"},
            {"code": "110075", "name": "可转债", "market": "SH"},
            {"code": "019018", "name": "国债", "market": "SH"},
        ]
        fetcher = MagicMock()
        fetcher.fetch_all_stock_basic_info.return_value = stocks
        with patch("global_config.data_fetch.DataFetchFactory.get_fetcher",
                   return_value=fetcher), \
             patch("global_config.file_config.DataConfig.set") as set_cache, \
             patch.object(StockInfo, "save_stocks_to_db", return_value=True) as save:
            count = StockInfo.refresh_all()

        self.assertEqual(count, 1)
        self.assertEqual(save.call_args.args[0], [stocks[0]])
        self.assertEqual(set_cache.call_args.args[1], [stocks[0]])

    def test_cached_catalog_is_filtered_and_rewritten(self):
        cached = [
            {"code": "000001", "name": "平安银行", "market": "SZ"},
            {"code": "113001", "name": "可转债", "market": "SH"},
        ]
        with patch("global_config.file_config.DataConfig.get", return_value=cached), \
             patch("global_config.file_config.DataConfig.set") as set_cache:
            rows = StockInfo.get_all_stocks()

        self.assertEqual([row["code"] for row in rows], ["000001"])
        set_cache.assert_called_once_with("all_stocks", [cached[0]])

    def test_save_to_database_filters_non_a_share_codes(self):
        conn = MagicMock()
        stocks = [
            {"code": "600000", "name": "浦发银行", "market": "SH"},
            {"code": "110075", "name": "可转债", "market": "SH"},
        ]
        with patch("global_config.stock_info.get_conn", return_value=conn), \
             patch("global_config.stock_info.put_conn"):
            self.assertTrue(StockInfo.save_stocks_to_db(stocks))

        inserted = conn.execute.call_args.args[1]
        self.assertEqual([row[0] for row in inserted], ["600000"])

    def test_refresh_bypasses_cache_and_writes_db(self):
        stocks = [{"code": "000001", "name": "平安银行", "listing_date": "1991-04-03"}]
        fetcher = MagicMock()
        fetcher.fetch_all_stock_basic_info.return_value = stocks
        with patch("global_config.data_fetch.DataFetchFactory.get_fetcher",
                   return_value=fetcher), \
             patch("global_config.file_config.DataConfig.set") as set_cache, \
             patch.object(StockInfo, "save_stocks_to_db", return_value=True) as save:
            count = StockInfo.refresh_all()

        self.assertEqual(count, 1)
        save.assert_called_once_with(stocks)
        set_cache.assert_called_once_with("all_stocks", stocks)

    def test_empty_source_raises(self):
        fetcher = MagicMock()
        fetcher.fetch_all_stock_basic_info.return_value = []
        with patch("global_config.data_fetch.DataFetchFactory.get_fetcher",
                   return_value=fetcher):
            with self.assertRaises(RuntimeError):
                StockInfo.refresh_all()

    def test_save_failure_raises(self):
        fetcher = MagicMock()
        fetcher.fetch_all_stock_basic_info.return_value = [{"code": "1", "name": "x"}]
        with patch("global_config.data_fetch.DataFetchFactory.get_fetcher",
                   return_value=fetcher), \
             patch("global_config.file_config.DataConfig.set"), \
             patch.object(StockInfo, "save_stocks_to_db", return_value=False):
            with self.assertRaises(RuntimeError):
                StockInfo.refresh_all()


class StockInfoSyncJobTests(SimpleTestCase):
    def test_success_message(self):
        with patch.object(stock_info.StockInfo, "refresh_all", return_value=4800):
            self.assertIn("4800", stock_info_sync.stock_info_sync_job())

    def test_failure_message(self):
        with patch.object(stock_info.StockInfo, "refresh_all",
                          side_effect=RuntimeError("boom")):
            self.assertIn("failed", stock_info_sync.stock_info_sync_job())
