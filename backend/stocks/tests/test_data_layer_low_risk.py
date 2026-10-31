"""数据层低危修复的回归测试（2026-10-11 审计）。

覆盖：
- StockInfo.get_stocks_by_market 取数失败返回 {'error': ...} 哨兵，不再伪装成空列表；
  合法但无数据时仍是空列表。
- 基础数据视图识别哨兵后返回 500。
- get_company_name_by_code 走 code→name 索引缓存，且数据源刷新时失效重建。
- make_symbol 补齐 900 沪B / 200 深B 前缀；未识别前缀原样返回但记日志。
"""

from unittest.mock import patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory

from global_config.stock_info import StockInfo
from global_config.utils import make_symbol
from stocks.data import basic


class GetStocksByMarketSentinelTests(SimpleTestCase):
    def test_fetch_failure_returns_error_sentinel(self):
        with patch.object(StockInfo, "get_all_stocks", side_effect=RuntimeError("akshare down")):
            result = StockInfo.get_stocks_by_market("SH")
        self.assertIsInstance(result, dict)
        self.assertIn("error", result)

    def test_valid_market_with_no_stocks_stays_empty_list(self):
        with patch.object(StockInfo, "get_all_stocks", return_value=[]):
            self.assertEqual(StockInfo.get_stocks_by_market("SH"), [])

    def test_filters_by_market_field(self):
        rows = [{"code": "600000", "market": "SH"}, {"code": "000001", "market": "SZ"}]
        with patch.object(StockInfo, "get_all_stocks", return_value=rows):
            self.assertEqual(StockInfo.get_stocks_by_market("sh"), [rows[0]])


class BasicViewErrorTests(SimpleTestCase):
    def test_error_sentinel_maps_to_500(self):
        factory = APIRequestFactory()
        with patch.object(StockInfo, "get_stocks_by_market",
                          return_value={"error": "boom"}):
            response = basic.StocksSHView.as_view()(factory.get("/"))
        self.assertEqual(response.status_code, 500)

    def test_empty_result_maps_to_200(self):
        factory = APIRequestFactory()
        with patch.object(StockInfo, "get_stocks_by_market", return_value=[]):
            response = basic.StocksSHView.as_view()(factory.get("/"))
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data, [])


class CompanyNameIndexTests(SimpleTestCase):
    def tearDown(self):
        # 类级索引缓存跨测试共享，清理避免污染其它用例
        StockInfo._code_name_index = None

    def test_lookup_by_code(self):
        rows = [
            {"code": "600000", "company_name": "浦发银行"},
            {"code": "000001", "company_name": "平安银行"},
        ]
        with patch.object(StockInfo, "get_all_stocks", return_value=rows):
            self.assertEqual(StockInfo.get_company_name_by_code("600000"), "浦发银行")
            self.assertEqual(StockInfo.get_company_name_by_code("000001"), "平安银行")
            self.assertIsNone(StockInfo.get_company_name_by_code("111111"))

    def test_index_is_cached_across_lookups(self):
        rows = [{"code": "600000", "company_name": "浦发银行"}]
        with patch.object(StockInfo, "get_all_stocks", return_value=rows) as mocked:
            StockInfo.get_company_name_by_code("600000")
            StockInfo.get_company_name_by_code("000001")
            # 索引只构建一次，不随每次查询重复全表遍历
            self.assertEqual(mocked.call_count, 1)

    def test_source_refresh_resets_index(self):
        class FakeFetcher:
            def fetch_all_stock_basic_info(self):
                return [{"code": "600000", "company_name": "浦发银行"}]

        StockInfo._code_name_index = {"stale": "旧值"}
        with patch("global_config.file_config.DataConfig.get", return_value=None), \
             patch("global_config.file_config.DataConfig.set"), \
             patch("global_config.data_fetch.DataFetchFactory.get_fetcher",
                   return_value=FakeFetcher()), \
             patch.object(StockInfo, "save_stocks_to_db"):
            StockInfo.get_all_stocks()
        self.assertIsNone(StockInfo._code_name_index)


class MakeSymbolTests(SimpleTestCase):
    def test_sh_b_share_prefix(self):
        self.assertEqual(make_symbol("900901"), "sh900901")

    def test_sz_b_share_prefix(self):
        self.assertEqual(make_symbol("200011"), "sz200011")

    def test_sh_star_market_cd_prefix(self):
        self.assertEqual(make_symbol("689009"), "sh689009")

    def test_known_prefixes_unchanged(self):
        self.assertEqual(make_symbol("600000"), "sh600000")
        self.assertEqual(make_symbol("000001"), "sz000001")
        self.assertEqual(make_symbol("830799"), "bj830799")

    def test_unknown_prefix_returns_bare_code_and_logs(self):
        with self.assertLogs("global_config.utils", level="WARNING"):
            self.assertEqual(make_symbol("999999"), "999999")
