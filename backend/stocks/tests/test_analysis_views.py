from unittest.mock import patch

from django.test import SimpleTestCase
from rest_framework.test import APIClient

from views.analysis_views import _financial_records, _market_breadth, _rank_industries


class MarketBreadthTests(SimpleTestCase):
    def test_counts_only_rows_with_both_closes_and_sums_valid_amount(self):
        result = _market_breadth([
            (11.0, 10.0, 120.0),
            (9.0, 10.0, 80.0),
            (10.0, 10.0, 60.0),
            (None, 10.0, 300.0),
            (11.0, None, 400.0),
        ])

        self.assertEqual(result, {
            "advancers": 1,
            "decliners": 1,
            "unchanged": 1,
            "sample_count": 3,
            "amount": 260.0,
        })

    def test_empty_pairs_return_zero_counts(self):
        self.assertEqual(_market_breadth([]), {
            "advancers": 0,
            "decliners": 0,
            "unchanged": 0,
            "sample_count": 0,
            "amount": 0.0,
        })


class IndustryRankingTests(SimpleTestCase):
    def test_ranks_only_industries_with_both_observations(self):
        rows = _rank_industries(
            [("801010", "农林牧渔", 110.0, 2), ("801020", "采掘", 90.0, 3)],
            [("801010", "农林牧渔", 100.0, 2), ("801020", "采掘", None, 3)],
        )

        self.assertEqual(rows, [
            {
                "industry_code": "801010",
                "name": "农林牧渔",
                "change_percent": 10.0,
                "component_count": 2,
            },
        ])


class FinancialRecordTests(SimpleTestCase):
    def test_returns_financial_records_in_chronological_order(self):
        # 行结构：date + 各指标列（列顺序同 FINANCIAL_FIELDS）
        from views.analysis_views import FINANCIAL_FIELDS
        keys = list(FINANCIAL_FIELDS)

        def make_row(date, base):
            return (date,) + tuple(float(base + i) for i in range(len(keys)))

        records = _financial_records([make_row("2026-06-30", 20.0), make_row("2025-12-31", 10.0)])

        self.assertEqual([row["date"] for row in records], ["2025-12-31", "2026-06-30"])
        self.assertEqual(records[0]["metrics"][keys[0]], 10.0)
        self.assertEqual(records[1]["metrics"][keys[0]], 20.0)

    def test_missing_values_are_omitted(self):
        from views.analysis_views import FINANCIAL_FIELDS
        keys = list(FINANCIAL_FIELDS)
        records = _financial_records([("2026-06-30",) + tuple(None for _ in keys)])
        self.assertEqual(records[0]["metrics"], {})

    def test_financial_endpoint_query_deduplicates_replacing_merge_tree_versions(self):
        class Connection:
            def execute(self, sql, params=None):
                self.sql = sql
                self.params = params
                return [("2026-06-30", 22.0, 50.0, 8.0, 12.0, 16.0)]

        conn = Connection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn"):
            response = APIClient().get("/api/stocks/analysis/stocks/000001/financials")

        self.assertEqual(response.status_code, 200)
        self.assertIn("argMax(CM_NPAS, _version)", conn.sql)
        self.assertIn("GROUP BY date", conn.sql)


class AnalysisEndpointTests(SimpleTestCase):
    def setUp(self):
        self.client = APIClient()

    def test_financial_endpoint_rejects_invalid_stock_code(self):
        response = self.client.get("/api/stocks/analysis/stocks/123/financials")

        self.assertEqual(response.status_code, 400)

    def test_financial_endpoint_returns_empty_real_result(self):
        class EmptyConnection:
            def execute(self, sql, params=None):
                self.sql = sql
                self.params = params
                return []

        conn = EmptyConnection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn") as put_conn:
            response = self.client.get("/api/stocks/analysis/stocks/000001/financials")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["code"], "000001")
        self.assertEqual(response.data["records"], [])
        put_conn.assert_called_once_with(conn)

    def test_financial_endpoint_surfaces_database_errors(self):
        class BrokenConnection:
            def execute(self, sql, params=None):
                raise RuntimeError("database unavailable")

        conn = BrokenConnection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn") as put_conn:
            with self.assertLogs("views.analysis_views", level="ERROR"):
                response = self.client.get("/api/stocks/analysis/stocks/000001/financials")

        self.assertEqual(response.status_code, 500)
        put_conn.assert_called_once_with(conn)

    def test_market_endpoint_returns_real_empty_state_when_database_has_no_data(self):
        class EmptyConnection:
            def execute(self, sql, params=None):
                return []

        conn = EmptyConnection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn") as put_conn:
            response = self.client.get("/api/stocks/analysis/market-overview")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["date"], "")
        self.assertEqual(response.data["sample_count"], 0)
        self.assertEqual(response.data["indices"], [])
        self.assertTrue(response.data["note"])
        put_conn.assert_called_once_with(conn)

    def test_industry_endpoint_compares_each_industry_latest_two_observations(self):
        # 刻意复刻线上的真实格式差异：行业表 industry_code 带 .SI，sw_index.IndustryCode
        # 是纯 6 位。旧 fixture 两边都写成 .SI，恰好掩盖了未归一化导致的 join 全落空。
        class IndustryConnection:
            def execute(self, sql, params=None):
                if "SELECT DISTINCT" in sql:
                    return [("2026-07-02",), ("2026-07-01",)]
                if "sw_industry_data_v" in sql:
                    return [
                        ("801010.SI", "农林牧渔", 20),
                        ("801020.SI", "采掘", 12),
                    ]
                return [
                    ("801010", "2026-06-30", 100.0),
                    ("801010", "2026-07-01", 110.0),
                    ("801020", "2026-07-01", 90.0),
                ]

        conn = IndustryConnection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn") as put_conn:
            response = self.client.get("/api/stocks/analysis/industries")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["date"], "2026-07-01")
        # 返回给前端的代码统一为去后缀的 6 位，前端再传回成分股接口时可直接使用
        self.assertEqual(response.data["industries"][0]["industry_code"], "801010")
        self.assertEqual(response.data["industries"][0]["change_percent"], 10.0)
        self.assertEqual(response.data["skipped_count"], 1)
        self.assertEqual(response.data["note"], "缺少相邻有效观察日的行业已排除 1 个。")
        put_conn.assert_called_once_with(conn)

    def test_industry_endpoint_reports_code_mismatch_instead_of_missing_days(self):
        """代码完全对不上时，提示要指向「不匹配」而不是「缺观察日」。"""

        class IndustryConnection:
            def execute(self, sql, params=None):
                if "sw_industry_data_v" in sql:
                    return [("801010.SI", "农林牧渔", 20)]
                return [("999999", "2026-07-01", 100.0)]

        conn = IndustryConnection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn"):
            response = self.client.get("/api/stocks/analysis/industries")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["industries"], [])
        self.assertEqual(response.data["date"], "")
        self.assertEqual(response.data["skipped_count"], 1)
        self.assertIn("不匹配", response.data["note"])

    def test_industry_stocks_endpoint_returns_constituents(self):
        class IndustryConnection:
            def execute(self, sql, params=None):
                return [
                    ("801010", "种植业", "000001", "平安银行"),
                    ("801010", "种植业", "600000", "浦发银行"),
                ]

        conn = IndustryConnection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn") as put_conn:
            response = self.client.get("/api/stocks/analysis/industries/801010/stocks")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["industry_name"], "种植业")
        self.assertEqual([stock["code"] for stock in response.data["stocks"]], ["000001", "600000"])
        put_conn.assert_called_once_with(conn)

    def test_industry_stocks_endpoint_accepts_stored_sw_code_suffix(self):
        class IndustryConnection:
            def execute(self, sql, params=None):
                self.params = params
                return [("801010.SI", "种植业", "000001", "平安银行")]

        conn = IndustryConnection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn") as put_conn:
            response = self.client.get("/api/stocks/analysis/industries/801010.SI/stocks")

        self.assertEqual(response.status_code, 200)
        # 带 .SI 的入参应去后缀成 6 位；SQL 侧再对 industry_code 列做同样的归一化
        self.assertEqual(conn.params["industry_code"], "801010")
        put_conn.assert_called_once_with(conn)


class StyleIndexTests(SimpleTestCase):
    """风格指数列表与走势：只认白名单，涨跌幅自算，剔除无收盘价的指数。"""

    def setUp(self):
        self.client = APIClient()

    def test_list_groups_items_and_excludes_unusable_index(self):
        class Connection:
            def execute(self, sql, params=None):
                self.sql = sql
                return [
                    ("801811", "2026-10-16", 3400.0, 1.50, 14.00, 1.70, 2.40),
                    ("801811", "2026-10-19", 3496.53, 1.51, 14.87, 1.72, 2.46),
                    # 活跃指数：接口不给收盘价，采集侧落成 0，必须被过滤
                    ("801862", "2026-10-19", 0.0, 4.74, 117.49, 3.77, 0.43),
                ]

        conn = Connection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn") as put_conn:
            response = self.client.get("/api/stocks/analysis/style-indices")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["date"], "2026-10-19")
        self.assertEqual([group["name"] for group in response.data["groups"]], ["规模"])
        item = response.data["groups"][0]["items"][0]
        self.assertEqual(item["code"], "801811")
        self.assertEqual(item["name"], "大盘指数")
        self.assertEqual(item["close"], 3496.53)
        # 涨跌幅由最近两日收盘价自算（3496.53 / 3400 - 1）
        self.assertEqual(item["change_percent"], 2.84)
        self.assertEqual(item["turnover_rate"], 1.51)
        codes = [entry["code"] for group in response.data["groups"] for entry in group["items"]]
        self.assertNotIn("801862", codes)
        self.assertEqual(response.data["excluded"][0]["code"], "801862")
        # 白名单过滤：不能按 8018 前缀捞（801880/801890 是一级行业旧代码）
        self.assertIn("IN ('801811'", conn.sql)
        self.assertNotIn("LIKE '8018%'", conn.sql)
        put_conn.assert_called_once_with(conn)

    def test_list_empty_state(self):
        class Connection:
            def execute(self, sql, params=None):
                return []

        conn = Connection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn"):
            response = self.client.get("/api/stocks/analysis/style-indices")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["groups"], [])
        self.assertEqual(response.data["date"], "")
        self.assertTrue(response.data["note"])

    def test_series_returns_points_in_chronological_order(self):
        class Connection:
            def execute(self, sql, params=None):
                self.params = params
                return [("2026-10-17", 3400.0), ("2026-10-19", 3496.53)]

        conn = Connection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn") as put_conn:
            response = self.client.get("/api/stocks/analysis/style-indices/801811?days=120")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["name"], "大盘指数")
        self.assertEqual(response.data["group"], "规模")
        self.assertEqual(response.data["points"], [
            ["2026-10-17", 3400.0],
            ["2026-10-19", 3496.53],
        ])
        self.assertEqual(conn.params, {"code": "801811", "days": 120})
        put_conn.assert_called_once_with(conn)

    def test_series_rejects_non_style_code(self):
        # 801010 是行业指数，不在风格指数白名单里
        response = self.client.get("/api/stocks/analysis/style-indices/801010")
        self.assertEqual(response.status_code, 400)

    def test_series_clamps_days_to_supported_range(self):
        class Connection:
            def execute(self, sql, params=None):
                self.params = params
                return []

        conn = Connection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn"):
            self.client.get("/api/stocks/analysis/style-indices/801811?days=99999")
        self.assertEqual(conn.params["days"], 1000)

        conn2 = Connection()
        with patch("db.db_pool.get_conn", return_value=conn2), patch("db.db_pool.put_conn"):
            self.client.get("/api/stocks/analysis/style-indices/801811?days=1")
        self.assertEqual(conn2.params["days"], 20)

    def test_list_item_carries_proxy_code(self):
        class Connection:
            def execute(self, sql, params=None):
                return [
                    ("801811", "2026-10-16", 3400.0, 1.5, 14.0, 1.7, 2.4),
                    ("801811", "2026-10-19", 3496.53, 1.51, 14.87, 1.72, 2.46),
                ]

        with patch("db.db_pool.get_conn", return_value=Connection()), \
             patch("db.db_pool.put_conn"):
            response = self.client.get("/api/stocks/analysis/style-indices")

        item = response.data["groups"][0]["items"][0]
        self.assertEqual(item["proxy_code"], "510300")
        self.assertEqual(item["proxy_name"], "沪深300ETF")


class StyleIndexProxyTests(SimpleTestCase):
    """风格指数 → ETF 代理：映射完整、可查可用性。"""

    def setUp(self):
        self.client = APIClient()

    def test_proxy_endpoint_returns_mapping_with_availability(self):
        class Connection:
            def execute(self, sql, params=None):
                if "etf_info_v" in sql:
                    return [("510300", "沪深300ETF华泰柏瑞")]
                return [("510300", "2026-10-19", 4.24)]

        conn = Connection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn") as put_conn:
            response = self.client.get("/api/stocks/analysis/style-indices/proxies")

        self.assertEqual(response.status_code, 200)
        by_code = {item["index_code"]: item for item in response.data["proxies"]}
        self.assertEqual(by_code["801811"]["etf_code"], "510300")
        # 名称优先取 etf_info 里的正式名称
        self.assertEqual(by_code["801811"]["etf_name"], "沪深300ETF华泰柏瑞")
        self.assertTrue(by_code["801811"]["has_data"])
        self.assertEqual(by_code["801811"]["latest_date"], "2026-10-19")
        self.assertEqual(by_code["801811"]["latest_close"], 4.24)
        # 没有代理的指数要如实返回 None，而不是硬凑一个
        self.assertIsNone(by_code["801851"]["etf_code"])
        self.assertFalse(by_code["801851"]["has_data"])
        self.assertTrue(by_code["801851"]["note"])
        put_conn.assert_called_once_with(conn)

    def test_mapping_only_contains_known_style_indices(self):
        from stocks.style_index_proxies import STYLE_INDEX_PROXIES, all_proxy_codes
        from views.analysis_views import STYLE_INDEX_NAMES

        self.assertEqual(set(STYLE_INDEX_PROXIES), set(STYLE_INDEX_NAMES))
        # 每个映射到的 ETF 都必须是 6 位数字
        for code in all_proxy_codes():
            self.assertRegex(code, r"^\d{6}$")
