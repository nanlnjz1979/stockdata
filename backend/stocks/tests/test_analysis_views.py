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
                    ("801010.SI", "2026-06-30", 100.0),
                    ("801010.SI", "2026-07-01", 110.0),
                    ("801020.SI", "2026-07-01", 90.0),
                ]

        conn = IndustryConnection()
        with patch("db.db_pool.get_conn", return_value=conn), patch("db.db_pool.put_conn") as put_conn:
            response = self.client.get("/api/stocks/analysis/industries")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["date"], "2026-07-01")
        self.assertEqual(response.data["industries"][0]["industry_code"], "801010.SI")
        self.assertEqual(response.data["industries"][0]["change_percent"], 10.0)
        self.assertEqual(response.data["skipped_count"], 1)
        put_conn.assert_called_once_with(conn)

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
        # 带 .SI 的入参应去后缀后再查询，与库中无后缀的 industry_code 对齐
        self.assertEqual(conn.params["industry_code"], "801010")
        put_conn.assert_called_once_with(conn)
