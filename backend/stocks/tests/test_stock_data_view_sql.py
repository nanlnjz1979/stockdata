from pathlib import Path
import unittest


VIEW_SQL = (
    Path(__file__).resolve().parents[2]
    / "db"
    / "sql"
    / "stock_data.sql"
).read_text(encoding="utf-8")


class StockDataViewSqlTests(unittest.TestCase):
    def test_stock_data_view_reads_stock_fin_and_calculates_valuation_fields(self):
        self.assertIn("CREATE VIEW default.stock_data AS", VIEW_SQL)
        self.assertNotIn("stock_data_vv", VIEW_SQL)
        self.assertNotIn("stock_fin_v1", VIEW_SQL)
        self.assertIn("FROM default.stock_fin", VIEW_SQL)

        for field in ("pe", "pe_ttm", "pb", "market_cap"):
            self.assertRegex(VIEW_SQL, rf"\bAS {field}\b")
            self.assertNotRegex(
                VIEW_SQL,
                rf"CAST\(NULL AS Nullable\(Float64\)\) AS {field}",
            )

    def test_stock_data_view_documents_unavailable_dividend_yield_source(self):
        self.assertIn("dividend_yield", VIEW_SQL)
        self.assertIn("stock_fin does not contain dividend data", VIEW_SQL)
