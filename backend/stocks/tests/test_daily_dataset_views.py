"""Daily dataset views must expose one deterministic row per code and date."""

from pathlib import Path

from django.conf import settings
from django.test import SimpleTestCase


class DailyDatasetViewSqlTests(SimpleTestCase):
    def test_raw_stock_dataset_uses_deduplicating_view(self):
        from stocks.dataset_auto_publish import DEFAULT_TABLES

        self.assertEqual(DEFAULT_TABLES["none"], "stock_daily_v")

    def test_adjusted_views_apply_final_before_asof_join(self):
        sql_dir = Path(settings.BASE_DIR) / "db" / "sql"
        expected = {
            "stock_daily_qfq_v.sql": "FROM default.stock_daily AS s FINAL",
            "stock_daily_hfq_v.sql": "FROM default.stock_daily AS s FINAL",
            "etf_daily_qfq_v.sql": "FROM default.etf_daily AS s FINAL",
            "etf_daily_hfq_v.sql": "FROM default.etf_daily AS s FINAL",
        }

        for filename, fragment in expected.items():
            with self.subTest(filename=filename):
                sql = (sql_dir / filename).read_text(encoding="utf-8")
                self.assertIn(fragment, sql)
                self.assertIn("ASOF INNER JOIN", sql)
