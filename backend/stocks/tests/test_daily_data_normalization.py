"""Verify daily providers are converted to one unit convention before ingestion."""

import pandas as pd
from types import SimpleNamespace
from unittest.mock import patch
from django.test import SimpleTestCase

from global_config.data_fetch import AkshareFetcher, normalize_daily_frame


class DailyDataNormalizationTests(SimpleTestCase):
    def test_eastmoney_volume_and_turnover_are_normalized_to_sina_units(self):
        frame = pd.DataFrame({
            "日期": ["2026-01-05"],
            "开盘": [10.0],
            "收盘": [10.2],
            "最高": [10.3],
            "最低": [9.9],
            "成交量": [123],
            "成交额": [1_254_600.0],
            "换手率": [1.23],
        })

        normalized = normalize_daily_frame(frame, "stock_zh_a_hist")

        self.assertEqual(normalized.loc[0, "volume"], 12_300)
        self.assertAlmostEqual(normalized.loc[0, "turnover"], 0.0123)
        self.assertEqual(normalized.loc[0, "amount"], 1_254_600.0)

    def test_sina_volume_and_turnover_are_not_scaled_again(self):
        frame = pd.DataFrame({
            "date": ["2026-01-05"],
            "volume": [12_300],
            "amount": [1_254_600.0],
            "turnover": [0.0123],
            "outstanding_share": [1_000_000],
        })

        normalized = normalize_daily_frame(frame, "stock_zh_a_daily")

        self.assertEqual(normalized.loc[0, "volume"], 12_300)
        self.assertAlmostEqual(normalized.loc[0, "turnover"], 0.0123)
        self.assertEqual(normalized.loc[0, "outstanding_share"], 1_000_000)

    def test_unknown_source_is_rejected_instead_of_silently_guessing_units(self):
        with self.assertRaises(ValueError):
            normalize_daily_frame(pd.DataFrame(), "unknown")

    def test_fetch_stock_daily_returns_normalized_provider_data(self):
        frame = pd.DataFrame({"成交量": [123], "换手率": [1.23]})
        fetcher = AkshareFetcher(ak=SimpleNamespace(
            stock_zh_a_daily=lambda **kwargs: pd.DataFrame(),
            stock_zh_a_hist=lambda **kwargs: frame,
        ))
        with patch.object(fetcher, "_retry_wrapper", return_value=frame):
            result = fetcher.fetch_stock_daily(
                "600000", "2026-01-01", "2026-01-31", source="stock_zh_a_hist"
            )

        self.assertEqual(result.loc[0, "volume"], 12_300)
        self.assertAlmostEqual(result.loc[0, "turnover"], 0.0123)
