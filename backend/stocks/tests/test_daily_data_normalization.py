"""Verify daily providers are converted to one unit convention before ingestion."""

import pandas as pd
from types import SimpleNamespace
from unittest.mock import patch
from django.test import SimpleTestCase

from global_config.data_fetch import (
    AkshareFetcher,
    _parse_tencent_daily_rows,
    normalize_daily_frame,
)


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
        })

        normalized = normalize_daily_frame(frame, "stock_zh_a_daily")

        self.assertEqual(normalized.loc[0, "volume"], 12_300)
        self.assertAlmostEqual(normalized.loc[0, "turnover"], 0.0123)

    def test_unknown_source_is_rejected_instead_of_silently_guessing_units(self):
        with self.assertRaises(ValueError):
            normalize_daily_frame(pd.DataFrame(), "unknown")

    def test_tencent_rows_use_stable_field_positions(self):
        rows = [[
            "2026-10-29", "9.85", "9.99", "10.01", "9.84",
            "753949.00", {}, "0.23", "74854.39", "0.00", "0.00",
        ]]

        parsed = _parse_tencent_daily_rows(rows)

        self.assertEqual(parsed.columns.tolist(), [
            "date", "open", "close", "high", "low",
            "volume", "turnover", "amount",
        ])
        self.assertEqual(parsed.loc[0, "volume"], 753_949.0)
        self.assertEqual(parsed.loc[0, "turnover"], 0.23)
        self.assertEqual(parsed.loc[0, "amount"], 74_854.39)

    def test_tencent_units_are_normalized_by_market(self):
        cases = (
            ("600000", 753_949.0, 75_394_900, 748_543_900.0, 0.0023),
            ("689009", 10_905_216.0, 10_905_216, 351_541_800.0, 0.0193),
        )
        for code, raw_volume, volume, amount, turnover in cases:
            with self.subTest(code=code):
                frame = pd.DataFrame({
                    "date": ["2026-10-29"],
                    "open": [9.85],
                    "close": [9.99],
                    "high": [10.01],
                    "low": [9.84],
                    "volume": [raw_volume],
                    "turnover": [turnover * 100],
                    "amount": [amount / 10_000],
                })

                normalized = normalize_daily_frame(
                    frame, "stock_zh_a_hist_tx", code=code,
                )

                self.assertEqual(normalized.loc[0, "volume"], volume)
                self.assertAlmostEqual(normalized.loc[0, "amount"], amount)
                self.assertAlmostEqual(normalized.loc[0, "turnover"], turnover)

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

    def test_fetch_stock_daily_falls_back_to_tencent(self):
        tx_frame = pd.DataFrame({
            "date": ["2026-10-29"],
            "open": [32.77],
            "close": [32.32],
            "high": [32.85],
            "low": [31.70],
            "volume": [10_905_216.0],
            "turnover": [1.93],
            "amount": [35_154.18],
        })
        fetcher = AkshareFetcher(max_retries=0, retry_delay=0, ak=SimpleNamespace(
            stock_zh_a_hist=lambda **kwargs: (_ for _ in ()).throw(RuntimeError("eastmoney down")),
        ))
        with patch(
            "global_config.data_fetch._fetch_sina_daily_isolated",
            return_value=pd.DataFrame(),
        ), patch(
            "global_config.data_fetch._fetch_tencent_daily",
            return_value=tx_frame,
        ), patch(
            "global_config.data_fetch.weighted_source_order",
            side_effect=lambda sources: sources,
        ):
            result = fetcher.fetch_stock_daily(
                "689009", "2026-10-29", "2026-10-29",
            )

        self.assertEqual(fetcher.last_daily_source, "stock_zh_a_hist_tx")
        self.assertEqual(result.loc[0, "volume"], 10_905_216)
        self.assertAlmostEqual(result.loc[0, "amount"], 351_541_800.0)
        self.assertAlmostEqual(result.loc[0, "turnover"], 0.0193)
