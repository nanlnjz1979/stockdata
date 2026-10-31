"""Stock universe collection must include every Shanghai equity board."""

from unittest.mock import patch

import pandas as pd
from django.test import SimpleTestCase

from global_config.data_fetch import AkshareFetcher


class _FakeAk:
    def __init__(self):
        self.shanghai_symbols = []

    def stock_info_sh_name_code(self, symbol):
        self.shanghai_symbols.append(symbol)
        rows = {
            "主板A股": [
                {"证券代码": "600000", "证券简称": "浦发银行", "上市日期": "1999-11-10"},
            ],
            "科创板": [
                {"证券代码": "688001", "证券简称": "华兴源创", "上市日期": "2019-07-22"},
            ],
        }
        return pd.DataFrame(rows[symbol])

    def stock_info_sz_name_code(self):
        return pd.DataFrame([
            {"A股代码": "000001", "A股简称": "平安银行", "A股上市日期": "1991-04-03"},
        ])

    def stock_info_bj_name_code(self):
        return pd.DataFrame([
            {"证券代码": "830799", "证券简称": "艾融软件", "上市日期": "2020-07-27"},
        ])


class AllStockBasicInfoTests(SimpleTestCase):
    def test_non_a_share_source_rows_are_rejected(self):
        ak = _FakeAk()
        original = ak.stock_info_sh_name_code

        def shanghai(symbol):
            frame = original(symbol)
            if symbol == "主板A股":
                return pd.concat([
                    frame,
                    pd.DataFrame([
                        {"证券代码": "110075", "证券简称": "可转债"},
                        {"证券代码": "900901", "证券简称": "B股"},
                    ]),
                ], ignore_index=True)
            return frame

        ak.stock_info_sh_name_code = shanghai
        rows = AkshareFetcher(ak=ak).fetch_all_stock_basic_info()

        codes = {row["code"] for row in rows}
        self.assertNotIn("110075", codes)
        self.assertNotIn("900901", codes)
        self.assertIn("600000", codes)

    def test_shanghai_main_board_and_star_market_are_merged(self):
        ak = _FakeAk()
        fetcher = AkshareFetcher(ak=ak)

        rows = fetcher.fetch_all_stock_basic_info()

        self.assertEqual(ak.shanghai_symbols, ["主板A股", "科创板"])
        self.assertEqual(
            [row["code"] for row in rows],
            ["600000", "688001", "000001", "830799"],
        )
        self.assertTrue(all(row["market"] == "SH" for row in rows[:2]))

    def test_star_market_failure_keeps_other_markets(self):
        ak = _FakeAk()

        def shanghai(symbol):
            if symbol == "科创板":
                raise RuntimeError("star endpoint unavailable")
            return pd.DataFrame([{"证券代码": "600000", "证券简称": "浦发银行"}])

        ak.stock_info_sh_name_code = shanghai
        fetcher = AkshareFetcher(ak=ak)
        fetcher.max_retries = 0

        with patch("global_config.data_fetch.logger.warning"):
            rows = fetcher.fetch_all_stock_basic_info()

        self.assertIn("600000", {row["code"] for row in rows})
        self.assertIn("000001", {row["code"] for row in rows})
