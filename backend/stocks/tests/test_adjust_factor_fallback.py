"""新浪缺少复权因子时的腾讯公司行为降级测试。"""

from decimal import Decimal
from unittest.mock import patch

import pandas as pd
from django.test import SimpleTestCase

from global_config.data_fetch import (
    DataFetchError,
    _build_tencent_adjust_factor_frame,
)


def _row(day, close, event=None):
    return [day, str(close), str(close), str(close), str(close), "1", event or {}, "0", "0"]


class TencentAdjustFactorFallbackTests(SimpleTestCase):
    ROWS = [
        _row("2024-05-23", "40.03"),
        _row("2024-05-24", "39.50", {
            "nd": "2023", "fh_sh": "2.835", "djr": "2024-05-23",
            "cqr": "2024-05-24", "FHcontent": "10派2.835元",
        }),
        _row("2025-06-12", "60.55"),
        _row("2025-06-13", "58.50", {
            "nd": "2024", "fh_sh": "11.31", "djr": "2025-06-12",
            "cqr": "2025-06-13", "FHcontent": "10派11.31元",
        }),
        _row("2025-10-30", "60.03"),
        _row("2025-10-31", "60.70", {
            "nd": "2025", "fh_sh": "4.2073", "djr": "2025-10-30",
            "cqr": "2025-10-31", "FHcontent": "10派4.2073元",
        }),
        _row("2026-08-06", "42.60"),
        _row("2026-08-07", "40.09", {
            "nd": "2025", "fh_sh": "12.3852", "djr": "2026-08-06",
            "cqr": "2026-08-07", "FHcontent": "10派12.3852元",
        }),
    ]

    def test_cash_dividends_build_multiplicative_qfq_and_hfq_factors(self):
        qfq = _build_tencent_adjust_factor_frame(self.ROWS, "qfq-factor")
        hfq = _build_tencent_adjust_factor_frame(self.ROWS, "hfq-factor")
        qfq = qfq.set_index("日期")["复权因子"]
        hfq = hfq.set_index("日期")["复权因子"]

        self.assertEqual(qfq.loc["2026-08-07"], 1.0)
        self.assertEqual(hfq.loc["1900-01-01"], 1.0)
        for day in ("2024-05-24", "2025-06-13", "2025-10-31", "2026-08-07"):
            self.assertAlmostEqual(qfq.loc[day] * hfq.loc[day], hfq.loc["2026-08-07"], places=12)

        expected = (
            Decimal("40.03") / Decimal("39.7465")
            * Decimal("60.55") / Decimal("59.419")
            * Decimal("60.03") / Decimal("59.60927")
            * Decimal("42.60") / Decimal("41.36148")
        )
        self.assertAlmostEqual(hfq.loc["2026-08-07"], float(expected), places=12)

    def test_duplicate_rows_do_not_duplicate_events(self):
        rows = self.ROWS + [self.ROWS[1]]
        frame = _build_tencent_adjust_factor_frame(rows, "hfq-factor")
        self.assertEqual(frame["日期"].nunique(), len(frame))
        self.assertEqual((frame["日期"] == "2024-05-24").sum(), 1)

    def test_unsupported_corporate_action_is_rejected(self):
        rows = [
            _row("2024-05-23", "10"),
            _row("2024-05-24", "9", {
                "fh_sh": "0", "sg": "10", "cqr": "2024-05-24",
            }),
        ]
        with self.assertRaisesRegex(DataFetchError, "不支持的公司行为"):
            _build_tencent_adjust_factor_frame(rows, "hfq-factor")

    def test_fetch_falls_back_after_sina_missing_factor(self):
        from global_config.data_fetch import AkshareFetcher

        fallback = pd.DataFrame({"日期": ["1900-01-01"], "复权因子": [1.0]})
        with patch(
            "global_config.data_fetch._fetch_sina_daily_isolated",
            side_effect=RuntimeError("sina hfq factor not available"),
        ), patch(
            "global_config.data_fetch._fetch_tencent_adjust_factor",
            return_value=fallback,
        ) as tencent:
            result = AkshareFetcher(max_retries=0, ak=object()).fetch_stock_adjust_factor(
                "689009", adjust="hfq-factor"
            )

        self.assertFalse(result.empty)
        tencent.assert_called_once_with("689009", "hfq-factor")
