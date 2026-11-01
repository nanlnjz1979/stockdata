from unittest.mock import patch

import pandas as pd
from django.test import SimpleTestCase

from views.financial_data_views import build_financial_rows


def _report(report_period, announcement, update_at, items):
    """构造一份新浪三大报表形态的表。

    新浪返回结构是**转置**的：每行一个报告期，每列一个项目（如「营业总收入」），
    另有「报告日」「公告日期」「更新日期」等元信息列。
    """
    frame = pd.DataFrame([items])
    frame.insert(0, "报告日", report_period)
    frame["公告日期"] = announcement
    frame["更新日期"] = update_at
    return frame


class BuildFinancialRowsTests(SimpleTestCase):
    def test_joins_three_statements_on_report_period(self):
        income = _report(
            "20260930", "20261031", "2026-10-30 10:40:05",
            {"营业总收入": 133.0, "净利润": 66.0},
        )
        balance = _report(
            "20260930", "20261031", "2026-10-30 10:40:05",
            {"资产总计": 500.0, "负债合计": 200.0},
        )
        cash = _report(
            "20260930", "20261031", "2026-10-30 10:40:05",
            {"经营活动产生的现金流量净额": 30.0},
        )

        rows = build_financial_rows("600519", {
            "lrb": income, "fzb": balance, "llb": cash,
        })

        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["code"], "600519")
        self.assertEqual(row["date"], "2026-09-30")
        self.assertEqual(row["CM_TOR"], 133.0)
        self.assertEqual(row["CM_NP"], 66.0)
        self.assertEqual(row["raw_total_assets"], 500.0)
        self.assertEqual(row["raw_total_liabilities"], 200.0)
        self.assertEqual(row["CM_NOCF"], 30.0)
        self.assertEqual(row["source_publish_date"], "2026-10-31")
        self.assertIsNotNone(row["source_updated_at"])
        self.assertIsNotNone(row["visible_date"])

    def test_missing_metric_is_none_not_zero(self):
        income = _report(
            "20260930", "20261031", "2026-10-30 10:40:05",
            {"营业总收入": 133.0},
        )
        rows = build_financial_rows("600519", {"lrb": income})
        self.assertIsNone(rows[0]["CM_NP"])
        self.assertIsNone(rows[0]["CM_BEPS"])

    def test_empty_reports_return_no_rows(self):
        self.assertEqual(build_financial_rows("600519", {}), [])

    def test_balance_sheet_items_do_not_reuse_cm_columns(self):
        """资产负债表科目与 CM_ 列语义不同，不能复用同名列。"""
        balance = _report(
            "20260930", "20261031", "2026-10-30 10:40:05",
            {"所有者权益(或股东权益)合计": 300.0},
        )
        rows = build_financial_rows("600519", {"fzb": balance})
        row = rows[0]
        self.assertEqual(row["raw_equity_total"], 300.0)
        # CM_GW 在 gjzb 口径里是「商誉」，绝不能被权益合计覆盖
        self.assertIsNone(row["CM_GW"])
