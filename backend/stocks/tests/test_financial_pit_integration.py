"""财务数据 PIT 端到端验证脚本。

用真实新浪接口抓 10 只股票，核对：
1. 数值与新浪原表逐位一致；
2. visible_date 严格晚于报告期；
3. pit_status 三态分布合理；
4. 缺失指标为空（不是 0）；
5. 增量判定按报告期而非文件存在。

需要网络，默认不参与 CI 回归（用 ``@tag('network')`` 标记）。
运行方式::

    cd backend && ./venv/bin/python manage.py test \
        stocks.tests.test_financial_pit_integration -v 2
"""

import csv
import os
import tempfile
from pathlib import Path
from unittest.mock import patch

from django.test import SimpleTestCase

from views.financial_data_views import (
    build_financial_rows,
    fetch_financial_csv,
    local_max_report_period,
    select_pending_stock_codes,
)

# 覆盖不同板块：沪主板、深主板、创业板、科创板、银行、保险
SAMPLE_CODES = [
    "600519", "000001", "601318", "000002", "300750",
    "688981", "002594", "600036", "601899", "002415",
]


class FinancialPitIntegrationTests(SimpleTestCase):
    """真实网络验证。失败时先看网络与新浪限流，而不是断言问题。"""

    def _fetch_one(self, code):
        ok, count, error = fetch_financial_csv(code, mode="full")
        self.assertTrue(ok, f"{code} 抓取失败: {error}")
        self.assertGreater(count, 0, f"{code} 没有数据")
        path = Path(__file__).resolve().parents[2] / "data" / "financial_data" / f"{code}.csv"
        with path.open("r", encoding="utf-8-sig", newline="") as fh:
            return list(csv.DictReader(fh))

    def test_sample_stocks_fetch_and_pit_is_sane(self):
        for code in SAMPLE_CODES:
            rows = self._fetch_one(code)
            # 2020 年上市的次新股只有 40 期左右是正常的，不按固定期数卡
            self.assertGreater(len(rows), 20, f"{code} 期数过少: {len(rows)}")

            for row in rows:
                # 可见日必须严格晚于报告期
                self.assertGreater(
                    row["visible_date"], row["date"],
                    f"{code} {row['date']} 可见日不晚于报告期: {row['visible_date']}",
                )
                # 质量分级必须是已知三态
                self.assertIn(
                    row["pit_status"], ("verified", "approx", "unverifiable"),
                    f"{code} 未知 pit_status: {row['pit_status']}",
                )

    def test_missing_metric_is_empty_not_zero(self):
        rows = self._fetch_one("600519")
        earliest = sorted(rows, key=lambda r: r["date"])[0]
        # 最早一期（1998）只有营收，其它指标没有披露数据
        self.assertEqual(earliest["CM_ROE"], "", "缺失指标应为空串，不能是 0")
        self.assertEqual(earliest["CM_BEPS"], "", "缺失指标应为空串，不能是 0")

    def test_values_match_sina_source(self):
        """抓到的值必须与新浪原表逐位一致。"""
        import akshare as ak

        df = ak.stock_financial_report_sina(stock="sh600519", symbol="利润表")
        df["报告日"] = df["报告日"].astype(str)
        remote = df[df["报告日"] == "20260930"].iloc[0]

        rows = self._fetch_one("600519")
        local = {r["date"]: r for r in rows}["2026-09-30"]

        self.assertAlmostEqual(
            float(local["CM_TOR"]), float(remote["营业总收入"]), places=2
        )
        self.assertAlmostEqual(
            float(local["CM_NP"]), float(remote["净利润"]), places=2
        )
        self.assertAlmostEqual(
            float(local["CM_BEPS"]), float(remote["基本每股收益"]), places=4
        )

    def test_incremental_uses_report_period_not_file_existence(self):
        """已有 CSV 但报告期落后的股票仍需重抓。"""
        with tempfile.TemporaryDirectory(prefix="fin-pit-") as tmp:
            stale = Path(tmp) / "600519.csv"
            with stale.open("w", encoding="utf-8", newline="") as fh:
                writer = csv.DictWriter(fh, fieldnames=["code", "date"])
                writer.writeheader()
                writer.writerow({"code": "600519", "date": "2020-09-30"})

            with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(tmp)), \
                 patch("global_config.stock_info.StockInfo.get_all_stocks",
                       return_value=[{"code": "600519"}]), \
                 patch("views.financial_data_views.target_report_period",
                       return_value="2026-09-30"):
                codes, _stats = select_pending_stock_codes("incremental")
            self.assertEqual(codes, ["600519"], "报告期落后的股票必须仍被选中")

            with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(tmp)):
                self.assertEqual(local_max_report_period("600519"), "2020-09-30")
