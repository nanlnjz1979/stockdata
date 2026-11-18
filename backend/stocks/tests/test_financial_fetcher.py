import threading
import time
from unittest.mock import patch

import pandas as pd
from django.test import SimpleTestCase

from stocks.financial_fetcher import (
    GLOBAL_CONCURRENCY,
    RETRY_BACKOFF_SECONDS,
    fetch_with_backoff,
)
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

    def test_financial_industry_balance_sheet_aliases(self):
        """银行/保险/券商使用不同科目名，也必须映射股本和归母权益。"""
        balance = _report(
            "20260930", "20261031", "2026-10-30 10:40:05",
            {
                "股本": 1_940_600_000.0,
                "归属于母公司的股东权益合计": 556_701_000_000.0,
                "所有者权益": 600_000_000_000.0,
            },
        )
        rows = build_financial_rows("000001", {"fzb": balance})
        row = rows[0]
        self.assertEqual(row["total_shares"], 1_940_600_000.0)
        self.assertEqual(row["raw_equity_parent"], 556_701_000_000.0)
        self.assertEqual(row["raw_equity_total"], 600_000_000_000.0)

    def test_visible_date_uses_latest_statement_update(self):
        """三张表的更新时间不同时，必须等最后一张表可见后才能暴露整行。"""
        income = _report(
            "20260930", "20261020", "2026-10-20 10:00:00",
            {"营业总收入": 133.0},
        )
        balance = _report(
            "20260930", "20261026", "2026-10-26 18:00:00",
            {"股本": 1_940_600_000.0},
        )
        rows = build_financial_rows("000001", {
            "lrb": income, "fzb": balance,
        })
        row = rows[0]
        self.assertEqual(row["visible_date"], "2026-10-27")
        self.assertEqual(row["source_updated_at"], "2026-10-26 18:00:00")
        self.assertEqual(row["source_publish_date"], "2026-10-26")

    def test_visible_date_repairs_sina_year_offset(self):
        """新浪 update_time 的年份会错位，可见日须按报告期季度还原年份。"""
        income = _report(
            "20260930", "20271028", "2027-10-27 19:00:00",
            {"营业总收入": 133.0},
        )
        rows = build_financial_rows("600519", {"lrb": income})
        self.assertEqual(rows[0]["visible_date"], "2026-10-28")


class FetchWithBackoffTests(SimpleTestCase):
    """抓取重试与限流的退避行为。"""

    def test_returns_value_on_first_success(self):
        calls = []

        def ok():
            calls.append(1)
            return "value"

        self.assertEqual(fetch_with_backoff(ok), "value")
        self.assertEqual(len(calls), 1)

    def test_retries_then_succeeds(self):
        calls = []

        def flaky():
            calls.append(1)
            if len(calls) < 3:
                raise OSError("SSLError")
            return "recovered"

        with patch("stocks.financial_fetcher.time.sleep"):
            self.assertEqual(fetch_with_backoff(flaky), "recovered")
        self.assertEqual(len(calls), 3)

    def test_gives_up_after_max_retries(self):
        calls = []

        def always_fail():
            calls.append(1)
            raise OSError("SSLError")

        with patch("stocks.financial_fetcher.time.sleep"):
            with self.assertRaises(OSError):
                fetch_with_backoff(always_fail)
        self.assertEqual(len(calls), len(RETRY_BACKOFF_SECONDS) + 1)

    def test_backoff_sequence_and_concurrency_are_bounded(self):
        self.assertEqual(RETRY_BACKOFF_SECONDS, (2, 4, 8, 16, 30))
        self.assertEqual(GLOBAL_CONCURRENCY, 4)

    def test_concurrency_is_capped_globally(self):
        """进程级信号量必须真的限流，不能只靠单任务内约定。"""
        peak = 0
        current = 0
        lock = threading.Lock()

        def task():
            nonlocal peak, current
            with lock:
                current += 1
                peak = max(peak, current)
            time.sleep(0.02)
            with lock:
                current -= 1

        with patch("stocks.financial_fetcher.time.sleep"):
            threads = [threading.Thread(target=task) for _ in range(12)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        self.assertLessEqual(peak, GLOBAL_CONCURRENCY)
