import csv
import os
import tempfile
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

from django.test import RequestFactory, SimpleTestCase, TestCase
from django.utils import timezone

from stocks.models import Task
from views.financial_data_views import (
    FinancialDataStatusView,
    local_max_report_period,
    select_pending_stock_codes,
)


class LocalMaxReportPeriodTests(SimpleTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="fin-views-")
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def _write_csv(self, code, periods):
        path = self.dir / f"{code}.csv"
        with path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=["code", "date"])
            writer.writeheader()
            for period in periods:
                writer.writerow({"code": code, "date": period})
        return path

    def test_returns_max_period_from_csv(self):
        self._write_csv("600519", ["2025-03-31", "2025-09-30", "2025-06-30"])
        with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(self.dir)):
            self.assertEqual(local_max_report_period("600519"), "2025-09-30")

    def test_returns_none_when_csv_missing(self):
        with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(self.dir)):
            self.assertIsNone(local_max_report_period("600519"))

    def test_ignores_unreadable_csv(self):
        path = self.dir / "600519.csv"
        path.write_text("坏掉的文件\n不是csv", encoding="utf-8")
        with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(self.dir)):
            self.assertIsNone(local_max_report_period("600519"))


class SelectPendingStockCodesTests(SimpleTestCase):
    """增量判定必须按「报告期新鲜度」，不能按「CSV 文件是否存在」。

    旧实现按文件是否存在判断：首次全量下载后，每天生成的必然是 0 条任务，
    财务数据永远不刷新。这是「数据存在但陈旧」的根因。
    """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="fin-pending-")
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def _write_csv(self, code, periods):
        path = self.dir / f"{code}.csv"
        with path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=["code", "date"])
            writer.writeheader()
            for period in periods:
                writer.writerow({"code": code, "date": period})
        return path

    def test_incremental_skips_codes_already_at_target_period(self):
        self._write_csv("600519", ["2025-09-30"])
        with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(self.dir)), \
             patch("global_config.stock_info.StockInfo.get_all_stocks",
                   return_value=[{"code": "600519"}, {"code": "000001"}]), \
             patch("views.financial_data_views.target_report_period",
                   return_value="2025-09-30"):
            codes, stats = select_pending_stock_codes("incremental")
        self.assertEqual(codes, ["000001"])
        self.assertEqual(stats["skipped_fresh"], 1)

    def test_incremental_includes_codes_whose_period_is_older(self):
        self._write_csv("600519", ["2025-06-30"])
        with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(self.dir)), \
             patch("global_config.stock_info.StockInfo.get_all_stocks",
                   return_value=[{"code": "600519"}]), \
             patch("views.financial_data_views.target_report_period",
                   return_value="2025-09-30"):
            codes, stats = select_pending_stock_codes("incremental")
        self.assertEqual(codes, ["600519"])
        self.assertEqual(stats["skipped_fresh"], 0)

    def test_existing_but_stale_csv_is_still_refreshed(self):
        """这是旧实现漏掉的场景：CSV 在，但报告期落后，仍需重抓。"""
        self._write_csv("600519", ["2020-09-30"])
        with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(self.dir)), \
             patch("global_config.stock_info.StockInfo.get_all_stocks",
                   return_value=[{"code": "600519"}]), \
             patch("views.financial_data_views.target_report_period",
                   return_value="2025-09-30"):
            codes, _stats = select_pending_stock_codes("incremental")
        self.assertEqual(codes, ["600519"])

    def test_full_mode_selects_all_codes(self):
        self._write_csv("600519", ["2025-09-30"])
        self._write_csv("000003", ["2025-09-30"])
        with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(self.dir)), \
             patch("global_config.stock_info.StockInfo.get_all_stocks",
                   return_value=[{"code": "600519"}, {"code": "000001"}]), \
             patch("views.financial_data_views.target_report_period",
                   return_value="2025-09-30"):
            codes, _stats = select_pending_stock_codes("full")
        self.assertEqual(sorted(codes), ["000001", "000003", "600519"])

    def test_unknown_target_period_generates_nothing(self):
        with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(self.dir)), \
             patch("global_config.stock_info.StockInfo.get_all_stocks",
                   return_value=[{"code": "600519"}]), \
             patch("views.financial_data_views.target_report_period",
                   return_value=""):
            codes, stats = select_pending_stock_codes("incremental")
        self.assertEqual(codes, [])
        self.assertEqual(stats["skipped_fresh"], 1)


class FinancialDataStatusTests(TestCase):
    def setUp(self):
        Task.objects.all().delete()
        self.factory = RequestFactory()

    def test_last_run_comes_from_sqlite_task_queue(self):
        ended_at = timezone.now().replace(microsecond=0)
        Task.objects.create(
            task_id='financial-success',
            task_type='FINANCIAL_DATA_Update',
            task_desc='财务数据更新',
            status='成功',
            ended_at=ended_at,
        )
        Task.objects.create(
            task_id='financial-newer-failed',
            task_type='FINANCIAL_DATA_Update',
            task_desc='财务数据更新',
            status='失败',
            ended_at=ended_at + timedelta(minutes=5),
        )
        request = self.factory.get('/api/stocks/update/financial_data/status')

        with patch(
            'views.financial_data_views.select_pending_stock_codes',
            return_value=([], {'target_report_period': '2026-09-30', 'total': 0}),
        ):
            response = FinancialDataStatusView.as_view()(request)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data['last_run_at'], ended_at.isoformat(timespec='seconds'))
