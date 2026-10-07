"""增量更新任务生成（IncrementalUpdateTask.generate）测试。

重点：结束日期取「最近交易日」而不是日历当天——否则假期会被当成区间终点，
且 end_date 逐日漂移会让去重键每天都变、同一只股票天天重复入队。
"""

import json
from datetime import date, datetime
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase

from stocks.tasks.incremental_update import IncrementalUpdateTask


class IncrementalGenerateEndDateTests(SimpleTestCase):
    def _generate(self, last_dates, reference):
        """跑一次 generate，返回 (结果, 入队任务参数列表)。"""
        orm = MagicMock()
        orm.list_tasks.return_value = []
        task = IncrementalUpdateTask(orm)
        with patch(
            "stocks.tasks.incremental_update.FileConfig.get", return_value="csv"
        ), patch(
            "stocks.tasks.incremental_update._get_all_stocks_last_date_cvs",
            return_value=dict(last_dates),
        ), patch(
            "global_config.stock_info.StockInfo.get_all_stocks", return_value=[]
        ), patch(
            "stocks.tasks.incremental_update.is_all_holiday", return_value=False
        ), patch(
            "stocks.tasks.incremental_update.latest_trading_day",
            return_value=reference,
        ):
            result = task.generate("STOCK_Update", "desc", {}, priority=1)
        enqueued = [json.loads(call.args[3]) for call in orm.insert_task.call_args_list]
        return result, enqueued

    def test_end_date_uses_last_trading_day_not_calendar_today(self):
        # 10/5 是国庆假期，最近交易日是 9/30；股票数据停在 9/28 → 区间 9/29~9/30
        result, enqueued = self._generate(
            {"600293": datetime(2026, 9, 28)}, date(2026, 9, 30)
        )
        self.assertEqual(result["generated"], 1)
        self.assertEqual(enqueued[0]["start_date"], "20260929")
        self.assertEqual(enqueued[0]["end_date"], "20260930")

    def test_stock_missing_only_last_trading_day_is_skipped(self):
        # 002813 停在 9/29，最近交易日 9/30 → start == end → 不再生成跨假期任务
        result, enqueued = self._generate(
            {"002813": datetime(2026, 9, 29)}, date(2026, 9, 30)
        )
        self.assertEqual(result["generated"], 0)
        self.assertEqual(result["skipped_no_range"], 1)
        self.assertEqual(enqueued, [])

    def test_up_to_date_stock_is_skipped(self):
        result, enqueued = self._generate(
            {"000001": datetime(2026, 9, 30)}, date(2026, 9, 30)
        )
        self.assertEqual(result["generated"], 0)
        self.assertEqual(enqueued, [])

    def test_end_date_is_shared_by_all_enqueued_tasks(self):
        result, enqueued = self._generate(
            {"600293": datetime(2026, 9, 28), "002860": datetime(2026, 9, 21)},
            date(2026, 9, 30),
        )
        self.assertEqual(result["generated"], 2)
        self.assertEqual({p["end_date"] for p in enqueued}, {"20260930"})

    def test_dry_run_does_not_enqueue(self):
        orm = MagicMock()
        orm.list_tasks.return_value = []
        task = IncrementalUpdateTask(orm)
        with patch(
            "stocks.tasks.incremental_update.FileConfig.get", return_value="csv"
        ), patch(
            "stocks.tasks.incremental_update._get_all_stocks_last_date_cvs",
            return_value={"600293": datetime(2026, 9, 28)},
        ), patch(
            "global_config.stock_info.StockInfo.get_all_stocks", return_value=[]
        ), patch(
            "stocks.tasks.incremental_update.is_all_holiday", return_value=False
        ), patch(
            "stocks.tasks.incremental_update.latest_trading_day",
            return_value=date(2026, 9, 30),
        ):
            result = task.generate("STOCK_Update", "desc", {}, priority=1, dry_run=True)
        self.assertEqual(result["generated"], 1)
        self.assertTrue(result["dry_run"])
        orm.insert_task.assert_not_called()
