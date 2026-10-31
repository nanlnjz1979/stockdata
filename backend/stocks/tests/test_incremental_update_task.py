"""增量更新任务生成（IncrementalUpdateTask.generate）测试。

重点：结束日期取「最近交易日」而不是日历当天——否则假期会被当成区间终点，
且 end_date 逐日漂移会让去重键每天都变、同一只股票天天重复入队。
"""

import json
from datetime import date, datetime
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase

from stocks.tasks.incremental_update import (
    IncrementalUpdateTask,
    _empty_result_is_suspicious,
)


class IncrementalGenerateEndDateTests(SimpleTestCase):
    def _generate(self, last_dates, reference, stock_codes=None):
        """跑一次 generate，返回 (结果, 入队任务参数列表)。"""
        orm = MagicMock()
        orm.list_tasks.return_value = []
        task = IncrementalUpdateTask(orm)
        stocks = [
            {'code': code, 'listing_date': None}
            for code in (last_dates if stock_codes is None else stock_codes)
        ]
        with patch(
            "stocks.tasks.incremental_update.FileConfig.get", return_value="csv"
        ), patch(
            "stocks.tasks.incremental_update._get_all_stocks_last_date_cvs",
            return_value=dict(last_dates),
        ), patch(
            "global_config.stock_info.StockInfo.get_all_stocks", return_value=stocks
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

    def test_stock_missing_only_last_trading_day_is_generated(self):
        # 002813 停在 9/29，9/30 是交易日 → start == end == 9/30，
        # 说明库里就缺这一天，必须补抓。
        # 早先一律跳过（start >= end），导致 2026-10-28 有 1052 只股票
        # 因为前一次抓取失败而永远停在 10-27。
        result, enqueued = self._generate(
            {"002813": datetime(2026, 9, 29)}, date(2026, 9, 30)
        )
        self.assertEqual(result["generated"], 1)
        self.assertEqual(enqueued[0]["start_date"], "20260930")
        self.assertEqual(enqueued[0]["end_date"], "20260930")

    def test_non_trading_single_day_is_skipped(self):
        # 10/5 是国庆假期（非交易日）：区间里没有真正的交易日，
        # 生成任务只会空跑，跳过。
        with patch(
            "stocks.tasks.incremental_update._is_non_trading_day",
            return_value=True,
        ):
            result, enqueued = self._generate(
                {"002813": datetime(2026, 10, 4)}, date(2026, 10, 5)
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
            "global_config.stock_info.StockInfo.get_all_stocks",
            return_value=[{"code": "600293", "listing_date": None}],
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

    def test_codes_outside_stock_universe_are_skipped(self):
        result, enqueued = self._generate(
            {
                "600293": datetime(2026, 9, 28),
                "110075": datetime(2026, 9, 28),
                "019018": datetime(2026, 9, 28),
            },
            date(2026, 9, 30),
            stock_codes=["600293"],
        )

        self.assertEqual(result["generated"], 1)
        self.assertEqual(result["skipped_non_stock"], 2)
        self.assertEqual([task["code"] for task in enqueued], ["600293"])

    def test_clickhouse_mode_includes_stock_info_code_with_no_daily_rows(self):
        """stock_daily 尚无首行的新代码也必须生成首个增量任务。"""
        orm = MagicMock()
        orm.list_tasks.return_value = []
        task = IncrementalUpdateTask(orm)
        with patch(
            "stocks.tasks.incremental_update.FileConfig.get", return_value="clickhouse"
        ), patch(
            "stocks.tasks.incremental_update._get_all_stocks_last_date",
            return_value={"600293": datetime(2026, 9, 28)},
        ), patch(
            "global_config.stock_info.StockInfo.get_all_stocks",
            return_value=[
                {"code": "600293", "listing_date": "2010-01-01"},
                {"code": "688001", "listing_date": "2020-07-22"},
            ],
        ), patch(
            "stocks.tasks.incremental_update.is_all_holiday", return_value=False
        ), patch(
            "stocks.tasks.incremental_update.latest_trading_day",
            return_value=date(2026, 9, 30),
        ):
            result = task.generate("STOCK_Update", "desc", {}, priority=1, conn=MagicMock())

        enqueued = [json.loads(call.args[3]) for call in orm.insert_task.call_args_list]
        self.assertEqual(result["generated"], 2)
        self.assertIn(
            {
                "code": "688001",
                "start_date": "20200722",
                "end_date": "20260930",
                "adjust": "",
            },
            enqueued,
        )

    def test_clickhouse_mode_uses_default_start_when_listing_date_missing(self):
        orm = MagicMock()
        orm.list_tasks.return_value = []
        task = IncrementalUpdateTask(orm)
        with patch(
            "stocks.tasks.incremental_update.FileConfig.get", return_value="clickhouse"
        ), patch(
            "stocks.tasks.incremental_update._get_all_stocks_last_date",
            return_value={},
        ), patch(
            "global_config.stock_info.StockInfo.get_all_stocks",
            return_value=[{"code": "688001", "listing_date": None}],
        ), patch(
            "stocks.tasks.incremental_update.is_all_holiday", return_value=False
        ), patch(
            "stocks.tasks.incremental_update.latest_trading_day",
            return_value=date(2026, 9, 30),
        ):
            result = task.generate("STOCK_Update", "desc", {}, priority=1, conn=MagicMock())

        enqueued = [json.loads(call.args[3]) for call in orm.insert_task.call_args_list]
        self.assertEqual(result["generated"], 1)
        self.assertEqual(enqueued[0]["start_date"], "20200101")


class EmptyResultGuardTests(SimpleTestCase):
    """所有数据源返回空时，不能一律当成「没有新数据」。

    限流时空表也是「成功」，当天行情会被静默漏掉；只有交易日、该股不在
    无成交名单、且库里确有历史时才按失败重试。
    """

    def _call(self, *, trading=True, no_trade=False, has_history=True,
              end="20261029", calendar_error=None):
        no_trade_model = MagicMock()
        no_trade_model.objects.filter.return_value.exists.return_value = no_trade
        trading_patch = (
            patch("stocks.tasks.incremental_update.is_trading_day",
                  side_effect=calendar_error)
            if calendar_error
            else patch("stocks.tasks.incremental_update.is_trading_day",
                       return_value=trading)
        )
        with trading_patch, patch(
            "stocks.tasks.incremental_update._previous_close",
            return_value=10.0 if has_history else None,
        ), patch("stocks.models.StockNoTradeDaily", no_trade_model):
            return _empty_result_is_suspicious("600000", "20261029", end, MagicMock())

    def test_trading_day_with_history_is_suspicious(self):
        self.assertTrue(self._call())

    def test_non_trading_day_is_not_suspicious(self):
        self.assertFalse(self._call(trading=False))

    def test_suspended_stock_is_not_suspicious(self):
        self.assertFalse(self._call(no_trade=True))

    def test_stock_without_history_is_not_suspicious(self):
        self.assertFalse(self._call(has_history=False))

    def test_calendar_failure_falls_back_to_no_data(self):
        self.assertFalse(self._call(calendar_error=RuntimeError("calendar down")))

    def test_bad_end_date_is_not_suspicious(self):
        self.assertFalse(self._call(end="not-a-date"))
