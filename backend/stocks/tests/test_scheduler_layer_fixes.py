"""任务/调度层中危修复的回归测试。

覆盖四类问题：
1. 全量/增量下载只落 CSV，由 finalize 统一批量装载进 ClickHouse
2. 队列 worker 认领任务后崩溃/落状态失败时不再永久「处理中」
3. generate() 去重临界区被进程内锁串行化（TOCTOU）
4. 交易日历投影区日期在 is_trading_day 中按「不可判定」处理
"""

import json
import threading
from collections import deque
from datetime import date
from unittest.mock import MagicMock, patch

import pandas as pd
from django.test import SimpleTestCase

import stocks.tasks.QueueUpdateTask as qut
import stocks.tasks.download_daily as download_daily
import stocks.tasks.incremental_update as incremental_update
import stocks.tasks.index_daily as index_daily
from stocks.tasks.download_daily import DownloadDailyTask
from stocks.trading_calendar import (
    CalendarSyncError,
    _load_published_calendar,
    is_trading_day,
)


class DownloadDailyCsvSaveTests(SimpleTestCase):
    """全量下载只落 CSV：逐只抓取写 data/daily，由 finalize 统一批量装载。"""

    def test_run_writes_every_code_to_csv(self):
        saved = []

        def fake_save(code, df, file_name=None):
            saved.append((code, file_name))
            return len(df)

        codes = [f"{i:06d}" for i in range(40)]
        frame = pd.DataFrame([{
            "日期": "2026-09-28", "开盘": 1, "收盘": 1, "最高": 1, "最低": 1, "成交量": 1,
        }])

        task = DownloadDailyTask()
        task.task_id = "t1"
        task.task_type = "Download_Full_Daily"
        task.params_str = json.dumps({"codes": codes})

        with patch.object(download_daily, "save_to_csv", side_effect=fake_save), \
             patch.object(download_daily.fetcher, "fetch_stock_daily", return_value=frame), \
             patch.object(download_daily, "_stock_daily_dir", side_effect=lambda d: d):
            ok = task.run()

        self.assertTrue(ok)
        self.assertEqual(sorted(code for code, _ in saved), sorted(codes))
        # 落盘目录是完整目录 data/daily（增量写 data/daily_append）
        self.assertTrue(all(dir_name == "data/daily" for _, dir_name in saved))

    def test_finalize_triggers_stock_daily_load(self):
        with patch("views.restore_backup.trigger_load_after_download") as trigger:
            message = DownloadDailyTask.finalize(task_ids=["t1", "t2"])

        self.assertTrue(message)
        args = trigger.call_args[0]
        self.assertEqual(args[1], "data/daily")
        self.assertEqual(args[2], "data/daily_append")
        self.assertEqual(args[3], "stock_daily")


class _FakeOrm:
    """第一次状态写入故意抛错，模拟「认领后落状态失败」。"""

    def __init__(self, task_type):
        self.task_type = task_type
        self.calls = []
        self._claimed = False
        self._failed_once = False

    def next_pending_task(self, task_type=None):
        if self._claimed:
            return None
        self._claimed = True
        return {
            "task_id": "t1",
            "task_type": self.task_type,
            "task_desc": "d",
            "task_params": '{"code":"000001"}',
            "priority": 1,
        }

    def update_task_status(self, task_id, status):
        self.calls.append((task_id, status))
        if status == "成功" and not self._failed_once:
            self._failed_once = True
            raise RuntimeError("task insert failed")

    def count_tasks(self, status=None, **kwargs):
        return 0


def _fresh_ctrl():
    return {
        "thread_pool": None,
        "stop_event": threading.Event(),
        "state": {
            "running": True, "paused": False, "stopped": False,
            "updated_count": 0, "success_count": 0, "failed_count": 0,
            "failure_rate": 0.0, "total_codes": 0, "initial_pending_count": 0,
            "pending_count": 0, "processing_count": 0, "current_codes": [],
            "started_at": None, "ended_at": None, "stopping": False, "message": "x",
        },
        "active_threads": 1,
        "started_monotonic": None,
        "completion_times": deque(maxlen=5000),
        "thread_lock": threading.Lock(),
    }


class QueueWorkerRecoveryTests(SimpleTestCase):
    """认领后最终状态写入失败时，finally 必须把任务落到终态而非留在「处理中」。"""

    def test_claimed_task_is_recovered_when_status_write_fails(self):
        orm = _FakeOrm(DownloadDailyTask.taskID())

        with patch.object(qut, "_queue_ctrl", _fresh_ctrl()), \
             patch.object(qut, "get_conn", return_value=object()), \
             patch.object(qut, "put_conn"), \
             patch("stocks.tasks.QtasksOrm.get_instance", return_value=orm), \
             patch.object(DownloadDailyTask, "run", return_value=True), \
             patch.object(DownloadDailyTask, "finalize", return_value=None):
            qut._worker_thread()

        self.assertIn(("t1", "成功"), orm.calls)   # 首次写入尝试（抛错）
        self.assertIn(("t1", "失败"), orm.calls)   # finally 兜底
        self.assertEqual(orm.calls[-1], ("t1", "失败"))


class GenerateLockTests(SimpleTestCase):
    """generate() 的「读快照 → 比对 → 入队」须在进程内锁内执行。"""

    def test_incremental_generate_enters_lock(self):
        orm = MagicMock()
        orm.list_tasks.return_value = []
        task = incremental_update.IncrementalUpdateTask(orm)
        with patch.object(incremental_update, "_GENERATE_LOCK") as lock, \
             patch("stocks.tasks.incremental_update.FileConfig.get", return_value="csv"), \
             patch("stocks.tasks.incremental_update._get_all_stocks_last_date_cvs", return_value={}), \
             patch(
                 "global_config.stock_info.StockInfo.get_all_stocks",
                 return_value=[{"code": "600000", "market": "SH"}],
             ), \
             patch("stocks.tasks.incremental_update.latest_trading_day", return_value=date(2026, 9, 30)):
            task.generate("STOCK_Update", "desc", {})
        lock.__enter__.assert_called_once()
        lock.__exit__.assert_called_once()

    def test_index_generate_enters_lock(self):
        orm = MagicMock()
        orm.list_tasks.return_value = []
        task = index_daily.IndexUpdateTask(orm)
        with patch.object(index_daily, "_GENERATE_LOCK") as lock, \
             patch("stocks.tasks.index_daily.fetch_index_catalog", return_value=[]), \
             patch("stocks.tasks.index_daily.load_index_last_dates", return_value={}), \
             patch("stocks.tasks.index_daily.latest_trading_day", return_value=date(2026, 9, 30)):
            task.generate("INDEX_Update", "desc", {})
        lock.__enter__.assert_called_once()
        lock.__exit__.assert_called_once()


class CalendarProjectionTests(SimpleTestCase):
    """投影区日期（数据源未覆盖、仅按工作日推算）应视为不可判定。"""

    def test_load_separates_projection_dates(self):
        class Conn:
            def execute(self, sql, params):
                return [
                    (date(2026, 1, 5), 1, "akshare"),
                    (date(2026, 1, 6), 0, "weekend"),
                    (date(2026, 12, 31), 1, "weekday_projection"),
                ]

        calendar, projected = _load_published_calendar(Conn(), "CN_A")
        self.assertEqual(
            calendar,
            {date(2026, 1, 5): True, date(2026, 1, 6): False, date(2026, 12, 31): True},
        )
        self.assertEqual(projected, {date(2026, 12, 31)})

    def test_projected_open_day_is_unknown_not_trading(self):
        calendar = {date(2026, 12, 31): True}
        with patch("stocks.trading_calendar.get_published_calendar", return_value=calendar), \
             patch.dict("stocks.trading_calendar._calendar_projection_cache",
                        {"CN_A": {date(2026, 12, 31)}}):
            with self.assertRaises(CalendarSyncError):
                is_trading_day(date(2026, 12, 31))

    def test_source_backed_open_day_still_returns_true(self):
        calendar = {date(2026, 1, 5): True}
        with patch("stocks.trading_calendar.get_published_calendar", return_value=calendar), \
             patch.dict("stocks.trading_calendar._calendar_projection_cache", {"CN_A": set()}):
            self.assertTrue(is_trading_day(date(2026, 1, 5)))


class ConfigJobAutoStartsQueueTests(SimpleTestCase):
    """配置型计划生成任务后要自动拉起消费线程。

    此前 run_config_job 只入队，队列必须人工在「数据更新」页启动；16:30 的行情
    更新因此只是把任务堆进表里，数据实际没有更新。
    """

    def _run(self, generated):
        from stocks.tasks import scheduler

        fake_task = MagicMock()
        fake_task.generate.return_value = {"generated": generated}
        with patch("stocks.schedule_configs.execution_context",
                   return_value=({}, "desc")), \
             patch("stocks.tasks.QtasksOrm", MagicMock()), \
             patch.dict(scheduler.tasks, {"STOCK_Update": MagicMock(return_value=fake_task)}), \
             patch.object(scheduler, "get_conn", MagicMock()), \
             patch.object(scheduler, "put_conn", MagicMock()), \
             patch("stocks.tasks.QueueUpdateTask._start_queue_update_thread") as start:
            ok = scheduler.run_config_job("STOCK_Update")
        return ok, start

    def test_starts_queue_when_tasks_generated(self):
        ok, start = self._run(3)
        self.assertTrue(ok)
        start.assert_called_once_with()

    def test_does_not_start_queue_without_tasks(self):
        ok, start = self._run(0)
        self.assertTrue(ok)
        start.assert_not_called()


class IncrementalCsvSaveTests(SimpleTestCase):
    """增量下载只落待装载 CSV，不再直写 ClickHouse。"""

    def test_incremental_run_saves_to_append_dir(self):
        saved = []

        def fake_save(code, df, file_name=None):
            saved.append((code, file_name))
            return len(df)

        frame = pd.DataFrame([{
            "日期": "2026-09-28", "开盘": 1, "收盘": 1, "最高": 1, "最低": 1, "成交量": 1,
        }])

        task = incremental_update.IncrementalUpdateTask()
        task.task_id = "t1"
        params_str = json.dumps({
            "code": "000001", "start_date": "20260928", "end_date": "20260930",
        })

        with patch.object(incremental_update, "save_to_csv", side_effect=fake_save), \
             patch.object(incremental_update, "AkshareFetcher") as fetcher_cls, \
             patch.object(incremental_update, "_reject_amplified_daily",
                          side_effect=lambda f, c, s, e, df, conn: df):
            fetcher_cls.return_value.fetch_stock_daily.return_value = frame
            ok = task.run(params_str=params_str)

        self.assertTrue(ok)
        self.assertEqual([code for code, _ in saved], ["000001"])
        self.assertIn("daily_append", saved[0][1])
