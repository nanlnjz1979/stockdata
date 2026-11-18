"""交易日历核心逻辑测试（构建行、发布快照、状态序列化）。

原先位于 backend/ 根目录，靠 sys.path 手工拼接才能导入；移入 stocks/tests/ 后
由 Django 测试运行器负责导入，不再需要路径 hack。
"""
import sys
import unittest
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from types import ModuleType
from unittest.mock import patch

import pandas as pd
import requests

from stocks.trading_calendar import (
    CalendarSyncError,
    DATA_UPDATE_TIME,
    build_calendar_rows,
    calendar_error_message,
    fetch_akshare_open_dates,
    get_published_calendar,
    get_calendar_snapshot_info,
    get_projected_days,
    is_trading_day,
    latest_trading_day,
    publish_calendar_snapshot,
    resolve_reference_date,
    serialize_calendar_task,
    _clear_calendar_cache,
)


class AkShareCalendarFetchTests(unittest.TestCase):
    def test_fetch_uses_bounded_session_timeout_and_retries(self):
        calls = []

        class Session:
            def mount(self, prefix, adapter):
                calls.append(("mount", prefix, adapter))

            def get(self, url, **kwargs):
                calls.append(("get", url, kwargs))
                return pd.DataFrame({"trade_date": [date(2026, 11, 6)]})

            def close(self):
                calls.append(("close",))

        fake_akshare = ModuleType("akshare")

        def tool_trade_date_hist_sina():
            return tool_trade_date_hist_sina.__globals__["requests"].get(
                "https://finance.sina.com.cn/realstock/company/klc_td_sh.txt"
            )

        fake_akshare.tool_trade_date_hist_sina = tool_trade_date_hist_sina
        with patch.dict(sys.modules, {"akshare": fake_akshare}), \
             patch("stocks.trading_calendar.requests.Session", return_value=Session()):
            self.assertEqual(fetch_akshare_open_dates(), {date(2026, 11, 6)})

        get_call = next(call for call in calls if call[0] == "get")
        self.assertEqual(get_call[1], "https://finance.sina.com.cn/realstock/company/klc_td_sh.txt")
        self.assertEqual(get_call[2]["timeout"], (5, 20))
        self.assertTrue(any(call[0] == "mount" and call[1] == "https://" for call in calls))
        self.assertIn(("close",), calls)


class BuildCalendarRowsTests(unittest.TestCase):
    def test_projects_weekdays_to_end_date_and_applies_exchange_closures(self):
        rows = build_calendar_rows(
            {date(2026, 1, 5)},
            date(2026, 1, 5),
            date(2026, 1, 7),
            official_closures={date(2026, 1, 6): "测试节日"},
        )

        self.assertEqual(
            [(row["date"], row["is_open"], row["holiday_name"]) for row in rows],
            [
                (date(2026, 1, 5), 1, ""),
                (date(2026, 1, 6), 0, "测试节日"),
                (date(2026, 1, 7), 1, ""),
            ],
        )
        self.assertEqual(rows[0]["source"], "akshare")
        self.assertEqual(rows[1]["source"], "official_override")
        self.assertEqual(rows[2]["source"], "weekday_projection")

    def test_weekend_is_closed_even_if_it_is_an_official_makeup_workday(self):
        rows = build_calendar_rows(
            {date(2026, 1, 5)},
            date(2026, 1, 10),
            date(2026, 1, 10),
            official_closures={},
        )

        self.assertEqual(rows[0]["is_open"], 0)
        self.assertEqual(rows[0]["reason"], "weekend")

    def test_rejects_empty_source_dates(self):
        with self.assertRaises(CalendarSyncError):
            build_calendar_rows(set(), date(2026, 1, 1), date(2026, 1, 2))

    def test_rejects_projection_beyond_supported_official_calendar(self):
        with self.assertRaises(CalendarSyncError):
            build_calendar_rows(
                {date(2026, 1, 5)},
                date(2026, 1, 5),
                date(2027, 1, 4),
            )

    def test_rejects_dates_before_source_coverage(self):
        with self.assertRaises(CalendarSyncError):
            build_calendar_rows(
                {date(1990, 12, 20)},
                date(1990, 12, 19),
                date(1990, 12, 20),
            )

    def test_uncovered_date_is_unknown_instead_of_guessed(self):
        class Calendar:
            def __getitem__(self, day):
                raise AssertionError("uncovered day must be checked first")

            def __contains__(self, day):
                return False

        with patch(
            "stocks.trading_calendar.get_published_calendar", return_value=Calendar()
        ):
            with self.assertRaises(CalendarSyncError):
                is_trading_day(date(2026, 1, 5))

    def test_clickhouse_failure_is_cached_briefly(self):
        pool_module = ModuleType("db.db_pool")
        calls = {"get_conn": 0}

        def get_conn():
            calls["get_conn"] += 1
            return object()

        pool_module.get_conn = get_conn
        pool_module.put_conn = lambda conn: None
        db_module = ModuleType("db")
        _clear_calendar_cache()
        try:
            with patch.dict(sys.modules, {"db": db_module, "db.db_pool": pool_module}):
                with patch("stocks.trading_calendar._load_published_calendar", side_effect=OSError("offline")):
                    for _ in range(2):
                        with self.assertRaises(CalendarSyncError):
                            get_published_calendar()
                self.assertEqual(calls["get_conn"], 1)
        finally:
            _clear_calendar_cache()


class PublishCalendarSnapshotTests(unittest.TestCase):
    def test_large_snapshot_is_inserted_in_batches_before_publication(self):
        calls = []
        start = date(1990, 12, 19)
        end = date(2026, 12, 31)
        rows = []
        current = start
        while current <= end:
            rows.append({"date": current, "is_open": int(current.weekday() < 5)})
            current += timedelta(days=1)

        class Conn:
            def execute(self, sql, data=None):
                calls.append((sql, data))
                if sql.startswith("SELECT count(), uniqExact(date)"):
                    inserted = [row for query, batch in calls if query.startswith("INSERT INTO cn_trade_calendar") for row in batch]
                    dates = [row[2] for row in inserted]
                    return [(len(dates), len(set(dates)), min(dates), max(dates))]
                return []

        snapshot_id = publish_calendar_snapshot(Conn(), rows, "CN_A")
        detail_inserts = [data for sql, data in calls if sql.startswith("INSERT INTO cn_trade_calendar ")]
        verification_index = next(i for i, (sql, _) in enumerate(calls) if sql.startswith("SELECT count(), uniqExact(date)"))
        snapshot_insert_index = next(i for i, (sql, _) in enumerate(calls) if "INSERT INTO cn_trade_calendar_snapshots" in sql)

        self.assertTrue(snapshot_id)
        self.assertGreater(len(detail_inserts), 1)
        self.assertTrue(all(len(batch) <= 1000 for batch in detail_inserts))
        self.assertEqual(sum("INSERT INTO cn_trade_calendar_snapshots" in sql for sql, _ in calls), 1)
        self.assertLess(verification_index, snapshot_insert_index)

    def test_snapshot_is_published_only_after_rows_are_verified(self):
        calls = []

        class Conn:
            def execute(self, sql, rows=None):
                calls.append((sql, rows))
                if sql.startswith("SELECT count(), uniqExact(date)"):
                    return [(2, 2, date(2026, 1, 5), date(2026, 1, 6))]
                return []

        rows = [
            {"date": date(2026, 1, 5), "is_open": 1},
            {"date": date(2026, 1, 6), "is_open": 0},
        ]
        snapshot_id = publish_calendar_snapshot(Conn(), rows, "CN_A")

        self.assertTrue(snapshot_id)
        self.assertIn("INSERT INTO cn_trade_calendar", calls[0][0])
        # 先登记快照元数据，再清理旧快照行（当前表只保留最新一份）
        self.assertTrue(any("INSERT INTO cn_trade_calendar_snapshots" in sql for sql, _ in calls))
        self.assertIn("ALTER TABLE cn_trade_calendar DELETE", calls[-1][0])

    def test_snapshot_is_not_published_when_row_validation_fails(self):
        calls = []

        class Conn:
            def execute(self, sql, rows=None):
                calls.append(sql)
                if sql.startswith("SELECT count(), uniqExact(date)"):
                    return [(1, 1, date(2026, 1, 5), date(2026, 1, 5))]
                return []

        rows = [
            {"date": date(2026, 1, 5), "is_open": 1},
            {"date": date(2026, 1, 6), "is_open": 0},
        ]
        with self.assertRaises(CalendarSyncError):
            publish_calendar_snapshot(Conn(), rows, "CN_A")

        self.assertFalse(any("INSERT INTO cn_trade_calendar_snapshots" in sql for sql in calls))


class CalendarStatusTests(unittest.TestCase):
    def test_calendar_error_summary_drops_clickhouse_stack_trace(self):
        message = calendar_error_message("Code: 60.\nDB::Exception: Unknown table\nStack trace:\n...")
        self.assertEqual(message, "Code: 60. DB::Exception: Unknown table")

    def test_snapshot_info_exposes_coverage_and_counts(self):
        class Conn:
            def execute(self, sql, params):
                return [(
                    "snapshot-1",
                    date(1990, 12, 19),
                    date(2026, 12, 31),
                    13150,
                    9050,
                    "akshare+official+projection",
                    datetime(2026, 10, 3, 6, 0),
                )]

        info = get_calendar_snapshot_info(Conn())
        # expiry 含 days_remaining（随当天变化），单独断言，其余字段精确比对
        expiry = info.pop("expiry")
        self.assertEqual(
            info,
            {
                "snapshot_id": "snapshot-1",
                "coverage_start": "1990-12-19",
                "coverage_end": "2026-12-31",
                "row_count": 13150,
                "open_day_count": 9050,
                "source": "akshare+official+projection",
                "published_at": "2026-10-03T06:00:00",
            },
        )
        # expiry 以已发布快照的 coverage_end 为准（此处为 2026-12-31）
        self.assertEqual(expiry["coverage_end"], "2026-12-31")
        self.assertIn(expiry["state"], ("ok", "expiring_soon", "expired"))
        self.assertIn("days_remaining", expiry)

    def test_task_status_distinguishes_queue_run_success_and_failure(self):
        base = {"id": "task-1", "started": None, "stopped": None, "success": False, "result": None}
        self.assertEqual(serialize_calendar_task(SimpleNamespace(**base))["status"], "queued")
        self.assertEqual(
            serialize_calendar_task(SimpleNamespace(**{**base, "started": datetime(2026, 10, 3)}))["status"],
            "running",
        )
        self.assertEqual(
            serialize_calendar_task(SimpleNamespace(**{
                **base,
                "started": datetime(2026, 10, 3),
                "stopped": datetime(2026, 10, 3),
                "success": True,
                "result": "snapshot-1",
            })),
            {
                "id": "task-1",
                "status": "success",
                "started": "2026-10-03T00:00:00",
                "stopped": "2026-10-03T00:00:00",
                "result": "snapshot-1",
            },
        )


class ReferenceDateTests(unittest.TestCase):
    """resolve_reference_date / latest_trading_day：数据「本应更新到」的最近交易日。

    这是热力图健康度判定与增量任务生成共用的基准日，两处必须同口径。
    """

    # 一段含国庆假期的开市日：9/28~9/30 开市，10/1~10/7 休市，10/8 复市
    OPEN = [
        date(2026, 9, 28),
        date(2026, 9, 29),
        date(2026, 9, 30),
        date(2026, 10, 8),
        date(2026, 10, 9),
    ]

    def test_before_update_time_uses_prior_open_day(self):
        # 复市当日 10:00 未过 16:30 → 当日数据未落库，基准日回退到上一交易日
        self.assertEqual(
            resolve_reference_date(datetime(2026, 10, 8, 10, 0), self.OPEN, True),
            date(2026, 9, 30),
        )

    def test_after_update_time_uses_today(self):
        self.assertEqual(
            resolve_reference_date(datetime(2026, 10, 8, 17, 0), self.OPEN, True),
            date(2026, 10, 8),
        )

    def test_holiday_falls_back_to_last_open_day(self):
        # 2026-10-05（周一）是国庆休市，基准日应回退到 9/30
        self.assertEqual(
            resolve_reference_date(datetime(2026, 10, 5, 20, 0), self.OPEN, True),
            date(2026, 9, 30),
        )

    def test_weekday_fallback_without_calendar(self):
        # 无日历时 2026-10-05 10:00 → 回退到最近工作日 10/2（周五）
        self.assertEqual(
            resolve_reference_date(datetime(2026, 10, 5, 10, 0), None, False),
            date(2026, 10, 2),
        )

    def test_latest_trading_day_reads_published_calendar(self):
        calendar = {day: True for day in self.OPEN}
        with patch("stocks.trading_calendar.get_published_calendar", return_value=calendar):
            self.assertEqual(
                latest_trading_day(datetime(2026, 10, 5, 20, 0)),
                date(2026, 9, 30),
            )

    def test_latest_trading_day_is_stable_across_holiday_days(self):
        # 假期里连续几天调用都应得到同一个交易日，增量任务的 end_date 才不会逐日漂移
        calendar = {day: True for day in self.OPEN}
        with patch("stocks.trading_calendar.get_published_calendar", return_value=calendar):
            refs = {
                latest_trading_day(datetime(2026, 10, day, 20, 0))
                for day in (1, 2, 5, 6, 7)
            }
        self.assertEqual(refs, {date(2026, 9, 30)})

    def test_latest_trading_day_excludes_projected_days(self):
        # 投影区日期（数据源未覆盖、仅按工作日推算）不可判定，不能当作最近交易日；
        # 应回退到最后一个「数据源覆盖」的开市日。
        calendar = {
            date(2026, 9, 30): True,    # 数据源覆盖的开市日
            date(2026, 12, 31): True,   # 投影区开市日
        }
        with patch("stocks.trading_calendar.get_published_calendar", return_value=calendar), \
             patch.dict("stocks.trading_calendar._calendar_projection_cache",
                        {"CN_A": {date(2026, 12, 31)}}):
            self.assertEqual(
                latest_trading_day(datetime(2027, 1, 5, 20, 0)),
                date(2026, 9, 30),
            )

    def test_latest_trading_day_degrades_when_only_projected_open_days(self):
        # 开市日全落在投影区 → 无可用基准日，降级为最近工作日
        calendar = {date(2026, 12, 31): True}
        with patch("stocks.trading_calendar.get_published_calendar", return_value=calendar), \
             patch.dict("stocks.trading_calendar._calendar_projection_cache",
                        {"CN_A": {date(2026, 12, 31)}}):
            # 2027-01-05 为周二，20:00 已过更新时间 → 降级取当日工作日
            self.assertEqual(
                latest_trading_day(datetime(2027, 1, 5, 20, 0)),
                date(2027, 1, 5),
            )

    def test_latest_trading_day_degrades_to_weekday_when_calendar_unavailable(self):
        with patch(
            "stocks.trading_calendar.get_published_calendar",
            side_effect=CalendarSyncError("clickhouse down"),
        ):
            self.assertEqual(
                latest_trading_day(datetime(2026, 10, 5, 10, 0)),
                date(2026, 10, 2),
            )

    def test_data_update_time_is_1630(self):
        self.assertEqual(DATA_UPDATE_TIME.hour, 16)
        self.assertEqual(DATA_UPDATE_TIME.minute, 30)

    def test_get_projected_days_returns_copy_of_cache(self):
        # 投影区集合供自动发布/数据巡检排除「不可判定」的投影日；
        # 必须返回副本，避免调用方误改缓存。
        with patch.dict("stocks.trading_calendar._calendar_projection_cache",
                        {"CN_A": {date(2026, 12, 31)}}):
            days = get_projected_days()
            self.assertEqual(days, {date(2026, 12, 31)})
            days.add(date(2027, 1, 1))
            self.assertEqual(get_projected_days(), {date(2026, 12, 31)})


if __name__ == "__main__":
    unittest.main()
