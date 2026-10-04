#!/usr/bin/env python3
import sys
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from types import ModuleType
from unittest.mock import patch
BACKEND = Path(__file__).parent
sys.path.insert(0, str(BACKEND))
sys.path.insert(0, str(BACKEND.parent))

from stocks.trading_calendar import (
    CalendarSyncError,
    build_calendar_rows,
    calendar_error_message,
    get_published_calendar,
    get_calendar_snapshot_info,
    is_trading_day,
    publish_calendar_snapshot,
    serialize_calendar_task,
    _clear_calendar_cache,
)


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
        self.assertIn("INSERT INTO cn_trade_calendar_snapshots", calls[-1][0])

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


if __name__ == "__main__":
    unittest.main()
