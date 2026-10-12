"""指数日线：行映射、增量区间计算、分批写入与下载任务。

用 unittest.TestCase（非 Django TestCase），因为全部通过 FakeConn 断言 SQL 与行，
不触碰真实数据库；django.setup() 仅为支持单独运行本文件。
"""
import os
import unittest
from datetime import date, datetime, timedelta
from unittest.mock import patch

import pandas as pd
from rest_framework.test import APIRequestFactory

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "stockserver.settings")

import django
django.setup()

from stocks.tasks.index_daily import (
    bars_after,
    incremental_ranges,
    index_daily_rows,
    insert_index_daily,
    parse_index_catalog,
    IndexDownloadTask,
)
from stocks.data import index_daily as index_daily_view


class IndexDailyRowTests(unittest.TestCase):
    def test_maps_sina_bar_with_six_digit_code(self):
        frame = pd.DataFrame([{
            "date": date(2026, 9, 28),
            "open": 4423.816,
            "high": 4423.816,
            "low": 4323.569,
            "close": 4340.755,
            "volume": 17127737300,
        }])
        rows = index_daily_rows("000300", "沪深300", frame)
        self.assertEqual(len(rows), 1)
        code, name, day, open_, close, high, low, volume = rows[0]
        self.assertEqual(code, "000300")
        self.assertEqual(name, "沪深300")
        self.assertEqual(day.strftime("%Y-%m-%d"), "2026-09-28")
        self.assertEqual(close, 4340.755)
        self.assertEqual(volume, 17127737300)

    def test_catalog_strips_market_prefix(self):
        frame = pd.DataFrame([
            {"代码": "sh000300", "名称": "沪深300"},
            {"代码": "sz399001", "名称": "深证成指"},
            {"代码": "bj000001", "名称": "忽略"},
        ])
        self.assertEqual(parse_index_catalog(frame), [
            {"code": "000300", "symbol": "sh000300", "name": "沪深300"},
            {"code": "399001", "symbol": "sz399001", "name": "深证成指"},
        ])

    def test_incremental_keeps_only_bars_after_last_date(self):
        frame = pd.DataFrame([
            {"date": date(2026, 9, 26), "close": 1},
            {"date": date(2026, 9, 28), "close": 2},
        ])
        kept = bars_after(frame, "20260927")
        self.assertEqual(list(kept["close"]), [2])

    def test_incremental_ranges_skip_current_day_and_add_new_code(self):
        catalog = [
            {"code": "000300", "symbol": "sh000300", "name": "沪深300"},
            {"code": "399006", "symbol": "sz399006", "name": "创业板指"},
            {"code": "000001", "symbol": "sh000001", "name": "上证指数"},
        ]
        last_dates = {
            "000300": datetime(2026, 9, 26),
            "000001": datetime(2026, 9, 28),
        }
        ranges = incremental_ranges(catalog, last_dates, "20260928")
        self.assertEqual(
            [(item["code"], item["start_date"]) for item in ranges],
            [("000300", "20260927"), ("399006", None)],
        )


class InsertIndexDailyTests(unittest.TestCase):
    def test_empty_rows_do_not_touch_the_database(self):
        class Conn:
            def execute(self, sql, rows):
                raise AssertionError("empty insert")

        self.assertEqual(insert_index_daily(Conn(), []), 0)

    def test_insert_sends_rows_to_clickhouse(self):
        captured = {}

        class Conn:
            def execute(self, sql, rows):
                captured["sql"] = sql
                captured["rows"] = rows

        row = ("000300", "沪深300", datetime(2026, 9, 28), 1.0, 2.0, 3.0, 0.5, 10)
        self.assertEqual(insert_index_daily(Conn(), [row]), 1)
        self.assertIn("INSERT INTO index_daily", captured["sql"])
        self.assertNotIn("%s", captured["sql"])
        self.assertEqual(captured["rows"], [row])

    def test_long_history_is_split_below_the_partition_limit(self):
        calls = []

        class Conn:
            def execute(self, sql, rows):
                calls.append(rows)

        rows = []
        day = datetime(1990, 12, 19)
        while day <= datetime(2026, 9, 28):
            rows.append(("000001", "上证指数", day, 1.0, 1.0, 1.0, 1.0, 1))
            day += timedelta(days=1)
        saved = insert_index_daily(Conn(), rows)
        self.assertEqual(saved, len(rows))
        self.assertGreater(len(calls), 1)
        for batch in calls:
            months = {(row[2].year, row[2].month) for row in batch}
            self.assertLessEqual(len(months), 80)


class IndexDownloadTaskTests(unittest.TestCase):
    def test_run_writes_six_digit_code_from_the_download_symbol(self):
        captured = {}

        class Conn:
            def execute(self, sql, rows):
                captured["rows"] = rows

        frame = pd.DataFrame([{
            "date": date(2026, 9, 28),
            "open": 1,
            "high": 2,
            "low": 0.5,
            "close": 1.5,
            "volume": 100,
        }])
        task = IndexDownloadTask()
        task.params_str = '{"code":"000300","symbol":"sh000300","name":"沪深300"}'
        ok = task.run(conn=Conn(), fetch=lambda symbol: frame if symbol == "sh000300" else None)
        self.assertTrue(ok)
        self.assertEqual(captured["rows"][0][0], "000300")
        self.assertEqual(captured["rows"][0][1], "沪深300")


class IndexDailyDataViewSqlTests(unittest.TestCase):
    """明细视图 SQL 必须走 dict 参数化，不能把 code/日期 f-string 拼进语句。"""

    def _get(self, params):
        captured = {}

        class Conn:
            def execute(self, sql, params=None):
                captured["sql"] = sql
                captured["params"] = params
                return []

        factory = APIRequestFactory()
        with patch("db.db_pool.get_conn", return_value=Conn()), \
             patch("db.db_pool.put_conn"):
            response = index_daily_view.IndexDailyDataView.as_view()(
                factory.get("/api/stocks/index/daily", params)
            )
        return response, captured

    def test_sql_is_parameterized(self):
        response, captured = self._get({
            "code": "000300", "start_date": "20260101", "end_date": "20261231",
        })
        self.assertEqual(response.status_code, 200)
        self.assertIn("%(code)s", captured["sql"])
        self.assertIn("%(start_date)s", captured["sql"])
        # 参数值不得内联进 SQL 文本
        self.assertNotIn("000300", captured["sql"])
        self.assertNotIn("2026-01-01", captured["sql"])
        self.assertEqual(captured["params"]["code"], "000300")
        self.assertEqual(captured["params"]["start_date"], "2026-01-01")
        self.assertEqual(captured["params"]["end_date"], "2026-12-31 23:59:59")

    def test_invalid_code_rejected_before_query(self):
        response, captured = self._get({"code": "abc"})
        self.assertEqual(response.status_code, 400)
        self.assertNotIn("sql", captured)


if __name__ == "__main__":
    unittest.main()
