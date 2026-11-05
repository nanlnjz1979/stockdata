"""指数日线：行映射、增量区间计算、待装载 CSV 写入与下载任务。

用 unittest.TestCase（非 Django TestCase），因为全部通过 FakeConn / 临时目录
断言 SQL、行与文件，不触碰真实数据库；django.setup() 仅为支持单独运行本文件。
"""
import os
import tempfile
import unittest
from datetime import date, datetime, timedelta
from unittest.mock import patch

import pandas as pd
from django.conf import settings
from rest_framework.test import APIRequestFactory

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "stockserver.settings")

import django
django.setup()

from stocks.tasks.index_daily import (
    INDEX_DAILY_COLUMNS,
    bars_after,
    incremental_ranges,
    index_daily_rows,
    insert_index_daily,
    parse_index_catalog,
    write_index_daily_csv,
    IndexDownloadTask,
    IndexUpdateTask,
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

    def test_incremental_range_includes_today_when_last_date_is_previous_day(self):
        """库里最新是前一交易日时，今天的数据要照常抓。

        旧写法按 ``start_date >= today`` 跳过，把「起点当天正是要抓的那天」
        也当成无增量，于是指数日线永远停在上一交易日（2026-11-03 实测：
        库里到 11-02 之后，再也没有为 11-03 生成过任务）。
        """
        catalog = [{"code": "000300", "symbol": "sh000300", "name": "沪深300"}]
        last_dates = {"000300": datetime(2026, 9, 27)}

        ranges = incremental_ranges(catalog, last_dates, "20260928")

        self.assertEqual(
            [(item["code"], item["start_date"]) for item in ranges],
            [("000300", "20260928")],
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
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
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
            ok = task.run(fetch=lambda symbol: frame if symbol == "sh000300" else None)
            self.assertTrue(ok)

            path = os.path.join(root, 'data', 'index_daily_append', '000300.csv')
            with open(path, encoding='utf-8') as f:
                lines = f.read().splitlines()
            self.assertEqual(lines[0], ','.join(INDEX_DAILY_COLUMNS))
            self.assertEqual(lines[1].split(',')[0], '000300')
            self.assertEqual(lines[1].split(',')[1], '沪深300')
            self.assertEqual(lines[1].split(',')[2], '2026-09-28')

    def test_run_without_new_bars_writes_nothing(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            task = IndexDownloadTask()
            task.params_str = '{"code":"000300","symbol":"sh000300","start_date":"20261001"}'
            ok = task.run(fetch=lambda symbol: pd.DataFrame(
                [{"date": date(2026, 9, 1), "close": 1}]))
            self.assertTrue(ok)
            csv_path = os.path.join(root, 'data', 'index_daily_append', '000300.csv')
            self.assertFalse(os.path.exists(csv_path))


class WriteIndexDailyCsvTests(unittest.TestCase):
    """待装载 CSV 写入：按 code 分文件、同日覆盖、按日期排序。"""

    def test_writes_header_and_rows_grouped_by_code(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            rows = [
                ("000300", "沪深300", datetime(2026, 9, 28), 1.0, 2.0, 3.0, 0.5, 10),
                ("000905", "中证500", datetime(2026, 9, 28), 4.0, 5.0, 6.0, 3.5, 20),
            ]
            written = write_index_daily_csv(rows)
            self.assertEqual(written, 2)

            for code, name in (("000300", "沪深300"), ("000905", "中证500")):
                path = os.path.join(root, 'data', 'index_daily_append', f'{code}.csv')
                with open(path, encoding='utf-8') as f:
                    lines = f.read().splitlines()
                self.assertEqual(lines[0], ','.join(INDEX_DAILY_COLUMNS))
                values = lines[1].split(',')
                self.assertEqual(values[0], code)
                self.assertEqual(values[2], '2026-09-28')

    def test_same_date_is_overwritten_not_duplicated(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            first = [("000300", "沪深300", datetime(2026, 9, 28), 1.0, 2.0, 3.0, 0.5, 10)]
            second = [("000300", "沪深300", datetime(2026, 9, 28), 9.0, 9.0, 9.0, 9.0, 99)]
            self.assertEqual(write_index_daily_csv(first), 1)
            self.assertEqual(write_index_daily_csv(second), 1)

            path = os.path.join(root, 'data', 'index_daily_append', '000300.csv')
            with open(path, encoding='utf-8') as f:
                lines = f.read().splitlines()
            self.assertEqual(len(lines), 2)
            self.assertEqual(lines[1].split(',')[3], '9.0')

    def test_rows_are_sorted_by_date(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            rows = [
                ("000300", "沪深300", datetime(2026, 9, 28), 1, 1, 1, 1, 1),
                ("000300", "沪深300", datetime(2026, 9, 26), 2, 2, 2, 2, 2),
                ("000300", "沪深300", datetime(2026, 9, 27), 3, 3, 3, 3, 3),
            ]
            write_index_daily_csv(rows)
            path = os.path.join(root, 'data', 'index_daily_append', '000300.csv')
            with open(path, encoding='utf-8') as f:
                lines = f.read().splitlines()
            dates = [line.split(',')[2] for line in lines[1:]]
            self.assertEqual(dates, ['2026-09-26', '2026-09-27', '2026-09-28'])

    def test_empty_rows_write_nothing(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            self.assertEqual(write_index_daily_csv([]), 0)


class IndexFinalizeTests(unittest.TestCase):
    """finalize 在队列跑空后触发装载；目录缺失要先建好再交装载链路。"""

    def test_finalize_triggers_load(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch('views.restore_backup.trigger_load_after_download') as trigger:
            trigger.side_effect = lambda result, main, append, table, **kwargs: result.update(
                {'load_message': f'已自动启动装载（{table}）'}
            )
            message = IndexUpdateTask.finalize()
            trigger.assert_called_once()
            args = trigger.call_args.args
            self.assertEqual(args[1], 'data/index_daily')
            self.assertEqual(args[2], 'data/index_daily_append')
            self.assertEqual(args[3], 'index_daily')
            self.assertIn('装载', message)
            # 两个目录都要创建出来，装载链路才能解析
            self.assertTrue(os.path.isdir(os.path.join(root, 'data', 'index_daily')))
            self.assertTrue(os.path.isdir(os.path.join(root, 'data', 'index_daily_append')))

    def test_finalize_returns_default_message_when_none(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch('views.restore_backup.trigger_load_after_download') as trigger:
            trigger.side_effect = lambda result, main, append, table, **kwargs: None
            message = IndexUpdateTask.finalize()
            self.assertEqual(message, '已触发装载（index_daily）')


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
