"""StockData CSV 读取测试（stocks/data/stock_csv.py）。

按股票代码读取本地 CSV 并按时间范围筛选。要点：缓存按文件 mtime 失效、
代码前缀标准化、越界/空文件/缺列等异常输入不应抛异常。
"""

import os
import shutil
import tempfile

import pandas as pd
from django.test import SimpleTestCase

from stocks.data.stock_csv import StockData

COLUMNS = ["code", "date", "open", "close", "high", "low", "volume",
           "amount", "turnover"]


class StockDataTestCase(SimpleTestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="stockdata-")
        StockData.set_data_dir(self.dir)

    def tearDown(self):
        StockData.set_data_dir(None)
        StockData._stock_dfs.clear()
        StockData._stock_mtimes.clear()
        StockData._stock_sizes.clear()
        StockData._stock_cache_bytes = 0
        shutil.rmtree(self.dir, ignore_errors=True)

    def write_csv(self, code, rows, columns=COLUMNS):
        """rows: [(date, open, close, high, low, volume, amount, turnover)]"""
        path = os.path.join(self.dir, f"{code}.csv")
        data = []
        for r in rows:
            data.append({
                "code": code, "date": r[0], "open": r[1], "close": r[2],
                "high": r[3], "low": r[4], "volume": r[5], "amount": r[6],
                "turnover": r[7],
            })
        pd.DataFrame(data, columns=columns).to_csv(path, index=False)
        return path

    def sample(self, code="600000"):
        return [
            ("2026-01-02", 10.0, 10.5, 10.6, 9.9, 1000, 10500.0, 0.1),
            ("2026-01-05", 10.5, 11.0, 11.2, 10.4, 1200, 13200.0, 0.12),
            ("2026-01-06", 11.0, 10.8, 11.1, 10.7, 900, 9720.0, 0.09),
        ]


class BasicReadTests(StockDataTestCase):
    def test_returns_rows_in_range(self):
        self.write_csv("600000", self.sample())
        df = StockData.GetData("600000", "2026-01-02", "2026-01-06", "不复权")
        self.assertEqual(len(df), 3)
        self.assertIn("date", df.columns)

    def test_filters_out_of_range(self):
        self.write_csv("600000", self.sample())
        df = StockData.GetData("600000", "2026-01-05", "2026-01-05", "不复权")
        self.assertEqual(len(df), 1)

    def test_missing_file_returns_empty_frame(self):
        df = StockData.GetData("999999", "2026-01-01", "2026-12-31", "不复权")
        self.assertTrue(df.empty)

    def test_range_with_no_rows_returns_empty(self):
        self.write_csv("600000", self.sample())
        df = StockData.GetData("600000", "2027-01-01", "2027-12-31", "不复权")
        self.assertTrue(df.empty)


class CodeNormalizationTests(StockDataTestCase):
    def test_market_prefix_is_stripped(self):
        self.write_csv("600000", self.sample())
        for code in ("sh600000", "SH600000", "Sh600000", " sh600000 "):
            with self.subTest(code=code):
                df = StockData.GetData(code, "2026-01-02", "2026-01-06", "不复权")
                self.assertEqual(len(df), 3)

    def test_suffix_form_is_not_stripped(self):
        """记录一个既有边界：standardize_stock_code 只认前缀，不认 '600000.SH'。

        传入后缀形式会得到 '600000.sh'，读不到对应 CSV，静默返回空表。
        GetData 的文档只承诺支持前缀形式，故此处固化现状——若将来要支持后缀，
        改 standardize_stock_code 后此测试会失败并提示更新。
        """
        self.write_csv("600000", self.sample())
        df = StockData.GetData("600000.SH", "2026-01-02", "2026-01-06", "不复权")
        self.assertTrue(df.empty)


class CachingTests(StockDataTestCase):
    def test_entry_limit_evicts_least_recently_used(self):
        old_entries = getattr(StockData, '_cache_max_entries', None)
        old_bytes = getattr(StockData, '_cache_max_bytes', None)
        StockData._cache_max_entries = 2
        StockData._cache_max_bytes = 1024 * 1024 * 1024
        self.addCleanup(setattr, StockData, '_cache_max_entries', old_entries)
        self.addCleanup(setattr, StockData, '_cache_max_bytes', old_bytes)

        for code in ('600000', '600001', '600002'):
            self.write_csv(code, self.sample(code=code))

        StockData.GetData('600000', '2026-01-02', '2026-01-06', '不复权')
        StockData.GetData('600001', '2026-01-02', '2026-01-06', '不复权')
        # 再次读取 600000，使它成为最近使用项；下一次写入应淘汰 600001。
        StockData.GetData('600000', '2026-01-02', '2026-01-06', '不复权')
        StockData.GetData('600002', '2026-01-02', '2026-01-06', '不复权')

        self.assertEqual(len(StockData._stock_dfs), 2)
        self.assertIn('600000', StockData._stock_dfs)
        self.assertNotIn('600001', StockData._stock_dfs)
        self.assertIn('600002', StockData._stock_dfs)

    def test_byte_limit_evicts_old_entries(self):
        old_entries = getattr(StockData, '_cache_max_entries', None)
        old_bytes = getattr(StockData, '_cache_max_bytes', None)
        old_size = getattr(StockData, '_stock_cache_bytes', None)
        self.addCleanup(setattr, StockData, '_cache_max_entries', old_entries)
        self.addCleanup(setattr, StockData, '_cache_max_bytes', old_bytes)
        self.addCleanup(setattr, StockData, '_stock_cache_bytes', old_size)

        StockData._cache_max_entries = 10
        StockData._cache_max_bytes = 1024 * 1024 * 1024
        self.write_csv('600000', self.sample('600000'))
        StockData.GetData('600000', '2026-01-02', '2026-01-06', '不复权')
        first_size = int(
            StockData._stock_dfs['600000'].memory_usage(index=True, deep=True).sum()
        )
        self.assertGreater(first_size, 0)
        StockData._cache_max_bytes = first_size + max(1, first_size // 2)

        self.write_csv('600001', self.sample('600001'))
        StockData.GetData('600001', '2026-01-02', '2026-01-06', '不复权')

        self.assertNotIn('600000', StockData._stock_dfs)
        self.assertIn('600001', StockData._stock_dfs)
        self.assertLessEqual(StockData._stock_cache_bytes, StockData._cache_max_bytes)

    def test_frame_over_budget_is_returned_but_not_cached(self):
        old_entries = getattr(StockData, '_cache_max_entries', None)
        old_bytes = getattr(StockData, '_cache_max_bytes', None)
        self.addCleanup(setattr, StockData, '_cache_max_entries', old_entries)
        self.addCleanup(setattr, StockData, '_cache_max_bytes', old_bytes)

        StockData._cache_max_entries = 10
        StockData._cache_max_bytes = 1
        self.write_csv('600000', self.sample())

        df = StockData.GetData('600000', '2026-01-02', '2026-01-06', '不复权')

        self.assertEqual(len(df), 3)
        self.assertNotIn('600000', StockData._stock_dfs)
        self.assertEqual(StockData._stock_cache_bytes, 0)

    def test_second_read_uses_cache(self):
        self.write_csv("600000", self.sample())
        StockData.GetData("600000", "2026-01-02", "2026-01-06", "不复权")
        self.assertIn("600000", StockData._stock_dfs)

    def test_modified_file_invalidates_cache(self):
        path = self.write_csv("600000", self.sample())
        StockData.GetData("600000", "2026-01-02", "2026-01-06", "不复权")

        # 追加一行并确保 mtime 变化
        rows = self.sample() + [("2026-01-07", 10.8, 11.5, 11.6, 10.7, 800,
                                 9200.0, 0.08)]
        self.write_csv("600000", rows)
        os.utime(path, (os.path.getmtime(path) + 10, os.path.getmtime(path) + 10))

        df = StockData.GetData("600000", "2026-01-02", "2026-01-07", "不复权")
        self.assertEqual(len(df), 4)

    def test_deleted_file_drops_cache_entry(self):
        path = self.write_csv("600000", self.sample())
        StockData.GetData("600000", "2026-01-02", "2026-01-06", "不复权")
        os.remove(path)
        df = StockData.GetData("600000", "2026-01-02", "2026-01-06", "不复权")
        self.assertTrue(df.empty)
        self.assertNotIn("600000", StockData._stock_dfs)

    def test_set_data_dir_change_clears_cache(self):
        self.write_csv("600000", self.sample())
        StockData.GetData("600000", "2026-01-02", "2026-01-06", "不复权")
        self.assertIn("600000", StockData._stock_dfs)

        other = tempfile.mkdtemp(prefix="stockdata2-")
        self.addCleanup(shutil.rmtree, other, ignore_errors=True)
        StockData.set_data_dir(other)
        self.assertEqual(StockData._stock_dfs, {})

    def test_returned_frame_is_a_copy(self):
        # 调用方修改返回值不应污染缓存
        self.write_csv("600000", self.sample())
        first = StockData.GetData("600000", "2026-01-02", "2026-01-06", "不复权")
        first.drop(first.index, inplace=True)
        second = StockData.GetData("600000", "2026-01-02", "2026-01-06", "不复权")
        self.assertEqual(len(second), 3)


class MalformedInputTests(StockDataTestCase):
    def test_empty_file_returns_empty(self):
        self.write_csv("600000", [])
        df = StockData.GetData("600000", "2026-01-01", "2026-12-31", "不复权")
        self.assertTrue(df.empty)

    def test_single_row_read(self):
        self.write_csv("600000", self.sample()[:1])
        df = StockData.GetData("600000", "2026-01-01", "2026-12-31", "不复权")
        self.assertEqual(len(df), 1)

    def test_unsorted_dates_are_sorted(self):
        rows = list(reversed(self.sample()))
        self.write_csv("600000", rows)
        df = StockData.GetData("600000", "2026-01-02", "2026-01-06", "不复权")
        self.assertEqual(list(df["date"]), sorted(df["date"]))


class ClassMethodShapeTests(StockDataTestCase):
    def test_get_data_is_callable_on_class(self):
        # 提供方文档与既有调用都按类方法使用
        self.assertTrue(callable(StockData.GetData))

    def test_init_keeps_data_dir_for_backcompat(self):
        obj = StockData(self.dir)
        self.assertEqual(obj._data_dir, self.dir)
