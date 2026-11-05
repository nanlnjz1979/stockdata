"""CSV 最新交易日读取：尾部快路径的正确性与边界。

生成增量任务时每次都要扫全部单股 CSV（约 5600 个、1.3GB）。全量解析每个
文件要 7~17 秒，是「生成」按钮卡顿的主因。data/daily 的文件按日期升序
写入（装载合并与归档合并都会排序），所以尾部一行就是最新日期。

本测试锁定：尾部快路径与全量扫描结果一致；文件不升序时仍能给出正确最大值。
"""

import os
import tempfile
from pathlib import Path

from django.test import SimpleTestCase

from stocks.tasks.incremental_update import (
    _csv_last_date,
    _get_all_stocks_last_date_cvs,
)


HEADER = "code,date,open,close,high,low,volume,amount,turnover\n"


def _write(path, rows):
    with Path(path).open("w", encoding="utf-8-sig", newline="") as fh:
        fh.write(HEADER)
        for code, date in rows:
            fh.write(f"{code},{date},1,1,1,1,1,1,1\n")


class CsvTailDateTests(SimpleTestCase):
    def test_returns_last_date_for_ascending_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "000001.csv"
            _write(path, [("000001", "2026-01-02"), ("000001", "2026-01-03")])
            self.assertEqual(_csv_last_date(path), "2026-01-03")

    def test_matches_full_scan_when_file_is_not_sorted(self):
        """尾部不是最新时必须回退全量扫描，不能给出错的日期。"""
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "000001.csv"
            _write(path, [
                ("000001", "2026-01-03"),
                ("000001", "2026-01-01"),
                ("000001", "2026-01-02"),
            ])
            self.assertEqual(_csv_last_date(path), "2026-01-03")

    def test_handles_date_with_time_suffix(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "000001.csv"
            _write(path, [("000001", "2026-01-02 00:00:00")])
            self.assertEqual(_csv_last_date(path), "2026-01-02 00:00:00")

    def test_empty_file_returns_none(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "000001.csv"
            path.write_text("", encoding="utf-8")
            self.assertIsNone(_csv_last_date(path))

    def test_header_only_returns_none(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "000001.csv"
            path.write_text(HEADER, encoding="utf-8")
            self.assertIsNone(_csv_last_date(path))

    def test_file_without_date_column_returns_none(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "000001.csv"
            path.write_text("code,value\n000001,1\n", encoding="utf-8")
            self.assertIsNone(_csv_last_date(path))

    def test_trailing_blank_lines_are_ignored(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "000001.csv"
            with Path(path).open("w", encoding="utf-8-sig", newline="") as fh:
                fh.write(HEADER)
                fh.write("000001,2026-01-03,1,1,1,1,1,1,1\n")
                fh.write("\n\n")
            self.assertEqual(_csv_last_date(path), "2026-01-03")


class CsvScanTests(SimpleTestCase):
    def test_scan_reads_both_directories_and_takes_max(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            (base / "daily").mkdir()
            (base / "daily_append").mkdir()
            _write(base / "daily" / "000001.csv", [("000001", "2026-01-03")])
            _write(base / "daily_append" / "000001.csv", [("000001", "2026-01-06")])
            _write(base / "daily" / "000002.csv", [("000002", "2026-01-04")])

            import stocks.tasks.incremental_update as module

            original = module._CSV_DAILY_DIRS
            module._CSV_DAILY_DIRS = [
                str(base / "daily"),
                str(base / "daily_append"),
            ]
            try:
                result = _get_all_stocks_last_date_cvs()
            finally:
                module._CSV_DAILY_DIRS = original

            self.assertEqual(result["000001"].date().isoformat(), "2026-01-06")
            self.assertEqual(result["000002"].date().isoformat(), "2026-01-04")

    def test_non_code_files_are_ignored(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            (base / "daily").mkdir()
            (base / "daily_append").mkdir()
            _write(base / "daily" / "all.csv", [("000001", "2026-01-03")])
            _write(base / "daily" / "000001_backup_20260803.csv", [("000001", "2026-01-03")])
            _write(base / "daily" / "000002.csv", [("000002", "2026-01-04")])

            import stocks.tasks.incremental_update as module

            original = module._CSV_DAILY_DIRS
            module._CSV_DAILY_DIRS = [
                str(base / "daily"),
                str(base / "daily_append"),
            ]
            try:
                result = _get_all_stocks_last_date_cvs()
            finally:
                module._CSV_DAILY_DIRS = original

            self.assertEqual(set(result), {"000002"})
