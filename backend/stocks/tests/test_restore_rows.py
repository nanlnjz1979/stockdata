"""恢复用行规范化测试（views/restore_rows.py）。

这些函数把 CSV 的原始字段转成 ClickHouse 导入所需的形态。注意它们的返回值多为
**字符串**（由 ClickHouse HTTP 接口负责类型转换），函数本身只做「映射 + 校验 +
脏值回填」。转换或校验出错会静默写入脏数据，故边界值重点覆盖。
"""

import csv
import os
import shutil
import tempfile

from django.test import SimpleTestCase

from views.restore_rows import (
    _get_restore_schema,
    _get_restore_columns,
    _is_stock_restore_file,
    _normalize_daily_row,
    _rewrite_csv_with_header,
    _should_include_restore_csv,
)


class RestoreSchemaTests(SimpleTestCase):
    def test_returns_columns_and_date_column(self):
        columns, date_col = _get_restore_schema("stock_daily")
        self.assertIn("code", columns)
        self.assertIn("outstanding_share", columns)
        self.assertEqual(date_col, "date")

    def test_stock_daily_all_is_alias(self):
        self.assertEqual(_get_restore_schema("stock_daily_all"),
                         _get_restore_schema("stock_daily"))

    def test_fq_factor_schema(self):
        columns, date_col = _get_restore_schema("fq_factor")
        self.assertEqual(columns, "(code, date, hfq, qfq)")
        self.assertEqual(date_col, "date")

    def test_sw_index_schema_matches_new_14_column_table(self):
        # sw_index 已重建为 14 列（akshare 源）；导入列不含带默认值的 _version，
        # 故 schema 为 13 列，与采集器 INSERT_COLUMNS 一致。
        columns, date_col = _get_restore_schema("sw_index")
        self.assertEqual(date_col, "date")
        for name in ("IndustryCode", "indexClose", "dividendYield", "turnoverRate"):
            self.assertIn(name, columns)
        # 旧 44 列字段不应再出现
        self.assertNotIn("lyrPe", columns)
        self.assertNotIn("middlePb", columns)
        self.assertNotIn("amountCongestion", columns)
        # _version 由表默认值生成，不进入导入列
        self.assertNotIn("_version", columns)
        self.assertEqual(columns.count(",") + 1, 13)

    def test_stock_index_uses_code_as_date_column(self):
        # stock_index 没有日期列，按 code 分区
        _, date_col = _get_restore_schema("stock_index")
        self.assertEqual(date_col, "code")

    def test_unknown_table_raises(self):
        with self.assertRaises(ValueError):
            _get_restore_schema("no_such_table")


class StockFileFilterTests(SimpleTestCase):
    def test_six_digit_numeric_is_stock_file(self):
        self.assertTrue(_is_stock_restore_file("600000.csv"))

    def test_si_suffix_is_stock_file(self):
        # 申万指数历史归档代码带 .SI 后缀
        self.assertTrue(_is_stock_restore_file("801010.SI.csv"))

    def test_non_stock_files_rejected(self):
        for name in ("all.csv", "abc.csv", "12345.csv", "1234567.csv"):
            with self.subTest(name=name):
                self.assertFalse(_is_stock_restore_file(name))

    def test_non_csv_rejected_by_include(self):
        self.assertFalse(_should_include_restore_csv("600000.txt", "stock_daily"))

    def test_all_csv_excluded(self):
        self.assertFalse(_should_include_restore_csv("all.csv", "stock_daily"))

    def test_stock_tables_apply_code_filter(self):
        for table in ("stock_daily", "stock_daily_all", "fq_factor", "stock_fin", "sw_index"):
            with self.subTest(table=table):
                self.assertTrue(_should_include_restore_csv("600000.csv", table))
                self.assertFalse(_should_include_restore_csv("junk.csv", table))

    def test_sw_index_per_index_files_accepted(self):
        # 申万按指数落盘：<6位代码>.csv
        for name in ("801010.csv", "850111.csv", "801811.csv"):
            with self.subTest(name=name):
                self.assertTrue(_should_include_restore_csv(name, "sw_index"))
        self.assertFalse(_should_include_restore_csv("all.csv", "sw_index"))

    def test_stock_index_accepts_any_csv(self):
        # stock_index 的文件名不是 6 位代码，故不套用代码过滤
        self.assertTrue(_should_include_restore_csv("junk.csv", "stock_index"))

    def test_unknown_table_rejects_everything(self):
        self.assertFalse(_should_include_restore_csv("600000.csv", "no_such_table"))


class DailyRowTests(SimpleTestCase):
    def _full_row(self, **overrides):
        row = {
            "code": "600000", "date": "2026-01-02",
            "open": "10.5", "close": "11.0", "high": "11.2", "low": "10.4",
            "volume": "1000", "amount": "10500.5", "turnover": "0.1",
            "outstanding_share": "1e9",
        }
        row.update(overrides)
        return row

    def test_maps_columns_verbatim(self):
        out = _normalize_daily_row(self._full_row(), "600000.csv")
        self.assertEqual(out["code"], "600000")
        self.assertEqual(out["open"], "10.5")
        self.assertEqual(out["volume"], "1000")

    def test_accepts_chinese_code_column(self):
        row = self._full_row()
        del row["code"]
        row["股票代码"] = "600000"
        self.assertEqual(_normalize_daily_row(row, "x.csv")["code"], "600000")

    def test_missing_outstanding_share_defaults_to_zero(self):
        row = self._full_row()
        del row["outstanding_share"]
        self.assertEqual(_normalize_daily_row(row, "x.csv")["outstanding_share"], "0")

    def test_whitespace_is_stripped(self):
        out = _normalize_daily_row(self._full_row(code=" 600000 ", open=" 10.5 "), "x.csv")
        self.assertEqual(out["code"], "600000")
        self.assertEqual(out["open"], "10.5")

    def test_missing_required_field_raises(self):
        row = self._full_row()
        del row["open"]
        with self.assertRaises(ValueError) as ctx:
            _normalize_daily_row(row, "600000.csv")
        self.assertIn("open", str(ctx.exception))

    def test_error_message_names_the_file(self):
        row = self._full_row(volume="")
        with self.assertRaises(ValueError) as ctx:
            _normalize_daily_row(row, "600001.csv")
        self.assertIn("600001.csv", str(ctx.exception))


class RewriteHeaderTests(SimpleTestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="rows-")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_rewrites_to_target_header(self):
        path = os.path.join(self.dir, "in.csv")
        with open(path, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(["证券代码", "证券名称"])
            w.writerow(["600000", "浦发银行"])

        def normalizer(row, filename):
            return {"code": row["证券代码"], "name": row["证券名称"]}

        out_path = _rewrite_csv_with_header(path, ["code", "name"], normalizer, "t")
        self.addCleanup(lambda: os.path.exists(out_path) and os.remove(out_path))

        with open(out_path, encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        self.assertEqual(rows[0]["code"], "600000")
        self.assertEqual(rows[0]["name"], "浦发银行")

    def test_source_file_is_not_modified(self):
        path = os.path.join(self.dir, "in.csv")
        with open(path, "w", newline="", encoding="utf-8") as fh:
            csv.writer(fh).writerow(["a"])
        before = open(path, encoding="utf-8").read()

        out_path = _rewrite_csv_with_header(path, ["code"], lambda r, f: {"code": "1"}, "t")
        self.addCleanup(lambda: os.path.exists(out_path) and os.remove(out_path))

        self.assertEqual(open(path, encoding="utf-8").read(), before)


class SwIndexLoadableTests(SimpleTestCase):
    """sw_index 于 2026-10-07 重新纳入可装载表（14 列、按指数落盘）。"""

    def test_sw_index_is_loadable(self):
        from views.restore_backup import LOADABLE_TABLES

        self.assertIn("sw_index", LOADABLE_TABLES)


class RestoreColumnsTests(SimpleTestCase):
    """列清单单一真值源：`_get_restore_columns` 从 schema 派生，供合并链路复用。"""

    def test_stock_daily_columns(self):
        self.assertEqual(
            _get_restore_columns("stock_daily"),
            ["code", "date", "open", "close", "high", "low",
             "volume", "amount", "turnover", "outstanding_share"],
        )

    def test_stock_daily_all_is_alias(self):
        self.assertEqual(_get_restore_columns("stock_daily_all"),
                         _get_restore_columns("stock_daily"))

    def test_columns_are_schema_derived(self):
        # 解析结果必须与 schema 里的列名完全一致（顺序、去空格）
        for table in ("stock_daily", "fq_factor", "sw_index", "stock_index"):
            with self.subTest(table=table):
                schema, _ = _get_restore_schema(table)
                expected = [c.strip() for c in schema.strip().strip("()").split(",")]
                self.assertEqual(_get_restore_columns(table), expected)

    def test_merge_all_csv_header_matches_schema_columns(self):
        # 合并 all.csv 写出的表头应与 _get_restore_columns 同源
        from views.restore_backup import _merge_stock_csvs_to_all

        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "600000.csv")
            with open(path, "w", newline="", encoding="utf-8") as fh:
                writer = csv.writer(fh)
                writer.writerow(["code", "date", "open", "close", "high", "low",
                                 "volume", "amount", "turnover", "outstanding_share"])
                writer.writerow(["600000", "2026-01-02", "10", "11", "11.2",
                                 "10.4", "1000", "10500", "0.1", "1e9"])

            merged_path, *_ = _merge_stock_csvs_to_all(directory, table_name="stock_daily")
            with open(merged_path, newline="", encoding="utf-8") as fh:
                header = next(csv.reader(fh))

        self.assertEqual(header, _get_restore_columns("stock_daily"))
