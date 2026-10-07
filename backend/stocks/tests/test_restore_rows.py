"""恢复用行规范化测试（views/restore_rows.py）。

这些函数把 CSV/akshare 的原始字段转成 ClickHouse 导入所需的形态。注意它们的
返回值多为**字符串**（由 ClickHouse HTTP 接口负责类型转换），函数本身只做
「映射 + 校验 + 脏值回填」。转换或校验出错会静默写入脏数据，故边界值重点覆盖。
"""

import csv
import os
import shutil
import tempfile

from django.test import SimpleTestCase

from views.restore_rows import (
    _coerce_sw_index_epoch_datetime_string,
    _get_restore_schema,
    _is_stock_restore_file,
    _normalize_daily_row,
    _normalize_float_string,
    _normalize_int_string,
    _normalize_sw_index_row,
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
        # 申万指数代码带 .SI 后缀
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


class FloatStringTests(SimpleTestCase):
    def _call(self, value, default="0"):
        return _normalize_float_string(value, "f", "x.csv", {}, default=default)

    def test_valid_value_passes_through_as_string(self):
        self.assertEqual(self._call("1.25"), "1.25")

    def test_scientific_notation_accepted(self):
        self.assertEqual(self._call("1e9"), "1e9")

    def test_negative_accepted(self):
        self.assertEqual(self._call("-3.5"), "-3.5")

    def test_blank_returns_default(self):
        self.assertEqual(self._call(""), "0")

    def test_none_returns_default(self):
        self.assertEqual(self._call(None), "0")

    def test_invalid_returns_default(self):
        self.assertEqual(self._call("abc"), "0")

    def test_custom_default_used(self):
        self.assertEqual(self._call("abc", default="-1"), "-1")


class IntStringTests(SimpleTestCase):
    def _call(self, value, default="0"):
        return _normalize_int_string(value, "f", "x.csv", {}, default=default)

    def test_valid_integer_passes_through(self):
        self.assertEqual(self._call("1000"), "1000")

    def test_large_volume_accepted(self):
        self.assertEqual(self._call("17127737300"), "17127737300")

    def test_float_string_rejected(self):
        # 整数字段收到 "1000.9" 视为脏值，回填默认值
        self.assertEqual(self._call("1000.9"), "0")

    def test_blank_returns_default(self):
        self.assertEqual(self._call(""), "0")

    def test_invalid_returns_default(self):
        self.assertEqual(self._call("xyz"), "0")


class EpochDatetimeTests(SimpleTestCase):
    def test_iso_string_in_totalmv_is_converted_to_epoch(self):
        # 历史脏数据：totalMv 被误写成 ISO 时间字符串
        out = _coerce_sw_index_epoch_datetime_string(
            "2026-01-02T00:00:00Z", "totalMv", "x.csv", {}
        )
        self.assertTrue(out.isdigit())
        self.assertNotIn("T", out)

    def test_other_fields_are_untouched(self):
        value = "2026-01-02T00:00:00Z"
        self.assertEqual(
            _coerce_sw_index_epoch_datetime_string(value, "lyrPe", "x.csv", {}), value
        )

    def test_non_iso_value_passes_through(self):
        self.assertEqual(
            _coerce_sw_index_epoch_datetime_string("123.45", "totalMv", "x.csv", {}), "123.45"
        )

    def test_blank_passes_through(self):
        self.assertEqual(
            _coerce_sw_index_epoch_datetime_string("", "totalMv", "x.csv", {}), ""
        )

    def test_malformed_iso_passes_through(self):
        value = "not-a-dateZ"
        self.assertEqual(
            _coerce_sw_index_epoch_datetime_string(value, "totalMv", "x.csv", {}), value
        )


class SwIndexRowTests(SimpleTestCase):
    def test_maps_and_validates(self):
        out = _normalize_sw_index_row(
            {"IndustryCode": "801010", "date": "2026-01-02", "lyrPe": "12.5"}, "x.csv"
        )
        self.assertEqual(out["IndustryCode"], "801010")
        self.assertEqual(out["lyrPe"], "12.5")

    def test_dirty_float_is_backfilled(self):
        out = _normalize_sw_index_row(
            {"IndustryCode": "801010", "date": "2026-01-02", "lyrPe": "garbage"}, "x.csv"
        )
        self.assertEqual(out["lyrPe"], "0")

    def test_lowercase_industry_code_accepted(self):
        out = _normalize_sw_index_row(
            {"industryCode": "801010", "date": "2026-01-02"}, "x.csv"
        )
        self.assertEqual(out["IndustryCode"], "801010")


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


class SwIndexLoadGuardTests(SimpleTestCase):
    """sw_index 已从可装载表白名单移除。

    该表 2026-10-06 重建为 14 列（akshare 源），旧 44 列 CSV 的导入路径会把新表
    写脏，故从 LOADABLE_TABLES 摘除；申万指数改由 sw_akshare_update 定时更新。
    """

    def test_sw_index_not_loadable(self):
        from views.restore_backup import LOADABLE_TABLES

        self.assertNotIn("sw_index", LOADABLE_TABLES)

    def test_start_load_pipeline_rejects_sw_index(self):
        from views import restore_backup

        with self.assertRaises(ValueError):
            restore_backup.start_load_pipeline("data/daily", "data/daily_append", "sw_index")
