"""申万行业接口的纯函数与写入测试（views/sw_industry_api.py）。

这些函数负责把 akshare 返回的原始字段（列名在不同版本间变化）归一化成统一
schema，并推断股票市场。归一化出错会静默写入脏数据，故边界值重点覆盖。
"""

from datetime import date

import pandas as pd
from django.test import SimpleTestCase

from views.sw_industry_api import (
    _fetch_sw_component_df,
    _infer_market,
    _insert_sw_industry_stocks,
    _normalize_sw_code,
    _normalize_sw_component_df,
)
from global_config.data_fetch import DataFetchError


class InferMarketTests(SimpleTestCase):
    def test_shanghai_prefixes(self):
        for code in ("600000", "601398", "603259", "605499", "688981", "689009"):
            with self.subTest(code=code):
                self.assertEqual(_infer_market(code)[1], "SH")

    def test_shenzhen_prefixes(self):
        for code in ("000001", "001979", "002594", "003816", "300750", "301029"):
            with self.subTest(code=code):
                self.assertEqual(_infer_market(code)[1], "SZ")

    def test_beijing_prefixes(self):
        for code in ("430047", "830799", "870508", "920001"):
            with self.subTest(code=code):
                self.assertEqual(_infer_market(code)[1], "BJ")

    def test_explicit_suffix_wins(self):
        self.assertEqual(_infer_market("600000.SH"), ("600000", "SH"))
        self.assertEqual(_infer_market("000001.sz"), ("000001", "SZ"))

    def test_unknown_prefix_has_empty_market(self):
        self.assertEqual(_infer_market("999999"), ("999999", ""))

    def test_handles_empty_and_whitespace(self):
        self.assertEqual(_infer_market(""), ("", ""))
        self.assertEqual(_infer_market(None), ("", ""))
        self.assertEqual(_infer_market("  600000  "), ("600000", "SH"))


class NormalizeSwCodeTests(SimpleTestCase):
    def test_strips_si_suffix(self):
        self.assertEqual(_normalize_sw_code("801010.SI"), "801010")
        self.assertEqual(_normalize_sw_code("801010.si"), "801010")

    def test_passes_through_plain_code(self):
        self.assertEqual(_normalize_sw_code("801010"), "801010")

    def test_handles_empty(self):
        self.assertEqual(_normalize_sw_code(None), "")
        self.assertEqual(_normalize_sw_code("  "), "")


class NormalizeComponentFrameTests(SimpleTestCase):
    def test_maps_standard_columns(self):
        df = pd.DataFrame([{
            "证券代码": "600000", "证券名称": "浦发银行",
            "最新权重": 1.5, "计入日期": "2024-01-02",
        }])
        out = _normalize_sw_component_df(df)
        self.assertEqual(out.iloc[0]["股票代码"], "600000")
        self.assertEqual(out.iloc[0]["股票简称"], "浦发银行")
        self.assertEqual(out.iloc[0]["纳入时间"], "2024-01-02")

    def test_maps_legacy_english_columns(self):
        # akshare 历史版本用的英文列名
        df = pd.DataFrame([{
            "stockcode": "600000", "stockname": "浦发银行",
            "newweight": "1.5", "beginningdate": "2024-01-02",
        }])
        out = _normalize_sw_component_df(df)
        self.assertEqual(out.iloc[0]["股票代码"], "600000")
        self.assertEqual(out.iloc[0]["纳入时间"], "2024-01-02")

    def test_missing_optional_columns_become_null(self):
        df = pd.DataFrame([{"证券代码": "600000", "证券名称": "浦发银行"}])
        out = _normalize_sw_component_df(df)
        self.assertTrue(pd.isna(out.iloc[0]["最新权重"]))
        self.assertTrue(pd.isna(out.iloc[0]["计入日期"]))
        self.assertEqual(out.iloc[0]["纳入时间"], "")   # 空日期渲染为空串

    def test_unparseable_weight_becomes_nan_not_crash(self):
        df = pd.DataFrame([{"证券代码": "1", "证券名称": "x", "最新权重": "not-a-number"}])
        out = _normalize_sw_component_df(df)
        self.assertTrue(pd.isna(out.iloc[0]["最新权重"]))

    def test_codes_are_stripped(self):
        df = pd.DataFrame([{"证券代码": " 600000 ", "证券名称": " 浦发银行 "}])
        out = _normalize_sw_component_df(df)
        self.assertEqual(out.iloc[0]["股票代码"], "600000")
        self.assertEqual(out.iloc[0]["股票简称"], "浦发银行")

    def test_empty_and_none_inputs(self):
        for value in (None, pd.DataFrame()):
            out = _normalize_sw_component_df(value)
            self.assertEqual(len(out), 0)
            self.assertIn("股票代码", out.columns)

    def test_non_dataframe_input_is_coerced(self):
        out = _normalize_sw_component_df([{"证券代码": "600000", "证券名称": "x"}])
        self.assertEqual(out.iloc[0]["股票代码"], "600000")

    def test_column_order_is_stable(self):
        df = pd.DataFrame([{"证券名称": "x", "证券代码": "1"}])
        out = _normalize_sw_component_df(df)
        self.assertEqual(list(out.columns)[:4],
                         ["证券代码", "证券名称", "最新权重", "计入日期"])


class FetchComponentTests(SimpleTestCase):
    def test_empty_code_raises_datafetch_error(self):
        with self.assertRaises(DataFetchError):
            _fetch_sw_component_df("")

    def test_akshare_failure_wrapped_as_datafetch_error(self):
        import sys, types
        from unittest.mock import patch
        fake = types.ModuleType("akshare")
        fake.index_component_sw = lambda symbol: (_ for _ in ()).throw(RuntimeError("net"))
        with patch.dict(sys.modules, {"akshare": fake}):
            with self.assertRaises(DataFetchError):
                _fetch_sw_component_df("801010")


class InsertIndustryStocksTests(SimpleTestCase):
    def _record(self, **kw):
        base = {
            "code": "600000", "market": "SH", "stock_name": "浦发银行",
            "sw_first_level": "银行", "sw_second_level": "银行", "sw_third_level": "股份制银行",
        }
        base.update(kw)
        return base

    def test_empty_records_do_not_touch_connection(self):
        class Conn:
            def execute(self, *a, **kw):
                raise AssertionError("不应执行 SQL")
        self.assertEqual(_insert_sw_industry_stocks(Conn(), []), 0)

    def test_inserts_in_column_order(self):
        captured = {}

        class Conn:
            def execute(self, sql, data):
                captured["sql"] = sql
                captured["data"] = data

        n = _insert_sw_industry_stocks(Conn(), [self._record()])
        self.assertEqual(n, 1)
        self.assertIn("INSERT INTO default.sw_industry_stocks", captured["sql"])
        self.assertNotIn("%s", captured["sql"])
        self.assertEqual(captured["data"][0],
                         ("600000", "SH", "浦发银行", "银行", "银行", "股份制银行"))

    def test_returns_row_count(self):
        class Conn:
            def execute(self, *a, **kw):
                return []
        records = [self._record(code=str(i)) for i in range(3)]
        self.assertEqual(_insert_sw_industry_stocks(Conn(), records), 3)
