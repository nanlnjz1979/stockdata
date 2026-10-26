"""日期解析的唯一实现（stocks/dates.py）。

接口同时接受 YYYYMMDD（脚本/QWeSDK 口径）与 YYYY-MM-DD（前端日期控件口径）。
曾经只认前者，「分析 → 个股详情」默认查询因此必返回 400；也曾经有四个模块
各写一份实现、只有一份认紧凑格式。
"""

from datetime import date, datetime

from django.test import SimpleTestCase

from stocks.dates import parse_date_param, to_date


class ParseDateParamTests(SimpleTestCase):
    def test_compact_format(self):
        self.assertEqual(parse_date_param("20260105"), date(2026, 1, 5))

    def test_dashed_format(self):
        self.assertEqual(parse_date_param("2026-01-05"), date(2026, 1, 5))

    def test_whitespace_is_tolerated(self):
        self.assertEqual(parse_date_param(" 2026-01-05 "), date(2026, 1, 5))

    def test_invalid_format_raises(self):
        with self.assertRaises(ValueError):
            parse_date_param("2026/01/05")

    def test_empty_raises(self):
        with self.assertRaises(ValueError):
            parse_date_param("")


class ToDateTests(SimpleTestCase):
    """宽松版：清洗外部数据用，解析不了返回 None 而不是抛错。"""

    def test_accepts_datetime_and_date(self):
        self.assertEqual(to_date(datetime(2026, 1, 5, 15, 30)), date(2026, 1, 5))
        self.assertEqual(to_date(date(2026, 1, 5)), date(2026, 1, 5))

    def test_strips_time_part(self):
        self.assertEqual(to_date("2026-01-05 00:00:00"), date(2026, 1, 5))
        self.assertEqual(to_date("2026-01-05T00:00:00"), date(2026, 1, 5))

    def test_compact_string(self):
        self.assertEqual(to_date("20260105"), date(2026, 1, 5))

    def test_unparseable_returns_none(self):
        self.assertIsNone(to_date("2026/01/05"))
        self.assertIsNone(to_date(""))
        self.assertIsNone(to_date(None))
