"""退市清单采集的辅助逻辑测试（不联网）。"""

from django.test import SimpleTestCase

from stocks.delisted_sources import (
    _infer_market,
    _is_a_share,
    _parse_date,
    _sina_symbol,
)


class MarketInferenceTests(SimpleTestCase):
    def test_shanghai(self):
        self.assertEqual(_infer_market("600001"), "sh")
        self.assertEqual(_infer_market("688001"), "sh")

    def test_shenzhen(self):
        self.assertEqual(_infer_market("000001"), "sz")
        self.assertEqual(_infer_market("300001"), "sz")

    def test_beijing(self):
        # 北交所 2024 年从 83/87 切换到 920 开头，两段都要认
        self.assertEqual(_infer_market("920305"), "bj")
        self.assertEqual(_infer_market("830799"), "bj")
        self.assertEqual(_infer_market("873001"), "bj")

    def test_unknown(self):
        self.assertEqual(_infer_market("12345"), "")
        self.assertEqual(_infer_market(""), "")
        self.assertEqual(_infer_market("abcdef"), "")


class AShareFilterTests(SimpleTestCase):
    def test_shanghai_only_6_prefix(self):
        self.assertTrue(_is_a_share("600001", "sh"))
        self.assertFalse(_is_a_share("000001", "sh"))
        self.assertFalse(_is_a_share("920305", "sh"))

    def test_shenzhen_excludes_b_shares(self):
        self.assertTrue(_is_a_share("000004", "sz"))
        self.assertTrue(_is_a_share("300495", "sz"))
        # 200xxx 是 B 股，不在 A 股口径内
        self.assertFalse(_is_a_share("200003", "sz"))

    def test_beijing_accepts_920(self):
        self.assertTrue(_is_a_share("920305", "bj"))
        self.assertTrue(_is_a_share("830799", "bj"))
        self.assertFalse(_is_a_share("600001", "bj"))

    def test_invalid_code(self):
        self.assertFalse(_is_a_share("-", "sh"))
        self.assertFalse(_is_a_share("60001", "sh"))


class SinaSymbolTests(SimpleTestCase):
    def test_prefixes(self):
        self.assertEqual(_sina_symbol("600001", "sh"), "sh600001")
        self.assertEqual(_sina_symbol("000001", "sz"), "sz000001")
        self.assertEqual(_sina_symbol("920305", "bj"), "bj920305")

    def test_unknown_market_has_no_prefix(self):
        self.assertEqual(_sina_symbol("123456", ""), "123456")


class ParseDateTests(SimpleTestCase):
    def test_compact_format(self):
        self.assertEqual(_parse_date("20091229"), "2009-12-29")

    def test_dashed_format(self):
        self.assertEqual(_parse_date("2009-12-29"), "2009-12-29")

    def test_invalid(self):
        self.assertIsNone(_parse_date(""))
        self.assertIsNone(_parse_date(None))
        self.assertIsNone(_parse_date("200912"))
        self.assertIsNone(_parse_date("abcdefgh"))
