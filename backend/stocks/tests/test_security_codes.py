"""共享 A 股代码边界的单元测试。"""

from django.test import SimpleTestCase

from stocks.security_codes import infer_a_share_market, is_a_share_code


class AShareCodeTests(SimpleTestCase):
    def test_accepts_current_a_share_prefixes(self):
        for code in (
            "600000", "688001", "000001", "002594", "300750", "301001",
            "302132", "920001",
        ):
            with self.subTest(code=code):
                self.assertTrue(is_a_share_code(code))

    def test_accepts_legacy_beijing_prefixes(self):
        for code in ("430047", "830799", "873001", "878001"):
            with self.subTest(code=code):
                self.assertTrue(is_a_share_code(code, "BJ"))

    def test_rejects_bonds_b_shares_and_indexes(self):
        for code in (
            "010001", "019018", "110075", "111001", "112001", "113001",
            "115001", "127001", "128001", "200003", "900901", "801010",
        ):
            with self.subTest(code=code):
                self.assertFalse(is_a_share_code(code))

    def test_market_must_match_prefix(self):
        self.assertTrue(is_a_share_code("600000", "SH"))
        self.assertFalse(is_a_share_code("600000", "SZ"))
        self.assertFalse(is_a_share_code("000001", "SH"))
        self.assertEqual(infer_a_share_market("920001"), "BJ")

    def test_rejects_non_six_digit_values(self):
        for code in (None, "", "60001", "6000000", "60000A"):
            with self.subTest(code=code):
                self.assertFalse(is_a_share_code(code))
