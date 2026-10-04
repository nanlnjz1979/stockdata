"""完整性检查接口的输入校验与 SQL 参数化测试。

原先 stock_code 只做非空检查、且被直接拼进 SQL，形如
{"stock_code": "x' OR '1'='1"} 即可注入。现改为白名单校验 + 参数化查询。
"""

from unittest.mock import MagicMock

from django.test import SimpleTestCase

from views.integrity_views import DataIntegrityCheckView, FullIntegrityCheckView


class StockCodeValidationTests(SimpleTestCase):
    """代码格式白名单。"""

    def setUp(self):
        self.view = DataIntegrityCheckView()

    def _validate(self, raw):
        request = MagicMock()
        request.data = {"stock_code": raw}
        return self.view._validate_stock_code(request)

    def test_accepts_six_digit_code(self):
        self.assertEqual(self._validate("000001"), "000001")
        self.assertEqual(self._validate("600000"), "600000")

    def test_accepts_sw_index_code(self):
        self.assertEqual(self._validate("600000.SI"), "600000.SI")

    def test_strips_surrounding_whitespace(self):
        self.assertEqual(self._validate("  000001  "), "000001")

    def test_rejects_sql_injection_attempts(self):
        for payload in (
            "x' OR '1'='1",
            "000001' OR '1'='1",
            "000001'; DROP TABLE stock_daily; --",
            "000001' UNION SELECT 1 --",
            "' OR 1=1 --",
        ):
            self.assertIsNone(self._validate(payload), f"应拒绝: {payload}")

    def test_rejects_non_code_shapes(self):
        for payload in ("abc", "12345", "1234567", "", "   ", "000001.XX",
                        "000001.SI.extra", "00-0001", "000001 OR 1=1"):
            self.assertIsNone(self._validate(payload), f"应拒绝: {payload}")

    def test_rejects_missing_or_none(self):
        request = MagicMock()
        request.data = {}
        self.assertIsNone(self.view._validate_stock_code(request))
        request.data = {"stock_code": None}
        self.assertIsNone(self.view._validate_stock_code(request))

    def test_rejects_non_string_types(self):
        self.assertIsNone(self._validate(["000001"]))
        self.assertIsNone(self._validate({"a": 1}))


class ParameterisedQueryTests(SimpleTestCase):
    """确认查询使用参数化而非字符串拼接。"""

    class RecordingConn:
        def __init__(self, rows):
            self.rows = rows
            self.calls = []

        def execute(self, sql, params=None, *args, **kwargs):
            self.calls.append((sql, params))
            return self.rows

    def test_record_count_uses_parameters(self):
        conn = self.RecordingConn([(42,)])
        result = DataIntegrityCheckView()._get_record_count(conn, "000001")
        self.assertEqual(result, 42)
        sql, params = conn.calls[0]
        self.assertIn("%(code)s", sql)
        self.assertNotIn("000001", sql)          # 值不得出现在 SQL 文本里
        self.assertEqual(params, {"code": "000001"})

    def test_daily_count_uses_parameters(self):
        conn = self.RecordingConn([(7,)])
        result = FullIntegrityCheckView()._get_daily_count(conn, "600000.SI")
        self.assertEqual(result, 7)
        sql, params = conn.calls[0]
        self.assertIn("%(code)s", sql)
        self.assertNotIn("600000", sql)
        self.assertEqual(params, {"code": "600000.SI"})

    def test_injection_payload_stays_in_parameters(self):
        """即便有人绕过校验直接调用，payload 也只会作为参数值，不进 SQL 文本。"""
        conn = self.RecordingConn([(0,)])
        payload = "x' OR '1'='1"
        DataIntegrityCheckView()._get_record_count(conn, payload)
        sql, params = conn.calls[0]
        self.assertNotIn(payload, sql)
        self.assertEqual(params["code"], payload)
