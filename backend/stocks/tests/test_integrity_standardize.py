"""格式标准化接口的回归测试。

覆盖两类历史缺陷：

1. 查询参数写成 `%s` + list。clickhouse-driver 的 `execute()` 用
   `isinstance(params, (list, tuple, GeneratorType))` 判定 INSERT，传 list 会走
   INSERT 分支，SELECT 直接失效。现要求全部走 `%(code)s` + dict。
2. 查询了并不存在的 `stock_basic` 表。基础信息统一由 `StockInfo` 提供。
"""

from unittest.mock import patch

from django.test import SimpleTestCase

from views.integrity_standardize import StockFormatStandardizationView
from stocks import integrity_rules as rules


class RecordingConn:
    """记录每次 execute 的 SQL 与参数，并按顺序返回预置结果。"""

    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def execute(self, sql, params=None, *args, **kwargs):
        self.calls.append((sql, params))
        return self.rows.pop(0) if self.rows else []


class StandardizeQueryTests(SimpleTestCase):
    """确认查询全部参数化，且不再引用 stock_basic。"""

    def _run_post(self, rows, name="浦发银行"):
        conn = RecordingConn(list(rows))
        view = StockFormatStandardizationView()
        with patch("views.integrity_standardize.get_conn", return_value=conn), \
             patch("views.integrity_standardize.put_conn"), \
             patch("views.integrity_standardize.StockInfo.get_company_name_by_code",
                   return_value=name):
            from unittest.mock import MagicMock
            request = MagicMock()
            request.data = {"stock_code": "600000"}
            response = view.post(request)
        return conn, response

    def test_no_s_format_and_no_stock_basic(self):
        conn, response = self._run_post([[(0,)]])
        self.assertEqual(response.status_code, 200)
        for sql, params in conn.calls:
            self.assertNotIn("%s", sql, f"不应再使用 %s 占位: {sql}")
            self.assertNotIn("stock_basic", sql, f"不应再查 stock_basic: {sql}")
            self.assertIsInstance(params, dict, f"参数必须是 dict: {params}")

    def test_stock_code_value_not_in_sql_text(self):
        conn, _ = self._run_post([[(0,)]])
        for sql, _params in conn.calls:
            self.assertNotIn("600000", sql)

    def test_missing_stock_returns_404(self):
        conn, response = self._run_post([[(0,)]], name=None)
        self.assertEqual(response.status_code, 404)

    def test_all_checks_use_code_parameter(self):
        # 记录数、准确性、逻辑性、格式、停牌 各返回一行空结果
        rows = [[(10,)]] + [[(0,)] for _ in range(9)]
        conn, response = self._run_post(rows)
        self.assertEqual(response.status_code, 200)
        body = response.data
        self.assertEqual(body["stock_code"], "600000")
        self.assertEqual(body["stock_name"], "浦发银行")
        # 每条带 code 条件的查询都必须绑定 code 参数（可附带阈值参数，但不能漏 code）
        for sql, params in conn.calls:
            if "code = %(code)s" in sql:
                self.assertEqual(params["code"], "600000")

    def test_accuracy_query_carries_shared_thresholds(self):
        # 阈值来自共享规则模块，查询里应带上 pmin/pmax
        conn, _ = self._run_post([[(0,)]])
        accuracy_sql, accuracy_params = conn.calls[1]  # 第 0 条是记录数
        self.assertIn("pmin", accuracy_sql)
        self.assertEqual(accuracy_params["pmin"], rules.PRICE_MIN)
        self.assertEqual(accuracy_params["pmax"], rules.PRICE_MAX)
