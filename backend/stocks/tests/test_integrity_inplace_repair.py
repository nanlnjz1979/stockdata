"""原地写回式修复测试。

重点：代码白名单、查询带 FINAL、删除走 ALTER DELETE + mutations_sync、分区名校验。
"""

from datetime import date

from django.test import SimpleTestCase

from stocks import integrity_inplace_repair as inplace


class RecordingConn:
    def __init__(self, rows=None):
        self.rows = rows if rows is not None else []
        self.calls = []

    def execute(self, sql, params=None, *a, **k):
        self.calls.append((sql, k))
        return self.rows


class ValidCodeTests(SimpleTestCase):
    def test_accepts_six_digit_and_si(self):
        self.assertEqual(inplace._valid_codes(["600000", " 000001 ", "399001.SI"]),
                         ["600000", "000001", "399001.SI"])

    def test_rejects_injection_and_junk(self):
        self.assertEqual(inplace._valid_codes(["x' OR '1'='1", "abc", "", "6000000"]), [])


class PlanDropBadPriceTests(SimpleTestCase):
    def test_query_uses_final_and_returns_counts(self):
        conn = RecordingConn(rows=[("600000", 3), ("600001", 1)])
        plan = inplace.plan_drop_bad_price(conn, ["600000", "600001"])
        self.assertEqual(plan, {"600000": 3, "600001": 1})
        sql, _ = conn.calls[0]
        self.assertIn("FINAL", sql)
        self.assertNotIn("ALTER", sql)  # 预览不应有写操作
        self.assertIn("'600000'", sql)

    def test_invalid_codes_no_query(self):
        conn = RecordingConn()
        self.assertEqual(inplace.plan_drop_bad_price(conn, ["bad"]), {})
        self.assertEqual(conn.calls, [])


class ApplyDropBadPriceTests(SimpleTestCase):
    def test_issues_alter_delete_with_sync(self):
        conn = RecordingConn()
        n = inplace.apply_drop_bad_price(conn, ["600000"])
        self.assertEqual(n, 1)
        sql, kwargs = conn.calls[0]
        self.assertIn("ALTER TABLE stock_daily DELETE", sql)
        self.assertIn("high < low", sql)
        self.assertEqual(kwargs.get("settings", {}).get("mutations_sync"), 1)

    def test_invalid_codes_no_write(self):
        conn = RecordingConn()
        self.assertEqual(inplace.apply_drop_bad_price(conn, ["'; DROP"]), 0)
        self.assertEqual(conn.calls, [])


class OptimizePartitionsTests(SimpleTestCase):
    def test_valid_partitions(self):
        conn = RecordingConn()
        n = inplace.optimize_partitions(conn, ["202609", "202610"])
        self.assertEqual(n, 2)
        for sql, _ in conn.calls:
            self.assertIn("OPTIMIZE TABLE stock_daily PARTITION", sql)
            self.assertIn("FINAL", sql)

    def test_invalid_partition_skipped(self):
        conn = RecordingConn()
        n = inplace.optimize_partitions(conn, ["2026'; DROP", "bad"])
        self.assertEqual(n, 0)
        self.assertEqual(conn.calls, [])


class DropFutureTests(SimpleTestCase):
    """未来数据（date > 最新交易日）的预览与删除。"""

    def test_plan_returns_count(self):
        conn = RecordingConn(rows=[(7,)])
        self.assertEqual(inplace.plan_drop_future(conn, date(2026, 9, 30)), 7)
        sql, _ = conn.calls[0]
        self.assertIn("date > toDate('2026-09-30')", sql)
        self.assertNotIn("ALTER", sql)

    def test_apply_issues_alter_delete(self):
        conn = RecordingConn()
        inplace.apply_drop_future(conn, date(2026, 9, 30))
        sql, kwargs = conn.calls[0]
        self.assertIn("ALTER TABLE stock_daily DELETE", sql)
        self.assertIn("date > toDate('2026-09-30')", sql)
        self.assertEqual(kwargs.get("settings", {}).get("mutations_sync"), 1)

    def test_accepts_string_date(self):
        conn = RecordingConn(rows=[(0,)])
        inplace.plan_drop_future(conn, "2026-09-30")
        sql, _ = conn.calls[0]
        self.assertIn("2026-09-30", sql)
