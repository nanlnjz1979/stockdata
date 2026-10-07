"""sw_index 迁移命令的 SQL 解析测试。

不连 ClickHouse，只验证 db_script 里 SQL 的注释剥离与语句切分——尤其是
``sw_index.sql`` 顶部的迁移说明（注释里含 ``RENAME ...;``）不能被当作语句执行。
"""

from django.test import SimpleTestCase

from stocks.management.commands.migrate_sw_index import _statements


class StatementsTests(SimpleTestCase):
    def test_strips_line_comments(self):
        sql = "-- 注释\nCREATE TABLE x\n(\n a Int32\n);"
        self.assertEqual(_statements(sql), ["CREATE TABLE x\n(\n a Int32\n)"])

    def test_comment_embedded_statement_is_not_executed(self):
        # 注释里的 RENAME 不能变成可执行语句
        sql = "-- 迁移：RENAME TABLE default.sw_index TO default.sw_index_legacy;\nSELECT 1;"
        self.assertEqual(_statements(sql), ["SELECT 1"])

    def test_splits_multiple_statements(self):
        sql = "DROP VIEW IF EXISTS v;\nCREATE VIEW v AS SELECT 1;"
        self.assertEqual(len(_statements(sql)), 2)

    def test_ignores_empty_tail(self):
        self.assertEqual(_statements("SELECT 1;\n\n"), ["SELECT 1"])
