"""IN 列表构造：合法标识符放行，可疑字符串直接拒绝。"""

from datetime import date

from django.test import SimpleTestCase

from stocks.utils import sql_in_list
from stocks.utils.sql import chunk_rows_by_month


class SqlInListTests(SimpleTestCase):
    def test_quotes_each_code(self):
        self.assertEqual(sql_in_list(["000001", "600000"]), "'000001', '600000'")

    def test_accepts_si_suffix_and_dotted_codes(self):
        self.assertEqual(sql_in_list(["801010.SI"]), "'801010.SI'")

    def test_empty_list_returns_empty_string(self):
        self.assertEqual(sql_in_list([]), "")

    def test_strips_whitespace(self):
        self.assertEqual(sql_in_list([" 000001 "]), "'000001'")

    def test_rejects_quote_injection(self):
        with self.assertRaises(ValueError):
            sql_in_list(["000001' OR '1'='1"])

    def test_rejects_parentheses_and_spaces(self):
        with self.assertRaises(ValueError):
            sql_in_list(["000001)"])
        with self.assertRaises(ValueError):
            sql_in_list(["000 001"])


class ChunkRowsByMonthTests(SimpleTestCase):
    """按月份切块：单块跨分区数不能超过 ClickHouse 的 100 上限。"""

    @staticmethod
    def _rows(start_year, months, date_index=1, width=4):
        """生成 rows：每行在 date_index 放一个 date，其余列占位。"""
        out = []
        year, month = start_year, 1
        for _ in range(months):
            row = [None] * width
            row[date_index] = date(year, month, 1)
            out.append(tuple(row))
            month += 1
            if month > 12:
                month = 1
                year += 1
        return out

    def test_splits_into_chunks_within_limit(self):
        rows = self._rows(2015, 120)          # 十年 = 120 个月
        chunks = chunk_rows_by_month(rows, date_index=1)
        self.assertGreaterEqual(len(chunks), 2)
        for chunk in chunks:
            months = {(r[1].year, r[1].month) for r in chunk}
            self.assertLessEqual(len(months), 60)
        # 行数不能丢
        self.assertEqual(sum(len(c) for c in chunks), 120)

    def test_short_history_is_single_chunk(self):
        chunks = chunk_rows_by_month(self._rows(2025, 10), date_index=1)
        self.assertEqual(len(chunks), 1)

    def test_empty_input(self):
        self.assertEqual(chunk_rows_by_month([]), [])

    def test_rows_are_sorted_by_date(self):
        rows = self._rows(2026, 3)
        chunks = chunk_rows_by_month(list(reversed(rows)), date_index=1)
        self.assertEqual([r[1] for r in chunks[0]],
                         sorted(r[1] for r in rows))

    def test_date_index_is_respected(self):
        rows = [(date(2026, 1, 1), "x"), (date(2026, 2, 1), "y")]
        chunks = chunk_rows_by_month(rows, date_index=0)
        self.assertEqual(len(chunks), 1)
        self.assertEqual(len(chunks[0]), 2)
