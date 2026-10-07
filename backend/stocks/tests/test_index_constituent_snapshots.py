import unittest
from datetime import date, datetime, timezone
import os

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "stockserver.settings")

import django
django.setup()

from stocks.index_constituent_snapshots import build_snapshot_rows, insert_snapshot, select_snapshot_indices


class IndexConstituentSnapshotTests(unittest.TestCase):
    def test_snapshot_mode_selects_only_indices_exposed_by_factor_research(self):
        indices = [
            {"code": "000300", "name": "沪深300"},
            {"code": "399001", "name": "深证成指"},
            {"code": "000016", "name": "上证50"},
        ]

        self.assertEqual(select_snapshot_indices(indices), [indices[0], indices[2]])

    def test_snapshot_hash_is_stable_across_source_row_order(self):
        stamp = datetime(2026, 10, 5, tzinfo=timezone.utc)
        left = build_snapshot_rows("000300", "沪深300", [
            {"code": "000001", "name": "平安银行"}, {"code": "600000", "name": "浦发银行"},
        ], snapshot_date=date(2026, 10, 5), captured_at=stamp, expected_count=2)
        right = build_snapshot_rows("000300", "沪深300", list(reversed([
            {"code": "000001", "name": "平安银行"}, {"code": "600000", "name": "浦发银行"},
        ])), snapshot_date=date(2026, 10, 5), captured_at=stamp, expected_count=2)

        self.assertEqual([row[-1] for row in left], [row[-1] for row in right])
        self.assertEqual(len({row[-1] for row in left}), 1)
        self.assertEqual([row[3] for row in left], ["sh600000", "sz000001"])

    def test_rejects_empty_duplicate_or_invalid_member_batches(self):
        for rows in ([], [{"code": "000001"}, {"code": "000001"}], [{"code": "bad"}]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                build_snapshot_rows("000300", "沪深300", rows, expected_count=2)

    def test_rejects_a_nonempty_but_incomplete_index_response(self):
        with self.assertRaisesRegex(ValueError, "incomplete"):
            build_snapshot_rows("000300", "沪深300", [{"code": "000001"}])

    def test_inserts_one_complete_batch_in_a_single_clickhouse_call(self):
        captured = {}

        class Conn:
            def execute(self, sql, values):
                captured["sql"] = sql
                captured["rows"] = values

        rows = build_snapshot_rows(
            "000300", "沪深300", [{"code": "000001"}], snapshot_date="2026-10-05", expected_count=1
        )
        self.assertEqual(insert_snapshot(Conn(), rows), 1)
        self.assertIn("stock_index_constituent_snapshots", captured["sql"])
        self.assertEqual(captured["rows"], rows)
