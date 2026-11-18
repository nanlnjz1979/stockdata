"""快照型表（指数成份）的新鲜度采集。

背景：``stock_index`` 没有 date 列，``collect_freshness`` 的 ``max(date)``
主循环覆盖不到它，而数据更新页的「指数成份更新」卡片又绑定了
``data-freshness="stock_index"``，于是这一格长期停在 HTML 占位的 ``--``，
看起来像页面整个没加载出来。现在改用 ``_version``（写入纳秒时间戳）反推
「最近一次整表覆盖写入」，并带上覆盖的指数数。
"""

from datetime import date, datetime
from unittest.mock import patch

from django.test import SimpleTestCase

from views.freshness_view import (
    _collect_snapshot_freshness,
    _reset_cache,
    collect_freshness,
)

TODAY = date(2026, 11, 9)


def _version_ns(dt):
    """把本地时间换成 ClickHouse _version 那种纳秒时间戳。"""
    return int(dt.timestamp() * 1_000_000_000)


class FakeConn:
    def __init__(self, row=None, error=None):
        self.row = row
        self.error = error
        self.sql = []

    def execute(self, sql, params=None):
        self.sql.append(sql)
        if self.error:
            raise self.error
        return [self.row] if self.row is not None else []


class SnapshotFreshnessTests(SimpleTestCase):
    def test_reports_last_write_coverage_and_calendar_lag(self):
        conn = FakeConn((150405, 720, _version_ns(datetime(2026, 10, 20, 10, 36))))
        items = _collect_snapshot_freshness(conn, TODAY)
        entry = items['stock_index']

        self.assertTrue(any('uniqExact(index_code)' in sql for sql in conn.sql))
        self.assertEqual(entry['label'], '指数成份')
        self.assertEqual(entry['latest'], '2026-10-20')
        self.assertEqual(entry['updated_at'], '2026-10-20 10:36')
        self.assertEqual(entry['lag_days'], 20)
        self.assertEqual(entry['lag_unit'], 'calendar_day')
        self.assertEqual(entry['sla_days'], 30)
        self.assertEqual(entry['state'], 'ok')  # 季度调样，20 天仍在 SLA 内
        self.assertEqual(entry['index_count'], 720)
        self.assertEqual(entry['component_rows'], 150405)

    def test_beyond_double_sla_is_stale(self):
        conn = FakeConn((10, 3, _version_ns(datetime(2026, 6, 1, 9, 0))))
        entry = _collect_snapshot_freshness(conn, TODAY)['stock_index']
        self.assertGreater(entry['lag_days'], 60)
        self.assertEqual(entry['state'], 'stale')

    def test_empty_table_is_empty_not_error(self):
        conn = FakeConn((0, 0, 0))
        entry = _collect_snapshot_freshness(conn, TODAY)['stock_index']
        self.assertEqual(entry['state'], 'empty')
        self.assertIsNone(entry['latest'])

    def test_query_failure_is_contained(self):
        conn = FakeConn(error=RuntimeError('clickhouse down'))
        entry = _collect_snapshot_freshness(conn, TODAY)['stock_index']
        self.assertEqual(entry['state'], 'error')

    def test_missing_connection_marks_unknown(self):
        entry = _collect_snapshot_freshness(None, TODAY)['stock_index']
        self.assertEqual(entry['state'], 'unknown')

    def test_legacy_single_column_stub_does_not_raise(self):
        # 旧测试桩的 execute 只返回一列；不能把它当成一次真实查询失败
        conn = FakeConn((date(2026, 11, 6),))
        entry = _collect_snapshot_freshness(conn, TODAY)['stock_index']
        self.assertEqual(entry['state'], 'unknown')


class MergedFreshnessTests(SimpleTestCase):
    def setUp(self):
        _reset_cache()

    def tearDown(self):
        _reset_cache()

    def test_collect_freshness_includes_snapshot_table(self):
        conn = FakeConn((150405, 720, _version_ns(datetime(2026, 10, 20, 10, 36))))
        with patch('db.db_pool.get_conn', return_value=conn), \
             patch('db.db_pool.put_conn'), \
             patch('views.freshness_view.latest_trading_day', return_value=TODAY):
            items = collect_freshness(force=True)

        self.assertIn('stock_daily', items)
        self.assertIn('stock_index', items)
        self.assertEqual(items['stock_index']['index_count'], 720)
