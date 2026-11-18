"""历史日线缺口登记测试。

重点验证：缺口只写 ``StockDailyGap``（弱证据），**不写**停牌事实表；
只登记中间缺口、不登记尾部缺口、不动最新交易日、无成交名单有成交即否决、
退市股跳过、幂等与覆盖记录。
"""

from datetime import date
from unittest.mock import patch

from django.test import TestCase

from stocks import daily_gap_backfill
from stocks.models import (
    DelistedStock,
    StockDailyGap,
    StockNoTradeDaily,
    StockSuspension,
    StockSuspensionSyncRun,
)


WINDOW = {
    'latest_open': date(2026, 11, 6),
    'start': date(2026, 11, 2),
    'end': date(2026, 11, 6),
    'target_days': [
        date(2026, 11, 2),
        date(2026, 11, 3),
        date(2026, 11, 4),
        date(2026, 11, 5),
    ],
}


class FakeConn:
    """只回答回填用到的四条 SQL，其余一律空结果。"""

    def __init__(self, *, codes=None, window_days=None, prev=None, next_=None):
        self.codes = codes or []
        self.window_days = window_days or {}
        self.prev = prev or {}
        self.next_ = next_ or {}

    def execute(self, sql, params=None, **kwargs):
        text = ' '.join(sql.split())
        params = params or {}
        batch = set(params.get('codes') or [])
        if text.startswith('SELECT DISTINCT code FROM stock_daily'):
            return [(code,) for code in self.codes]
        if 'groupUniqArray' in text:
            return [(code, days) for code, days in self.window_days.items()
                    if code in batch]
        if 'max(toDate(date))' in text:
            return [(code, day) for code, day in self.prev.items() if code in batch]
        if 'min(toDate(date))' in text:
            return [(code, day) for code, day in self.next_.items() if code in batch]
        return []


class BackfillSuspensionsTests(TestCase):
    def _run(self, conn, delisted=None, codes=('600000',), **kwargs):
        with patch.object(daily_gap_backfill, '_resolve_window',
                          return_value=dict(WINDOW)), \
             patch.object(daily_gap_backfill, '_load_delisted_codes',
                          return_value=set(delisted or ())), \
             patch.object(daily_gap_backfill, 'get_conn', return_value=conn), \
             patch.object(daily_gap_backfill, 'put_conn', lambda c: None):
            return daily_gap_backfill.backfill_daily_gaps(codes=list(codes), **kwargs)

    def test_mid_gap_is_inferred(self):
        conn = FakeConn(window_days={
            '600000': [date(2026, 11, 2), date(2026, 11, 5)],
        })
        stats = self._run(conn)

        self.assertEqual(stats['status'], 'success')
        self.assertEqual(stats['inserted'], 2)
        rows = {
            row.trade_date: row
            for row in StockDailyGap.objects.filter(code='600000')
        }
        self.assertEqual(sorted(rows), [date(2026, 11, 3), date(2026, 11, 4)])
        for row in rows.values():
            self.assertIn('prev_date', row.evidence)
            self.assertIn('"kind": "gap"', row.evidence)
        # 弱证据绝不进停牌事实表
        self.assertFalse(StockSuspension.objects.exists())

    def test_trailing_gap_is_not_inferred(self):
        # 11-03 之后没有任何数据：尾部缺口可能是真漏数，不能洗成停牌。
        conn = FakeConn(window_days={
            '600000': [date(2026, 11, 2), date(2026, 11, 3)],
        })
        stats = self._run(conn)

        self.assertEqual(stats['inserted'], 0)
        self.assertEqual(stats['inferred_gap'], 0)

    def test_window_edges_come_from_outside_window(self):
        # 窗口内只有 11-05 一天，但窗口外的 11-04 有数据 → 不能算缺口。
        conn = FakeConn(
            window_days={'600000': [date(2026, 11, 5)]},
            prev={'600000': date(2026, 11, 4)},
        )
        stats = self._run(conn)

        self.assertEqual(stats['inserted'], 0)

    def test_no_trade_list_marks_evidence(self):
        StockNoTradeDaily.objects.create(
            trade_date=date(2026, 11, 3), market='sh', code='600000', volume=0,
        )
        conn = FakeConn(window_days={
            '600000': [date(2026, 11, 2), date(2026, 11, 5)],
        })
        self._run(conn)

        row = StockDailyGap.objects.get(code='600000', trade_date=date(2026, 11, 3))
        self.assertIn('"no_trade": true', row.evidence)
        self.assertIn('"kind": "no_trade"', row.evidence)
        self.assertFalse(StockSuspension.objects.exists())

    def test_no_trade_with_volume_vetoes_inference(self):
        StockNoTradeDaily.objects.create(
            trade_date=date(2026, 11, 3), market='sh', code='600000', volume=1200,
        )
        conn = FakeConn(window_days={
            '600000': [date(2026, 11, 2), date(2026, 11, 5)],
        })
        stats = self._run(conn)

        self.assertFalse(
            StockDailyGap.objects.filter(
                code='600000', trade_date=date(2026, 11, 3),
            ).exists()
        )
        self.assertEqual(stats['skipped_vetoed'], 1)
        # 11-04 没有无成交名单记录，仍然按弱推断补齐
        self.assertTrue(
            StockDailyGap.objects.filter(
                code='600000', trade_date=date(2026, 11, 4),
            ).exists()
        )

    def test_gap_registration_does_not_touch_suspension_facts(self):
        """已确认停牌事实不受缺口登记影响；缺口表与停牌表是两张独立的表。"""
        StockSuspension.objects.create(
            trade_date=date(2026, 11, 3), market='sh', code='600000',
            source=StockSuspension.SOURCE_SINA,
        )
        conn = FakeConn(window_days={
            '600000': [date(2026, 11, 2), date(2026, 11, 5)],
        })
        stats = self._run(conn)

        row = StockSuspension.objects.get(code='600000', trade_date=date(2026, 11, 3))
        self.assertEqual(row.source, StockSuspension.SOURCE_SINA)
        self.assertEqual(stats['inserted'], 2)
        self.assertEqual(StockDailyGap.objects.count(), 2)

    def test_delisted_code_is_skipped(self):
        DelistedStock.objects.create(
            code='600000', name='退市股', market='sh',
            status=DelistedStock.STATUS_CONFIRMED,
        )
        conn = FakeConn(window_days={
            '600000': [date(2026, 11, 2), date(2026, 11, 5)],
        })
        stats = self._run(conn, delisted={'600000'})

        self.assertEqual(stats['inserted'], 0)
        self.assertEqual(stats['skipped_delisted'], 1)
        self.assertFalse(StockDailyGap.objects.exists())

    def test_dry_run_writes_nothing(self):
        conn = FakeConn(window_days={
            '600000': [date(2026, 11, 2), date(2026, 11, 5)],
        })
        stats = self._run(conn, dry_run=True)

        self.assertEqual(stats['inserted'], 2)
        self.assertFalse(StockDailyGap.objects.exists())
        self.assertFalse(StockSuspension.objects.exists())
        self.assertFalse(StockSuspensionSyncRun.objects.exists())

    def test_writes_one_coverage_record_per_date(self):
        conn = FakeConn(window_days={
            '600000': [date(2026, 11, 2), date(2026, 11, 5)],
        })
        self._run(conn)

        runs = StockSuspensionSyncRun.objects.filter(
            source=StockSuspensionSyncRun.SOURCE_INFERRED,
        )
        self.assertEqual(runs.count(), len(WINDOW['target_days']))
        self.assertEqual(
            runs.get(trade_date=date(2026, 11, 3)).inferred_gap_count, 1,
        )
        # 同一日期再跑一次不再新增覆盖记录
        self._run(conn)
        self.assertEqual(
            StockSuspensionSyncRun.objects.filter(
                source=StockSuspensionSyncRun.SOURCE_INFERRED,
                status=StockSuspensionSyncRun.STATUS_SUCCESS,
            ).count(),
            len(WINDOW['target_days']),
        )

    def test_empty_universe_writes_no_coverage(self):
        """一只代码都没扫到时不能记「已覆盖」，否则这些日期以后不会再补。"""
        stats = self._run(FakeConn(), codes=[])

        self.assertEqual(stats['status'], 'skipped')
        self.assertEqual(stats['reason'], 'no_codes')
        self.assertFalse(StockSuspensionSyncRun.objects.exists())


class ResolveWindowTests(TestCase):
    """窗口解析：最新交易日永不进入推断目标。"""

    def test_latest_trading_day_is_excluded(self):
        calendar = {
            date(2026, 11, 2): True,
            date(2026, 11, 3): True,
            date(2026, 11, 4): True,
            date(2026, 11, 5): True,
            date(2026, 11, 6): True,
        }
        with patch.object(daily_gap_backfill, '_calendar_days',
                          return_value=(calendar, set())), \
             patch.object(daily_gap_backfill, '_latest_open_day',
                          return_value=date(2026, 11, 6)):
            window = daily_gap_backfill._resolve_window(
                date(2026, 11, 2), date(2026, 11, 6), None,
            )

        self.assertNotIn(date(2026, 11, 6), window['target_days'])
        self.assertEqual(len(window['target_days']), 4)

    def test_projected_days_are_excluded(self):
        calendar = {
            date(2026, 11, 4): True,
            date(2026, 11, 5): True,
            date(2026, 11, 6): True,
        }
        with patch.object(daily_gap_backfill, '_calendar_days',
                          return_value=(calendar, {date(2026, 11, 5)})), \
             patch.object(daily_gap_backfill, '_latest_open_day',
                          return_value=date(2026, 11, 6)):
            window = daily_gap_backfill._resolve_window(
                date(2026, 11, 4), date(2026, 11, 6), None,
            )

        self.assertEqual(window['target_days'], [date(2026, 11, 4)])
