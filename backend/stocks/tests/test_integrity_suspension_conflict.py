"""巡检新增「停牌事实 ↔ 日线成交」反向冲突校验的测试。

只做数据集级报告：冲突不改变个股 finding，ClickHouse / SQLite 任一不可用
都必须降级，不能让 17:00 整轮巡检失败。
"""

from datetime import date

from django.test import TestCase

from stocks.models import StockDailyGap, StockSuspension
from stocks.tasks.IntegrityScanTask import (
    _check_cross_table,
    _suspension_conflict_summary,
)

LATEST_OPEN = date(2026, 11, 6)
DAY = date(2026, 11, 5)


class ConflictConn:
    """只回答冲突校验 SQL；其余跨表检查一律返回空结果。"""

    def __init__(self, conflicts=None, boom=False):
        self.conflicts = conflicts or []
        self.boom = boom
        self.conflict_calls = []

    def execute(self, sql, params=None, *args, **kwargs):
        if 'HAVING sum(volume) > 0' in sql:
            self.conflict_calls.append(params or {})
            if self.boom:
                raise RuntimeError('clickhouse down')
            return self.conflicts
        return []


class SuspensionConflictSummaryTests(TestCase):
    def setUp(self):
        StockSuspension.objects.all().delete()
        StockDailyGap.objects.all().delete()

    def test_only_confirmed_suspensions_are_checked(self):
        StockSuspension.objects.create(
            trade_date=DAY, market='sh', code='600000',
            source=StockSuspension.SOURCE_EASTMONEY_TFP,
        )
        StockSuspension.objects.create(
            trade_date=DAY, market='sz', code='000001',
            source=StockSuspension.SOURCE_SINA,
        )
        StockDailyGap.objects.create(
            trade_date=DAY, market='sh', code='688121',
            evidence='{"kind": "gap"}',
        )
        conn = ConflictConn(conflicts=[('600000', '2026-11-05')])

        count, codes, examples = _suspension_conflict_summary(
            conn, date(2023, 11, 6), LATEST_OPEN,
        )

        self.assertEqual(count, 1)
        self.assertEqual(codes, ['600000'])
        self.assertEqual(examples, ['600000 2026-11-05'])
        pairs = conn.conflict_calls[0]['pairs']
        self.assertIn(('600000', '2026-11-05'), pairs)
        self.assertIn(('000001', '2026-11-05'), pairs)
        # 弱证据不是停牌事实，不参与反向校验
        self.assertNotIn(('688121', '2026-11-05'), pairs)

    def test_no_conflict_returns_zero(self):
        StockSuspension.objects.create(
            trade_date=DAY, market='sh', code='600000',
            source=StockSuspension.SOURCE_MANUAL,
        )
        count, codes, examples = _suspension_conflict_summary(
            ConflictConn(), date(2023, 11, 6), LATEST_OPEN,
        )
        self.assertEqual((count, codes, examples), (0, [], []))

    def test_no_suspension_facts_skips_clickhouse_query(self):
        conn = ConflictConn()
        count, _, _ = _suspension_conflict_summary(
            conn, date(2023, 11, 6), LATEST_OPEN,
        )
        self.assertEqual(count, 0)
        self.assertEqual(conn.conflict_calls, [])


class CrossTableConflictTests(TestCase):
    def setUp(self):
        StockSuspension.objects.all().delete()

    def _fact(self, code='600000'):
        StockSuspension.objects.create(
            trade_date=DAY, market='sh', code=code,
            source=StockSuspension.SOURCE_EASTMONEY_TFP,
        )

    def test_conflict_is_reported_as_dataset_warning(self):
        self._fact()
        conn = ConflictConn(conflicts=[
            ('600000', '2026-11-05'), ('600000', '2026-11-04'),
        ])

        finding = _check_cross_table(conn, None, LATEST_OPEN)

        self.assertIsNotNone(finding)
        self.assertEqual(finding['code'], '__dataset__')
        self.assertEqual(finding['severity'], 'warning')
        issue = next(
            i for i in finding['issues'] if i['code'] == 'suspension_daily_conflict'
        )
        self.assertEqual(issue['count'], 2)
        self.assertEqual(issue['codes'], ['600000'])
        self.assertIn('600000 2026-11-05', issue['examples'])
        # 冲突不是阻断级问题
        self.assertNotIn('future_data', {i['code'] for i in finding['issues']})

    def test_clean_data_keeps_existing_pass_behaviour(self):
        self._fact()
        self.assertIsNone(_check_cross_table(ConflictConn(), None, LATEST_OPEN))

    def test_clickhouse_failure_is_degraded_not_fatal(self):
        self._fact()
        self.assertIsNone(
            _check_cross_table(ConflictConn(boom=True), None, LATEST_OPEN)
        )

    def test_no_calendar_skips_conflict_check(self):
        """latest_open 未知时无法界定回看窗口，保持旧行为不做该检查。"""
        self._fact()
        conn = ConflictConn(conflicts=[('600000', '2026-11-05')])
        self.assertIsNone(_check_cross_table(conn, None, None))
        self.assertEqual(conn.conflict_calls, [])
