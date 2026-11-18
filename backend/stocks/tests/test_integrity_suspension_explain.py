"""巡检接入停牌/退市解释的测试。

重点：能解释的降级为 info，不能解释的照旧报缺陷；证据强度决定严重度；
巡检热路径只读本地库，不发任何网络请求。
"""

import json
from datetime import date
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase

from stocks.models import (
    IntegrityRun,
    StockDailyGap,
    StockSuspension,
    StockSuspensionSyncRun,
)
from stocks.tasks import IntegrityScanTask
from stocks.tasks.IntegrityScanTask import (
    _check_batch,
    _check_one,
    _explained_severity,
    _load_suspension_map,
)


class Conn:
    """脚本化假连接：按调用顺序返回预置结果。"""

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def execute(self, sql, params=None, *args, **kwargs):
        self.calls.append((sql, params))
        return self.responses.pop(0) if self.responses else []


class SeverityTests(SimpleTestCase):
    def test_observed_is_info(self):
        self.assertEqual(_explained_severity(['sina_spot']), 'info')

    def test_no_trade_list_is_info(self):
        self.assertEqual(_explained_severity(['inferred_no_trade']), 'info')

    def test_weak_gap_inference_stays_warning(self):
        self.assertEqual(_explained_severity(['inferred_gap']), 'warning')
        self.assertEqual(_explained_severity([]), 'warning')


class NoDataExplainTests(TestCase):
    def test_suspended_no_data_is_explained(self):
        conn = Conn([[(0, None, None)]])
        finding = _check_one(
            conn, '600000', 'A', None, None,
            suspension_map={'600000': {date(2026, 11, 3): StockSuspension.SOURCE_SINA}},
            delisted=set(),
        )
        self.assertEqual(finding['status'], 'suspended')
        self.assertEqual(finding['severity'], 'info')
        self.assertEqual(finding['issues'][0]['code'], 'suspended_no_data')
        self.assertEqual(finding['issues'][0]['suspended_days'], 1)

    def test_weak_inference_keeps_warning(self):
        conn = Conn([[(0, None, None)]])
        finding = _check_one(
            conn, '600000', 'A', None, None,
            suspension_map={
                '600000': {date(2026, 11, 3): StockSuspension.SOURCE_INFERRED_GAP},
            },
        )
        self.assertEqual(finding['status'], 'suspended')
        self.assertEqual(finding['severity'], 'warning')

    def test_delisted_wins_over_suspension(self):
        conn = Conn([[(0, None, None)]])
        finding = _check_one(
            conn, '600000', 'A', None, None,
            suspension_map={'600000': {date(2026, 11, 3): StockSuspension.SOURCE_SINA}},
            delisted={'600000'},
        )
        self.assertEqual(finding['status'], 'delisted')
        self.assertEqual(finding['severity'], 'info')
        self.assertEqual(finding['issues'][0]['code'], 'delisted_no_data')

    def test_plain_missing_stays_failed(self):
        conn = Conn([[(0, None, None)]])
        finding = _check_one(conn, '600000', 'A', None, None, {}, set())
        self.assertEqual(finding['status'], 'missing')
        self.assertEqual(finding['severity'], 'failed')


class DateGapExplainTests(TestCase):
    CALENDAR = {date(2026, 9, 29): True, date(2026, 9, 30): True}

    def _conn(self):
        # count/min/max, days, quality
        return Conn([
            [(10, date(2026, 9, 1), date(2026, 10, 9))],
            [(date(2026, 9, 28),), (date(2026, 10, 9),)],
            [(0, 0, 0, 0, 0)],
        ])

    def test_partially_suspended_gap(self):
        finding = _check_one(
            self._conn(), '600000', 'A', self.CALENDAR, None,
            suspension_map={'600000': {date(2026, 9, 29): StockSuspension.SOURCE_SINA}},
        )
        issues = {issue['code']: issue for issue in finding['issues']}
        self.assertEqual(issues['date_gap']['dates'], ['2026-09-30'])
        self.assertEqual(issues['suspended_gap']['dates'], ['2026-09-29'])
        # 仍有真缺口 → 还是缺陷
        self.assertEqual(finding['status'], 'partial')
        self.assertEqual(finding['severity'], 'warning')

    def test_fully_suspended_gap_is_explained(self):
        finding = _check_one(
            self._conn(), '600000', 'A', self.CALENDAR, None,
            suspension_map={'600000': {
                date(2026, 9, 29): StockSuspension.SOURCE_SINA,
                date(2026, 9, 30): StockSuspension.SOURCE_SINA,
            }},
        )
        codes = {issue['code'] for issue in finding['issues']}
        self.assertNotIn('date_gap', codes)
        self.assertIn('suspended_gap', codes)
        self.assertEqual(finding['status'], 'suspended')
        self.assertEqual(finding['severity'], 'info')

    def test_weak_inference_is_labelled_as_suspected(self):
        """弱推断分不清停牌与数据缺口，措辞必须留有余地，严重度保留 warning。"""
        finding = _check_one(
            self._conn(), '600000', 'A', self.CALENDAR, None,
            suspension_map={'600000': {
                date(2026, 9, 29): StockSuspension.SOURCE_INFERRED_GAP,
                date(2026, 9, 30): StockSuspension.SOURCE_INFERRED_GAP,
            }},
        )
        issue = finding['issues'][0]
        self.assertEqual(issue['code'], 'suspended_gap')
        self.assertIn('疑似停牌', issue['message'])
        self.assertEqual(finding['severity'], 'warning')

    def test_value_issue_keeps_failed(self):
        conn = Conn([
            [(10, date(2026, 9, 1), date(2026, 10, 9))],
            [(date(2026, 9, 28),), (date(2026, 10, 9),)],
            [(2, 0, 0, 0, 0)],
        ])
        finding = _check_one(
            conn, '600000', 'A', self.CALENDAR, None,
            suspension_map={'600000': {
                date(2026, 9, 29): StockSuspension.SOURCE_SINA,
                date(2026, 9, 30): StockSuspension.SOURCE_SINA,
            }},
        )
        self.assertEqual(finding['severity'], 'failed')
        self.assertEqual(finding['status'], 'partial')


class StaleExplainTests(TestCase):
    CALENDAR = {
        date(2026, 1, 5): True,
        date(2026, 1, 6): True,
        date(2026, 1, 7): True,
        date(2026, 1, 19): True,
        date(2026, 1, 20): True,
    }
    LATEST = date(2026, 1, 20)

    def _conn(self):
        return Conn([
            [(10, date(2026, 1, 1), date(2026, 1, 2))],
            [(date(2026, 1, 1),), (date(2026, 1, 2),)],
            [(0, 0, 0, 0, 0)],
        ])

    def test_fully_suspended_trailing_is_explained(self):
        suspended = {day: StockSuspension.SOURCE_SINA for day in self.CALENDAR}
        finding = _check_one(
            self._conn(), '600000', 'A', self.CALENDAR, self.LATEST,
            suspension_map={'600000': suspended},
        )
        self.assertEqual(finding['issues'][0]['code'], 'suspended_stale')
        self.assertEqual(finding['status'], 'suspended')

    def test_partial_coverage_keeps_stale(self):
        finding = _check_one(
            self._conn(), '600000', 'A', self.CALENDAR, self.LATEST,
            suspension_map={'600000': {date(2026, 1, 5): StockSuspension.SOURCE_SINA}},
        )
        self.assertEqual(finding['issues'][0]['code'], 'stale')

    def test_calendar_missing_requires_latest_day_evidence(self):
        finding = _check_one(
            self._conn(), '600000', 'A', None, self.LATEST,
            suspension_map={'600000': {date(2026, 1, 5): StockSuspension.SOURCE_SINA}},
        )
        self.assertEqual(finding['issues'][0]['code'], 'stale')


class BatchExplainTests(SimpleTestCase):
    """批量检查同样按停牌解释，且没有数据行也能判退市。"""

    class BatchConn:
        def __init__(self, stats_rows):
            self.stats_rows = stats_rows

        def execute(self, sql, params=None, *args, **kwargs):
            if 'arrayZip' in sql:
                return []
            return self.stats_rows

    def test_suspended_batch_finding(self):
        findings = _check_batch(
            self.BatchConn([]), ['600000'], {'600000': 'A'}, None, None,
            suspension_map={'600000': {date(2026, 11, 3): StockSuspension.SOURCE_SINA}},
            delisted=set(),
        )
        self.assertEqual(findings[0]['status'], 'suspended')
        self.assertEqual(findings[0]['severity'], 'info')

    def test_delisted_batch_finding(self):
        findings = _check_batch(
            self.BatchConn([]), ['600000'], {'600000': 'A'}, None, None,
            suspension_map={}, delisted={'600000'},
        )
        self.assertEqual(findings[0]['status'], 'delisted')
        self.assertEqual(findings[0]['severity'], 'info')

    def test_delisted_stock_with_real_gap_stays_warning(self):
        """退市只解释「以后没数据」，历史真缺口仍然要报。"""

        class Conn:
            def execute(self, sql, params=None, *args, **kwargs):
                if 'arrayZip' in sql:
                    return [('600000', [(date(2026, 9, 28), date(2026, 10, 9), 11)])]
                return [('600000', 10, date(2026, 9, 1), date(2026, 10, 9),
                         0, 0, 0, 0, 0)]

        findings = _check_batch(
            Conn(), ['600000'], {'600000': 'A'},
            {date(2026, 9, 29): True, date(2026, 9, 30): True}, None,
            suspension_map={}, delisted={'600000'},
        )

        self.assertEqual(findings[0]['status'], 'partial')
        self.assertEqual(findings[0]['severity'], 'warning')
        self.assertIn('date_gap', {i['code'] for i in findings[0]['issues']})


class SuspensionLoadTests(TestCase):
    def test_window_is_applied(self):
        StockSuspension.objects.create(
            trade_date=date(2026, 1, 5), market='sh', code='600000',
            source=StockSuspension.SOURCE_SINA,
        )
        StockSuspension.objects.create(
            trade_date=date(2020, 1, 5), market='sh', code='600001',
            source=StockSuspension.SOURCE_SINA,
        )
        loaded = _load_suspension_map(date(2025, 1, 1), date(2026, 11, 1))
        self.assertEqual(list(loaded), ['600000'])
        self.assertEqual(loaded['600000'], {date(2026, 1, 5): 'sina_spot'})

    def test_lookup_by_day_returns_gap_evidence(self):
        """弱证据现在来自 stock_daily_gap，补查时标成 inferred_gap。"""
        StockDailyGap.objects.create(
            trade_date=date(2026, 1, 5), market='sh', code='600000',
            evidence='{"kind": "gap"}',
        )
        loaded = IntegrityScanTask._lookup_suspension_days(
            '600000', [date(2026, 1, 5), date(2026, 1, 6)],
        )
        self.assertEqual(loaded, {date(2026, 1, 5): 'inferred_gap'})


class HistoricalGapLookupTests(SimpleTestCase):
    """3 年窗口之外的历史缺口，按需补查停牌证据。"""

    class BatchConn:
        def execute(self, sql, params=None, *args, **kwargs):
            if 'arrayZip' in sql:
                return [('600000', [(date(2026, 9, 28), date(2026, 10, 9), 11)])]
            return [('600000', 10, date(2026, 9, 1), date(2026, 10, 9),
                     0, 0, 0, 0, 0)]

    def test_gap_evidence_is_looked_up_on_demand(self):
        calls = []

        def lookup(code, days):
            calls.append((code, list(days)))
            return {
                date(2026, 9, 29): StockSuspension.SOURCE_INFERRED_GAP,
                date(2026, 9, 30): StockSuspension.SOURCE_INFERRED_GAP,
            }

        findings = _check_batch(
            self.BatchConn(), ['600000'], {'600000': 'A'},
            {date(2026, 9, 29): True, date(2026, 9, 30): True}, None,
            {}, set(), lookup,
        )

        self.assertEqual(calls[0][0], '600000')
        self.assertIn('suspended_gap', {i['code'] for i in findings[0]['issues']})
        self.assertNotIn('date_gap', {i['code'] for i in findings[0]['issues']})


class ExplainedCounterTests(TestCase):
    """一次巡检里，已解释项落入 explained，不混进 warning/failed。"""

    def test_run_counts_explained(self):
        run = IntegrityRun.objects.create(
            trigger='manual', status=IntegrityRun.STATUS_QUEUED,
        )

        def check_batch(conn, codes, name_map, calendar, latest_open, *args, **kwargs):
            return [{
                'code': '600000',
                'name': 'A',
                'status': 'suspended',
                'severity': 'info',
                'total_records': 0,
                'last_date': '',
                'issues': [{'code': 'suspended_no_data', 'message': '停牌'}],
            }]

        with patch.object(IntegrityScanTask, 'get_conn', lambda: object()), \
             patch.object(IntegrityScanTask, 'put_conn', lambda c: None), \
             patch.object(IntegrityScanTask, '_load_calendar_dates', return_value=None), \
             patch.object(IntegrityScanTask, '_check_batch', side_effect=check_batch):
            IntegrityScanTask.run_scan(run.id, ['600000'], {'600000': 'A'})

        run.refresh_from_db()
        self.assertEqual(run.explained, 1)
        self.assertEqual(run.warning, 0)
        self.assertEqual(run.failed, 0)
        summary = json.loads(run.summary)
        self.assertEqual(summary['explained'], 1)
        self.assertEqual(summary['suspended'], 1)
        self.assertEqual(summary['delisted'], 0)

    def test_coverage_summary(self):
        StockSuspensionSyncRun.objects.create(
            trade_date=date(2026, 1, 5), source='sina_spot', attempt_no=1,
            status='success',
        )
        StockSuspensionSyncRun.objects.create(
            trade_date=date(2026, 1, 6), source='inferred', attempt_no=1,
            status='success',
        )
        coverage = IntegrityScanTask._suspension_coverage(
            {date(2026, 1, 5): True, date(2026, 1, 6): True, date(2026, 1, 7): True},
            date(2026, 1, 5), date(2026, 1, 7),
        )
        self.assertEqual(coverage, {'observed': 1, 'inferred': 1, 'missing': 1})


class SuspensionVsMissingDataTests(TestCase):
    """核心契约：某天没有日线，若是停牌就不能被判成「缺数据」。"""

    DAY = date(2026, 11, 5)

    def _fact(self, source):
        StockSuspension.objects.create(
            trade_date=self.DAY, market='sh', code='600000',
            source=source,
        )

    def test_eastmoney_fact_explains_missing_trading_day(self):
        from stocks.tasks.IntegrityScanTask import (
            _explained_severity, _gap_issues, _resolve_status,
        )

        self.assertEqual(_explained_severity(['eastmoney_tfp']), 'info')
        issues = _gap_issues(
            ['2026-11-05'], {self.DAY: 'eastmoney_tfp'},
        )
        self.assertEqual([i['code'] for i in issues], ['suspended_gap'])
        self.assertEqual(_resolve_status(issues), ('suspended', 'info'))
        self.assertNotIn('date_gap', {i['code'] for i in issues})

    def test_without_evidence_it_is_a_real_data_gap(self):
        from stocks.tasks.IntegrityScanTask import _gap_issues, _resolve_status

        issues = _gap_issues(['2026-11-05'], {})
        self.assertEqual([i['code'] for i in issues], ['date_gap'])
        self.assertEqual(_resolve_status(issues), ('partial', 'warning'))

    def test_gap_table_failure_does_not_drop_confirmed_facts(self):
        """缺口表抖动不能把已加载的确认停牌事实一起清空，否则会误报缺数据。"""
        from stocks.models import StockDailyGap

        self._fact(StockSuspension.SOURCE_EASTMONEY_TFP)
        with patch.object(StockDailyGap.objects, 'all',
                          side_effect=RuntimeError('gap table down')):
            loaded = _load_suspension_map(date(2025, 1, 1), date(2026, 11, 6))
        self.assertEqual(
            loaded.get('600000'), {self.DAY: 'eastmoney_tfp'},
        )

    def test_confirmed_table_failure_still_keeps_weak_evidence(self):
        """确认事实查询抖动也不能清空解释：弱证据分支必须独立继续跑。

        _load_suspension_map 旧实现在确认事实失败时直接 ``return {}``，
        缺口表分支永远走不到，整轮巡检把所有缺失交易日都报成 date_gap。
        """
        StockDailyGap.objects.create(
            trade_date=self.DAY, market='sh', code='600000',
            evidence='{"kind": "gap"}',
        )
        with patch.object(StockSuspension.objects, 'filter',
                          side_effect=RuntimeError('fact table down')):
            loaded = _load_suspension_map(date(2025, 1, 1), date(2026, 11, 6))
        self.assertEqual(loaded.get('600000'), {self.DAY: 'inferred_gap'})
        # 弱证据只能给 warning 级别的「疑似停牌」，不能冒充确认事实。
        from stocks.tasks.IntegrityScanTask import (
            _explained_severity, _gap_issues, _resolve_status,
        )
        issues = _gap_issues(['2026-11-05'], loaded.get('600000', {}))
        self.assertEqual([i['code'] for i in issues], ['suspended_gap'])
        self.assertEqual(_explained_severity(['inferred_gap']), 'warning')
        self.assertEqual(_resolve_status(issues), ('suspended', 'warning'))

    def test_lookup_gap_failure_does_not_drop_confirmed_facts(self):
        from stocks.models import StockDailyGap

        self._fact(StockSuspension.SOURCE_SINA)
        with patch.object(StockDailyGap.objects, 'filter',
                          side_effect=RuntimeError('gap table down')):
            loaded = IntegrityScanTask._lookup_suspension_days(
                '600000', [self.DAY],
            )
        self.assertEqual(loaded, {self.DAY: 'sina_spot'})

    def test_lookup_confirmed_failure_still_keeps_weak_evidence(self):
        """两条查询各自独立兜底：确认事实查询挂了，弱证据仍要能补上。"""
        StockDailyGap.objects.create(
            trade_date=self.DAY, market='sh', code='600000',
            evidence='{"kind": "gap"}',
        )
        with patch.object(StockSuspension.objects, 'filter',
                          side_effect=RuntimeError('fact table down')):
            loaded = IntegrityScanTask._lookup_suspension_days(
                '600000', [self.DAY],
            )
        self.assertEqual(loaded, {self.DAY: 'inferred_gap'})
