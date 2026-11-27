"""数据巡检任务与接口测试。

覆盖：
- 缺失交易日判定（走交易日历，不据工作日推断）
- 单股检查 `_check_one` 的各维度（存在性/时效/连续性/值域/重复）与严重度分级
- 落库：IntegrityRun / IntegrityFinding
- 接口：start / status / runs / run detail / export / trend
"""

import json
from datetime import date, timedelta
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase
from django.utils import timezone

from stocks.models import IntegrityFinding, IntegrityRun
from stocks.tasks import IntegrityScanTask
from stocks.tasks.IntegrityScanTask import (
    _check_batch,
    _check_cross_table,
    _check_one,
    _find_missing_dates,
    _latest_open_day,
    _missing_dates_in_table,
    final_status,
    _normalize_days,
    _projected_days,
)


class FindMissingDatesTests(TestCase):
    def test_no_calendar_returns_empty(self):
        # 日历不可用时不据工作日推断
        self.assertEqual(_find_missing_dates([date(2026, 9, 1), date(2026, 9, 30)], None), [])

    def test_detects_open_day_gap(self):
        calendar = {date(2026, 9, 29): True, date(2026, 9, 30): True}
        days = [date(2026, 9, 28), date(2026, 10, 9)]
        self.assertEqual(
            _find_missing_dates(days, calendar),
            ["2026-09-29", "2026-09-30"],
        )

    def test_closed_days_not_counted(self):
        calendar = {date(2026, 9, 29): False, date(2026, 9, 30): False}
        days = [date(2026, 9, 28), date(2026, 10, 9)]
        self.assertEqual(_find_missing_dates(days, calendar), [])

    def test_small_gap_skipped(self):
        days = [date(2026, 9, 29), date(2026, 9, 30)]
        self.assertEqual(_find_missing_dates(days, {}), [])


class MissingDatesInTableTests(TestCase):
    """整表级漏日检测：与逐只扫描的间隔阈值法不同，见函数注释。"""

    class Conn:
        def __init__(self, days):
            self.days = days

        def execute(self, query, params=None):
            return [(day,) for day in self.days]

    def test_single_missing_weekday_is_detected(self):
        """漏掉一个周中的交易日只造成 2 个自然日的间隔。

        逐只扫描用的 ``MAX_DATE_GAP_DAYS = 3`` 会把它当成周末跳过，
        所以整表检查必须用集合比对而不是间隔阈值（2026-10-15 就是这个形态）。
        """
        calendar = {
            date(2026, 10, 13): True,
            date(2026, 10, 14): True,
            date(2026, 10, 15): True,
            date(2026, 10, 16): True,
            date(2026, 10, 17): False,
        }
        conn = self.Conn([date(2026, 10, 13), date(2026, 10, 14), date(2026, 10, 16)])

        missing = _missing_dates_in_table(conn, 'sw_index', calendar)

        self.assertEqual(missing, ["2026-10-15"])

    def test_no_calendar_returns_empty(self):
        conn = self.Conn([date(2026, 10, 13), date(2026, 10, 16)])
        self.assertEqual(_missing_dates_in_table(conn, 'sw_index', None), [])

    def test_closed_days_not_counted(self):
        calendar = {date(2026, 10, 15): False, date(2026, 10, 16): True}
        conn = self.Conn([date(2026, 10, 13), date(2026, 10, 16)])
        self.assertEqual(_missing_dates_in_table(conn, 'sw_index', calendar), [])

    def test_dates_outside_table_range_ignored(self):
        """表开始前与结束后的空白不是漏日：前者是覆盖范围，后者是停更。"""
        calendar = {
            date(2026, 10, 1): True,    # 表开始之前
            date(2026, 10, 14): True,
            date(2026, 10, 16): True,
            date(2026, 10, 20): True,   # 表结束之后
        }
        conn = self.Conn([date(2026, 10, 14), date(2026, 10, 16)])

        missing = _missing_dates_in_table(conn, 'sw_index', calendar)

        self.assertEqual(missing, [])

    def test_cross_table_finding_carries_dates_for_repair(self):
        with patch('stocks.tasks.IntegrityScanTask._max_date', return_value=None), \
             patch('stocks.tasks.IntegrityScanTask._missing_code_summary', return_value=(0, [])), \
             patch('stocks.tasks.IntegrityScanTask._suspension_conflict_summary',
                   return_value=(0, [], [])), \
             patch('stocks.tasks.IntegrityScanTask._missing_dates_in_table',
                   return_value=['2026-10-15']):
            finding = _check_cross_table(object(), {}, date(2026, 11, 20))

        issue = next(item for item in finding['issues'] if item['code'] == 'sw_index_missing_date')
        self.assertEqual(issue['dates'], ['2026-10-15'])


class LatestOpenDayTests(TestCase):
    def test_picks_max_open(self):
        cal = {date(2026, 9, 28): True, date(2026, 9, 29): False, date(2026, 9, 30): True}
        self.assertEqual(_latest_open_day(cal), date(2026, 9, 30))

    def test_none_when_empty(self):
        self.assertIsNone(_latest_open_day(None))
        self.assertIsNone(_latest_open_day({}))

    def test_excludes_projected_days(self):
        # 投影区日期（数据源未覆盖、不可判定）不能当作最近开市日
        cal = {date(2026, 9, 30): True, date(2026, 12, 31): True}
        self.assertEqual(
            _latest_open_day(cal, {date(2026, 12, 31)}), date(2026, 9, 30)
        )

    def test_ignores_future_open_days(self):
        # 年历里带着未来开市日，不能当成「最新交易日」，否则全量误报更新不及时
        cal = {date(2026, 9, 30): True, date(2099, 12, 31): True}
        self.assertEqual(_latest_open_day(cal), date(2026, 9, 30))

    def test_none_when_only_projected_open_days(self):
        cal = {date(2026, 12, 31): True}
        self.assertIsNone(_latest_open_day(cal, {date(2026, 12, 31)}))

    def test_projected_days_reads_calendar_cache(self):
        with patch("stocks.trading_calendar.get_projected_days",
                   return_value={date(2026, 12, 31)}):
            self.assertEqual(_projected_days(), {date(2026, 12, 31)})

    def test_projected_days_empty_on_error(self):
        with patch("stocks.trading_calendar.get_projected_days",
                   side_effect=RuntimeError("boom")):
            self.assertEqual(_projected_days(), set())


class NormalizeDaysTests(TestCase):
    def test_sorted_dedup(self):
        rows = [(date(2026, 9, 30),), (date(2026, 9, 28),), (date(2026, 9, 30),)]
        self.assertEqual(_normalize_days(rows), [date(2026, 9, 28), date(2026, 9, 30)])

    def test_parses_string(self):
        self.assertEqual(_normalize_days([("2026-09-30 00:00:00",)]), [date(2026, 9, 30)])


class CheckOneTests(TestCase):
    """单股检查。用脚本化的假连接依次返回各查询结果。"""

    class Conn:
        def __init__(self, responses):
            self.responses = list(responses)
            self.calls = []

        def execute(self, sql, params=None, *a, **k):
            self.calls.append((sql, params))
            return self.responses.pop(0) if self.responses else []

    def test_missing_when_no_records(self):
        conn = self.Conn([[(0, None, None)]])
        finding = _check_one(conn, "600000", "浦发", None, None)
        self.assertEqual(finding['status'], "missing")
        self.assertEqual(finding['severity'], "failed")
        self.assertEqual(finding['issues'][0]['code'], "no_data")

    def test_passed_when_clean(self):
        # count/min/max, days, quality(5 zeros)
        conn = self.Conn([
            [(10, date(2026, 9, 1), date(2026, 9, 30))],
            [(date(2026, 9, 30),)],
            [(0, 0, 0, 0, 0)],
        ])
        self.assertIsNone(_check_one(conn, "600000", "浦发", None, None))

    def test_queries_use_final(self):
        # stock_daily 是 ReplacingMergeTree，读取必须加 FINAL 取逻辑行
        conn = self.Conn([
            [(10, date(2026, 9, 1), date(2026, 9, 30))],
            [(date(2026, 9, 30),)],
            [(0, 0, 0, 0, 0)],
        ])
        _check_one(conn, "600000", "浦发", None, None)
        for sql, _params in conn.calls:
            self.assertIn("FINAL", sql, f"查询应使用 FINAL: {sql}")

    def test_value_issues_mark_failed(self):
        conn = self.Conn([
            [(10, date(2026, 9, 1), date(2026, 9, 30))],
            [(date(2026, 9, 30),)],
            [(3, 2, 0, 1, 0)],   # bad_price=3, bad_range=2, bad_open=1
        ])
        finding = _check_one(conn, "600000", "浦发", None, None)
        self.assertEqual(finding['severity'], "failed")
        codes = {i['code'] for i in finding['issues']}
        self.assertIn("bad_price", codes)
        self.assertIn("bad_range", codes)

    def test_stale_is_warning(self):
        conn = self.Conn([
            [(10, date(2026, 1, 1), date(2026, 1, 2))],
            [(date(2026, 1, 1),), (date(2026, 1, 2),)],
            [(0, 0, 0, 0, 0)],
        ])
        finding = _check_one(conn, "600000", "浦发", None, date(2026, 9, 30))
        self.assertEqual(finding['severity'], "warning")
        self.assertEqual(finding['issues'][0]['code'], "stale")


class CheckBatchTests(SimpleTestCase):
    """批量检查：一只股票的多次读取合并为每批少量聚合查询。"""

    class Conn:
        def __init__(self, stats_rows, gap_rows=None):
            self.stats_rows = stats_rows
            self.gap_rows = gap_rows or []
            self.calls = []

        def execute(self, sql, params=None, *a, **kwargs):
            self.calls.append((sql, params, kwargs))
            if 'arrayZip' in sql:
                return self.gap_rows
            return self.stats_rows

    def test_missing_and_quality_issues_are_returned_per_code(self):
        conn = self.Conn([
            ('600000', 10, date(2026, 9, 1), date(2026, 9, 30),
             2, 1, 0, 0, 0),
            ('600002', 5, date(2026, 9, 1), date(2026, 9, 30),
             0, 0, 0, 0, 0),
        ], [
            ('600000', []),
            ('600002', []),
        ])

        findings = _check_batch(
            conn,
            ['600000', '600001', '600002'],
            {'600000': 'A', '600001': 'B', '600002': 'C'},
            None,
            None,
        )
        by_code = {finding['code']: finding for finding in findings}

        self.assertEqual(set(by_code), {'600000', '600001'})
        self.assertEqual(by_code['600000']['severity'], 'failed')
        self.assertIn('bad_price', {i['code'] for i in by_code['600000']['issues']})
        self.assertIn('bad_range', {i['code'] for i in by_code['600000']['issues']})
        self.assertEqual(by_code['600001']['status'], 'missing')
        self.assertEqual(by_code['600001']['issues'][0]['code'], 'no_data')

    def test_gap_rows_are_filtered_by_trading_calendar(self):
        conn = self.Conn(
            [('600000', 2, date(2026, 9, 28), date(2026, 10, 9),
              0, 0, 0, 0, 0)],
            [('600000', [(date(2026, 9, 28), date(2026, 10, 9), 11)])],
        )
        calendar = {
            date(2026, 9, 29): True,
            date(2026, 9, 30): True,
            date(2026, 10, 1): False,
        }

        findings = _check_batch(
            conn, ['600000'], {'600000': 'A'}, calendar, None
        )

        self.assertEqual(len(findings), 1)
        issue = findings[0]['issues'][0]
        self.assertEqual(issue['code'], 'date_gap')
        self.assertEqual(issue['dates'], ['2026-09-29', '2026-09-30'])

    def test_batch_queries_use_final_and_cap_clickhouse_threads(self):
        conn = self.Conn(
            [('600000', 1, date(2026, 9, 30), date(2026, 9, 30),
              0, 0, 0, 0, 0)],
            [('600000', [])],
        )

        _check_batch(conn, ['600000'], {'600000': 'A'}, {}, None)

        self.assertEqual(len(conn.calls), 2)
        for sql, _params, kwargs in conn.calls:
            self.assertIn('FINAL', sql)
            self.assertEqual(kwargs['settings']['max_threads'], 2)


class ScanBatchRuntimeTests(TestCase):
    """扫描阶段应按批次调用批量检查，并按股票数推进进度。"""

    def tearDown(self):
        IntegrityScanTask._ctrl['state'].update({
            'running': False,
            'run_id': None,
            'thread': None,
            'status': 'success',
            'stage': 'done',
        })
        IntegrityScanTask._ctrl['thread'] = None
        IntegrityScanTask._ctrl['stop_event'].clear()

    def test_run_scan_processes_codes_in_configured_batches(self):
        run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_QUEUED)
        batches = []

        def check_batch(conn, codes, name_map, calendar, latest_open, *args, **kwargs):
            batches.append(tuple(codes))
            if codes[0] == '600000':
                return [{
                    'code': '600000',
                    'name': 'A',
                    'status': 'partial',
                    'severity': 'failed',
                    'total_records': 1,
                    'last_date': '2026-09-30',
                    'issues': [{'code': 'bad_price', 'message': 'bad'}],
                }]
            return []

        codes = ['600000', '600001', '600002', '600003', '600004']
        with patch.object(IntegrityScanTask, 'DEFAULT_SCAN_BATCH_SIZE', 2), \
             patch.object(IntegrityScanTask, 'DEFAULT_SCAN_WORKERS', 1), \
             patch.object(IntegrityScanTask, 'get_conn', lambda: object()), \
             patch.object(IntegrityScanTask, 'put_conn', lambda conn: None), \
             patch.object(IntegrityScanTask, '_load_calendar_dates', return_value={}), \
             patch.object(IntegrityScanTask, '_check_cross_table', return_value=None), \
             patch.object(IntegrityScanTask, '_check_batch', side_effect=check_batch):
            IntegrityScanTask.run_scan(run.id, codes, {code: code for code in codes})

        run.refresh_from_db()
        self.assertEqual(sorted(batches), [
            ('600000', '600001'),
            ('600002', '600003'),
            ('600004',),
        ])
        self.assertEqual(run.checked, 5)
        self.assertEqual(run.passed, 4)
        self.assertEqual(run.failed, 1)


class ScanRunPersistenceTests(TestCase):
    """一次巡检落库后，汇总与明细都写对。"""

    def test_persist_summary_and_findings(self):
        run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_QUEUED)

        def check_batch(conn, codes, name_map, calendar, latest_open, *args, **kwargs):
            if '600000' not in codes:
                return []
            return [{
                'code': '600000',
                'name': 'A',
                'status': 'missing',
                'severity': 'failed',
                'total_records': 0,
                'last_date': '',
                'issues': [{'code': 'no_data', 'message': '没有找到日数据记录'}],
            }]

        with patch.object(IntegrityScanTask, 'get_conn', lambda: object()), \
             patch.object(IntegrityScanTask, 'put_conn', lambda c: None), \
             patch.object(IntegrityScanTask, '_load_calendar_dates', return_value=None), \
             patch.object(IntegrityScanTask, '_check_batch', side_effect=check_batch):
            IntegrityScanTask.run_scan(run.id, ['600000', '600001'], {'600000': 'A', '600001': 'B'})

        run.refresh_from_db()
        self.assertEqual(run.status, IntegrityRun.STATUS_SUCCESS)
        self.assertEqual(run.checked, 2)
        self.assertEqual(run.passed, 1)
        self.assertEqual(run.failed, 1)   # 600000 无数据 -> failed
        self.assertEqual(run.warning, 0)

        findings = IntegrityFinding.objects.filter(run=run)
        self.assertEqual(findings.count(), 1)
        self.assertEqual(findings.first().code, '600000')
        self.assertEqual(json.loads(findings.first().issues)[0]['code'], 'no_data')


class ScanProgressRuntimeTests(TestCase):
    """阶段顺序、摘要合并和并发计数。"""

    def tearDown(self):
        IntegrityScanTask._ctrl['state'].update({
            'running': False,
            'run_id': None,
            'thread': None,
            'status': 'success',
            'stage': 'done',
        })
        IntegrityScanTask._ctrl['thread'] = None
        IntegrityScanTask._ctrl['stop_event'].clear()

    def test_stage_order_and_summary_merge(self):
        run = IntegrityRun.objects.create(
            trigger='manual',
            status=IntegrityRun.STATUS_QUEUED,
            summary=json.dumps({'existing': 'keep'}),
        )
        observed = []

        def cross_table(conn, calendar, latest_open):
            observed.append(IntegrityScanTask._ctrl['state']['stage'])
            return None

        def check_batch(conn, codes, name_map, calendar, latest_open, *args, **kwargs):
            observed.append(IntegrityScanTask._ctrl['state']['stage'])
            return []

        with patch.object(IntegrityScanTask, 'get_conn', lambda: object()), \
             patch.object(IntegrityScanTask, 'put_conn', lambda conn: None), \
             patch.object(IntegrityScanTask, '_load_calendar_dates', return_value={}), \
             patch.object(IntegrityScanTask, '_check_cross_table', side_effect=cross_table), \
             patch.object(IntegrityScanTask, '_check_batch', side_effect=check_batch):
            IntegrityScanTask.run_scan(run.id, ['600000'], {'600000': 'A'})

        run.refresh_from_db()
        summary = json.loads(run.summary)
        self.assertEqual(observed, ['cross_table', 'scanning'])
        self.assertEqual(summary['existing'], 'keep')
        self.assertEqual(summary['final_stage'], 'done')
        self.assertTrue(summary['dataset_checked'])
        self.assertIn('preparing', summary['stage_timings'])
        self.assertIn('cross_table', summary['stage_timings'])
        self.assertIn('scanning', summary['stage_timings'])
        self.assertIn('summarizing', summary['stage_timings'])

    def test_parallel_workers_do_not_lose_counts(self):
        run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_QUEUED)
        codes = [f'{index:06d}' for index in range(200)]

        with patch.object(IntegrityScanTask, 'DEFAULT_SCAN_BATCH_SIZE', 50), \
             patch.object(IntegrityScanTask, 'DEFAULT_SCAN_WORKERS', 2), \
             patch.object(IntegrityScanTask, 'get_conn', lambda: object()), \
             patch.object(IntegrityScanTask, 'put_conn', lambda conn: None), \
             patch.object(IntegrityScanTask, '_load_calendar_dates', return_value={}), \
             patch.object(IntegrityScanTask, '_check_cross_table', return_value=None), \
             patch.object(IntegrityScanTask, '_check_batch', return_value=[]):
            IntegrityScanTask.run_scan(run.id, codes, {})

        run.refresh_from_db()
        self.assertEqual(run.checked, 200)
        self.assertEqual(run.passed, 200)
        self.assertEqual(run.errors, 0)


class ScanApiTests(TestCase):
    """接口层：历史列表 / 明细 / 导出 / 趋势。"""

    def setUp(self):
        finished = timezone.now()
        self.run = IntegrityRun.objects.create(
            trigger='manual', status=IntegrityRun.STATUS_SUCCESS,
            total=3, checked=3, passed=1, warning=1, failed=1,
            started=finished - timedelta(seconds=90), finished=finished,
        )
        IntegrityFinding.objects.create(
            run=self.run, code='600002', name='B', status='partial',
            severity='failed', total_records=5, last_date='2026-09-30',
            issues=json.dumps([{'code': 'bad_price', 'message': '价格异常'}], ensure_ascii=False),
        )

    def test_runs_list(self):
        resp = self.client.get('/api/stocks/integrity/runs')
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertTrue(data['success'])
        self.assertEqual(len(data['items']), 1)
        item = data['items'][0]
        self.assertEqual(item['run_id'], self.run.id)
        self.assertEqual(item['display_status'], 'success')
        self.assertEqual(item['stage'], 'done')
        self.assertEqual(item['overall_progress'], 100.0)
        self.assertEqual(item['pass_rate'], 33.3)
        self.assertIsNotNone(item['elapsed_seconds'])

    def test_run_detail(self):
        resp = self.client.get(f'/api/stocks/integrity/runs/{self.run.id}')
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data['total'], 1)
        self.assertEqual(data['items'][0]['code'], '600002')
        self.assertEqual(data['items'][0]['issues'][0]['code'], 'bad_price')

    def test_run_detail_404(self):
        resp = self.client.get('/api/stocks/integrity/runs/999999')
        self.assertEqual(resp.status_code, 404)

    def test_export_csv(self):
        resp = self.client.get(f'/api/stocks/integrity/runs/{self.run.id}/export')
        self.assertEqual(resp.status_code, 200)
        content = resp.content.decode('utf-8')
        self.assertIn('股票代码', content)
        self.assertIn('600002', content)
        self.assertIn('价格异常', content)

    def test_trend(self):
        resp = self.client.get('/api/stocks/integrity/trend')
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(len(data['items']), 1)
        # 3 检查中 1 通过 -> 33.33%
        self.assertEqual(data['items'][0]['pass_rate'], 33.33)

    def test_scan_status_returns_idle_when_none(self):
        resp = self.client.get('/api/stocks/integrity/scan/current')
        self.assertEqual(resp.status_code, 200)
        self.assertFalse(resp.json()['data']['running'])


class ScanStatusSnapshotTests(TestCase):
    def tearDown(self):
        IntegrityScanTask._ctrl['state'].update({
            'running': False,
            'run_id': None,
            'status': 'success',
            'stage': 'done',
        })
        IntegrityScanTask._ctrl['thread'] = None
        IntegrityScanTask._ctrl['stop_event'].clear()

    def test_abandoned_running_run_is_reported_interrupted(self):
        run = IntegrityRun.objects.create(
            trigger='manual',
            status=IntegrityRun.STATUS_RUNNING,
            total=100,
            checked=20,
            passed=20,
            started=timezone.now() - timedelta(seconds=30),
            summary=json.dumps({
                'final_stage': 'scanning',
                'stage_timings': {
                    'scanning': {
                        'started_at': (timezone.now() - timedelta(seconds=20)).isoformat(),
                        'ended_at': None,
                    }
                },
            }),
        )
        response = self.client.get('/api/stocks/integrity/scan/current')
        data = response.json()['data']
        self.assertEqual(data['run_id'], run.id)
        self.assertEqual(data['display_status'], 'interrupted')
        self.assertFalse(data['running'])
        self.assertIsNone(data['eta_seconds'])
        self.assertTrue(data['stale'])

    def test_latest_completed_run_wins_over_older_abandoned_run(self):
        IntegrityRun.objects.create(
            trigger='manual',
            status=IntegrityRun.STATUS_RUNNING,
            total=100,
            checked=20,
        )
        latest = IntegrityRun.objects.create(
            trigger='manual',
            status=IntegrityRun.STATUS_SUCCESS,
            total=100,
            checked=100,
            passed=100,
        )

        response = self.client.get('/api/stocks/integrity/scan/current')
        data = response.json()['data']

        self.assertEqual(data['run_id'], latest.id)
        self.assertEqual(data['display_status'], 'success')

    def test_active_in_memory_run_returns_live_snapshot(self):
        now = timezone.now()
        IntegrityScanTask._ctrl['state'].update({
            'run_id': 99,
            'running': True,
            'stopping': False,
            'status': IntegrityRun.STATUS_RUNNING,
            'stage': 'scanning',
            'stage_started_at': (now - timedelta(seconds=20)).isoformat(),
            'stage_timings': {},
            'total': 100,
            'checked': 20,
            'passed': 20,
            'warning': 0,
            'failed': 0,
            'errors': 0,
            'message': '正在扫描股票',
            'started_at': now - timedelta(seconds=30),
            'ended_at': None,
        })
        response = self.client.get('/api/stocks/integrity/scan/current')
        data = response.json()['data']
        self.assertTrue(data['running'])
        self.assertEqual(data['display_status'], 'running')
        self.assertGreater(data['eta_seconds'], 0)


class AlertTests(TestCase):
    """巡检结束后的阻断级告警：只在有 failed 时发，且发送失败不影响调用方。"""

    def _run(self):
        run = IntegrityRun.objects.create(
            trigger='schedule', status=IntegrityRun.STATUS_SUCCESS,
            total=2, checked=2, passed=1, failed=1, warning=0,
        )
        IntegrityFinding.objects.create(
            run=run, code='600000', name='A', status='partial', severity='failed',
            total_records=1, last_date='2026-09-30', issues='[]',
        )
        return run

    def test_alert_sent_when_blocking(self):
        run = self._run()
        with patch("stocks.notifications.send_alert") as mock_alert:
            IntegrityScanTask._alert_blocking_findings(run)
        self.assertTrue(mock_alert.called)
        args, kwargs = mock_alert.call_args
        self.assertIn('600000', args[1])

    def test_no_alert_when_only_warnings(self):
        run = IntegrityRun.objects.create(
            trigger='schedule', status=IntegrityRun.STATUS_SUCCESS,
            total=1, checked=1, passed=0, failed=0, warning=1,
        )
        IntegrityFinding.objects.create(
            run=run, code='600001', name='B', status='partial', severity='warning',
            total_records=1, last_date='2026-09-30', issues='[]',
        )
        with patch("stocks.notifications.send_alert") as mock_alert:
            IntegrityScanTask._alert_blocking_findings(run)
        self.assertFalse(mock_alert.called)

    def test_alert_failure_does_not_raise(self):
        run = self._run()
        with patch("stocks.notifications.send_alert", side_effect=RuntimeError("net down")):
            IntegrityScanTask._alert_blocking_findings(run)   # 不应抛出


class CrossTableCheckTests(TestCase):
    """跨表一致性检查：按 SQL 文本里的表名分发结果。"""

    class Conn:
        def __init__(self, max_dates=None, missing=None):
            self.max_dates = max_dates or {}
            self.missing = missing or {}
            self.calls = []

        def execute(self, sql, params=None, *a, **k):
            self.calls.append(sql)
            # 精确匹配整条 SQL，避免 stock_daily 前缀撞上 stock_daily_qfq_v
            normalized = sql.strip()
            for table, value in self.max_dates.items():
                if normalized == f"SELECT max(date) FROM {table}":
                    return [(value,)] if value is not None else [(None,)]
            for table, codes in self.missing.items():
                if f"DISTINCT code FROM {table}" in sql:
                    if normalized.startswith('SELECT count()'):
                        return [(len(codes),)]
                    if 'LIMIT 1000' in sql:
                        codes = codes[:1000]
                    return [(c,) for c in codes]
            return []

    def test_all_clean_returns_none(self):
        conn = self.Conn(
            max_dates={
                'stock_daily': date(2026, 9, 30),
                'stock_daily_qfq_v': date(2026, 9, 30),
                'stock_daily_hfq_v': date(2026, 9, 30),
            },
            missing={'sw_industry_stocks': [], 'stock_index': []},
        )
        self.assertIsNone(_check_cross_table(conn, None, date(2026, 9, 30)))

    def test_future_data_is_failed(self):
        conn = self.Conn(
            max_dates={
                'stock_daily': date(2026, 10, 5),   # 超过最新交易日
                'stock_daily_qfq_v': date(2026, 9, 30),
                'stock_daily_hfq_v': date(2026, 9, 30),
            },
            missing={},
        )
        finding = _check_cross_table(conn, None, date(2026, 9, 30))
        self.assertEqual(finding['severity'], 'failed')
        self.assertEqual(finding['code'], '__dataset__')
        self.assertIn('future_data', {i['code'] for i in finding['issues']})

    def test_adjustment_coverage_is_warning(self):
        conn = self.Conn(
            max_dates={
                'stock_daily': date(2026, 9, 30),
                'stock_daily_qfq_v': date(2026, 9, 20),  # 早于基表
                'stock_daily_hfq_v': date(2026, 9, 30),
            },
            missing={},
        )
        finding = _check_cross_table(conn, None, None)  # 无日历，跳过未来数据
        self.assertEqual(finding['severity'], 'warning')
        self.assertIn('adjustment_coverage_short', {i['code'] for i in finding['issues']})

    def test_stale_factor_table_is_reported(self):
        # 视图日期跟着基表走，因子表停更只能单独比
        conn = self.Conn(
            max_dates={
                'stock_daily': date(2026, 9, 30),
                'stock_daily_qfq_v': date(2026, 9, 30),
                'stock_daily_hfq_v': date(2026, 9, 30),
                'fq_factor': date(2026, 7, 2),
            },
            missing={},
        )
        finding = _check_cross_table(conn, None, None)
        self.assertEqual(finding['severity'], 'warning')
        self.assertIn('factor_stale', {i['code'] for i in finding['issues']})

    def test_stale_etf_and_index_daily_is_reported(self):
        # 这两张表不在逐只扫描的代码池里，只能靠数据集级时效检查兜底
        conn = self.Conn(
            max_dates={
                'stock_daily': date(2026, 9, 30),
                'stock_daily_qfq_v': date(2026, 9, 30),
                'stock_daily_hfq_v': date(2026, 9, 30),
                'etf_daily': date(2026, 9, 25),
                'index_daily': date(2026, 9, 26),
            },
            missing={},
        )
        finding = _check_cross_table(conn, None, None)
        codes = {i['code'] for i in finding['issues']}
        self.assertIn('etf_daily_stale', codes)
        self.assertIn('index_daily_stale', codes)
        self.assertEqual(finding['severity'], 'warning')

    def test_recent_etf_and_index_daily_is_clean(self):
        conn = self.Conn(
            max_dates={
                'stock_daily': date(2026, 9, 30),
                'stock_daily_qfq_v': date(2026, 9, 30),
                'stock_daily_hfq_v': date(2026, 9, 30),
                'etf_daily': date(2026, 9, 30),
                'index_daily': date(2026, 9, 29),
            },
            missing={},
        )
        self.assertIsNone(_check_cross_table(conn, None, None))

    def test_industry_and_index_missing(self):
        conn = self.Conn(
            max_dates={
                'stock_daily': date(2026, 9, 30),
                'stock_daily_qfq_v': date(2026, 9, 30),
                'stock_daily_hfq_v': date(2026, 9, 30),
            },
            missing={'sw_industry_stocks': ['600010', '600011', '600012'],
                     'stock_index': ['600020', '600021', '600022', '600023', '600024']},
        )
        finding = _check_cross_table(conn, None, None)
        codes = {i['code'] for i in finding['issues']}
        self.assertIn('industry_missing_data', codes)
        self.assertIn('index_missing_data', codes)
        # 应带回具体代码，供修复定位
        industry = next(i for i in finding['issues'] if i['code'] == 'industry_missing_data')
        self.assertEqual(industry['codes'], ['600010', '600011', '600012'])
        self.assertEqual(finding['severity'], 'warning')

    def test_index_check_uses_stock_universe_and_reports_full_count(self):
        sample = [f"600{i:03d}" for i in range(1000)]
        conn = self.Conn(
            max_dates={
                'stock_daily': date(2026, 9, 30),
                'stock_daily_qfq_v': date(2026, 9, 30),
                'stock_daily_hfq_v': date(2026, 9, 30),
            },
            missing={
                'sw_industry_stocks': [],
                'stock_index': sample + [f"688{i:03d}" for i in range(200)],
            },
        )

        finding = _check_cross_table(conn, None, None)

        index = next(i for i in finding['issues'] if i['code'] == 'index_missing_data')
        self.assertEqual(index['count'], 1200)
        self.assertEqual(len(index['codes']), 1000)
        self.assertTrue(index['codes_truncated'])
        self.assertIn('1200 只', index['message'])
        index_queries = [sql for sql in conn.calls if 'FROM stock_index' in sql]
        self.assertTrue(index_queries)
        self.assertTrue(all('DISTINCT code FROM stock_info' in sql for sql in index_queries))


class CrossTableInRunTests(TestCase):
    """跨表 finding 作为一条特殊记录写入某次运行。"""

    def test_dataset_finding_persisted(self):
        run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_QUEUED)

        class Conn:
            def execute(self, sql, params=None, *a, **k):
                normalized = sql.strip()
                if normalized == "SELECT max(date) FROM stock_daily":
                    return [(date(2026, 10, 5),)]     # 基表含未来数据
                if normalized.startswith("SELECT max(date) FROM"):
                    return [(date(2026, 9, 30),)]
                return [(0,)]

        with patch.object(IntegrityScanTask, 'get_conn', lambda: Conn()), \
             patch.object(IntegrityScanTask, 'put_conn', lambda c: None), \
             patch.object(IntegrityScanTask, '_load_calendar_dates',
                          return_value={date(2026, 9, 30): True}), \
             patch.object(IntegrityScanTask, '_check_batch', return_value=[]):
            IntegrityScanTask.run_scan(run.id, ['600000'], {'600000': 'A'})

        findings = IntegrityFinding.objects.filter(run=run)
        self.assertTrue(findings.filter(code='__dataset__').exists())
        run.refresh_from_db()
        self.assertIn('dataset_issue_count', json.loads(run.summary))


class ShutdownRaceTests(TestCase):
    """进程关闭时 executor.submit 抛 RuntimeError：运行应记为失败而非成功。"""

    def test_submit_after_shutdown_marks_run_failed(self):
        run = IntegrityRun.objects.create(trigger='schedule', status=IntegrityRun.STATUS_QUEUED)

        class ShutdownExecutor:
            def __init__(self, *args, **kwargs):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def submit(self, *args, **kwargs):
                raise RuntimeError(
                    "cannot schedule new futures after interpreter shutdown")

        class Conn:
            def execute(self, sql, params=None, *a, **k):
                return [(0,)]

        with patch.object(IntegrityScanTask, 'get_conn', lambda: Conn()), \
             patch.object(IntegrityScanTask, 'put_conn', lambda c: None), \
             patch.object(IntegrityScanTask, '_load_calendar_dates', return_value=None), \
             patch.object(IntegrityScanTask, '_check_batch', return_value=[]), \
             patch.object(IntegrityScanTask, 'ThreadPoolExecutor', ShutdownExecutor):
            IntegrityScanTask.run_scan(run.id, ['600000'], {'600000': 'A'})

        run.refresh_from_db()
        summary = json.loads(run.summary)
        self.assertEqual(summary['final_stage'], 'scanning')
        self.assertEqual(run.status, IntegrityRun.STATUS_FAILED)
        self.assertTrue(summary['failure_message'])


class RepairApiTests(TestCase):
    """修复接口：默认 dry_run、404、参数校验。"""

    def setUp(self):
        self.run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_SUCCESS)
        IntegrityFinding.objects.create(
            run=self.run, code='600000', name='A', status='partial', severity='warning',
            total_records=1, last_date='2026-09-20', issues='[]',
        )

    def test_default_is_dry_run(self):
        with patch('stocks.integrity_repair.build_repair_tasks',
                   return_value={'generated': 1, 'skipped_duplicate': 0,
                                 'skipped_no_range': 0, 'skipped_dataset': 0,
                                 'total': 1, 'dry_run': True, 'end_date': '20260930'}) as m:
            resp = self.client.post(f'/api/stocks/integrity/runs/{self.run.id}/repair',
                                    data=json.dumps({}), content_type='application/json')
        self.assertEqual(resp.status_code, 200)
        self.assertTrue(resp.json()['success'])
        # 未显式传 dry_run 时应为 True
        self.assertTrue(m.call_args.kwargs['dry_run'])

    def test_explicit_false_enqueues(self):
        with patch('stocks.integrity_repair.build_repair_tasks',
                   return_value={'generated': 2, 'skipped_duplicate': 0,
                                 'skipped_no_range': 0, 'skipped_dataset': 0,
                                 'total': 2, 'dry_run': False, 'end_date': '20260930'}) as m:
            resp = self.client.post(f'/api/stocks/integrity/runs/{self.run.id}/repair',
                                    data=json.dumps({'dry_run': False}),
                                    content_type='application/json')
        self.assertEqual(resp.status_code, 200)
        self.assertFalse(m.call_args.kwargs['dry_run'])

    def test_run_not_found(self):
        resp = self.client.post('/api/stocks/integrity/runs/999999/repair',
                                data=json.dumps({}), content_type='application/json')
        self.assertEqual(resp.status_code, 404)

    def test_codes_must_be_list(self):
        resp = self.client.post(f'/api/stocks/integrity/runs/{self.run.id}/repair',
                                data=json.dumps({'codes': '600000'}),
                                content_type='application/json')
        self.assertEqual(resp.status_code, 400)

    def test_explicit_false_starts_sw_index_gap_repair(self):
        IntegrityFinding.objects.create(
            run=self.run, code='__dataset__', name='数据集一致性', status='partial',
            severity='warning', total_records=0, last_date='',
            issues=json.dumps([{
                'code': 'sw_index_missing_date',
                'dates': ['2026-10-15'],
            }]),
        )
        repair_result = {
            'generated': 0, 'skipped_duplicate': 0, 'skipped_no_range': 0,
            'skipped_dataset': 1, 'total': 0, 'dry_run': False,
            'end_date': '20261120', 'sw_index_repair_required': True,
            'sw_index_missing_dates': ['2026-10-15'],
        }
        with patch('stocks.integrity_repair.build_repair_tasks', return_value=repair_result), \
             patch('stocks.tasks.sw_akshare_update.start_gap_repair',
                   return_value={'started': True, 'dates': ['2026-10-15'],
                                 'message': '已启动申万缺口修复'}) as start_gap:
            resp = self.client.post(
                f'/api/stocks/integrity/runs/{self.run.id}/repair',
                data=json.dumps({'dry_run': False}),
                content_type='application/json',
            )

        self.assertEqual(resp.status_code, 200)
        self.assertTrue(resp.json()['sw_index_repair']['started'])
        start_gap.assert_called_once_with(['2026-10-15'])

    def test_dry_run_does_not_start_sw_index_gap_repair(self):
        repair_result = {
            'generated': 0, 'skipped_duplicate': 0, 'skipped_no_range': 0,
            'skipped_dataset': 1, 'total': 0, 'dry_run': True,
            'end_date': '20261120', 'sw_index_repair_required': True,
            'sw_index_missing_dates': ['2026-10-15'],
        }
        with patch('stocks.integrity_repair.build_repair_tasks', return_value=repair_result), \
             patch('stocks.tasks.sw_akshare_update.start_gap_repair') as start_gap:
            resp = self.client.post(
                f'/api/stocks/integrity/runs/{self.run.id}/repair',
                data=json.dumps({'dry_run': True}),
                content_type='application/json',
            )

        self.assertEqual(resp.status_code, 200)
        self.assertFalse(resp.json()['sw_index_repair']['started'])
        start_gap.assert_not_called()


class ScanErrorCountingTests(TestCase):
    """检查抛异常时应计入 errors，而不是被当成 passed。"""

    def test_exception_counted_as_error(self):
        run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_QUEUED)

        def boom(conn, codes, name_map, calendar, latest_open, *args, **kwargs):
            raise RuntimeError("clickhouse down")

        with patch.object(IntegrityScanTask, 'get_conn', lambda: object()), \
             patch.object(IntegrityScanTask, 'put_conn', lambda c: None), \
             patch.object(IntegrityScanTask, '_load_calendar_dates', return_value=None), \
             patch.object(IntegrityScanTask, '_check_batch', side_effect=boom):
            IntegrityScanTask.run_scan(run.id, ['600000', '600001'], {'600000': 'A', '600001': 'B'})

        run.refresh_from_db()
        self.assertEqual(run.checked, 2)
        self.assertEqual(run.errors, 2)
        self.assertEqual(run.passed, 0)   # 异常不再被算成通过


class SilentFailureTests(TestCase):
    """批次异常必须带回错误原因，不能把「没查成」静默记成一次空结果的失败。

    回归自 run#54：ClickHouse 未启动时 5579 项检查全部抛异常，summary 里
    ``failure_message`` 却是 null，明细表 0 条，界面显示「本次巡检没有发现问题」。
    """

    def tearDown(self):
        IntegrityScanTask._ctrl['state'].update({
            'running': False,
            'run_id': None,
            'status': IntegrityRun.STATUS_SUCCESS,
            'stage': 'done',
        })
        IntegrityScanTask._ctrl['thread'] = None
        IntegrityScanTask._ctrl['stop_event'].clear()

    def _run_with_batch_error(self, codes, message):
        run = IntegrityRun.objects.create(
            trigger='manual', status=IntegrityRun.STATUS_QUEUED
        )

        def boom(conn, batch, name_map, calendar, latest_open, *args, **kwargs):
            raise RuntimeError(message)

        with patch.object(IntegrityScanTask, 'get_conn', lambda: object()), \
             patch.object(IntegrityScanTask, 'put_conn', lambda c: None), \
             patch.object(IntegrityScanTask, '_load_calendar_dates', return_value=None), \
             patch.object(IntegrityScanTask, '_check_cross_table', return_value=None), \
             patch.object(IntegrityScanTask, '_check_batch', side_effect=boom):
            IntegrityScanTask.run_scan(
                run.id, codes, {code: code for code in codes}
            )
        run.refresh_from_db()
        return run, json.loads(run.summary or '{}')

    def test_all_batches_failed_writes_reason_with_first_error(self):
        run, summary = self._run_with_batch_error(
            ['600000', '600001', '600002'],
            'Code: 210. Connection refused (localhost:9000)',
        )

        self.assertEqual(run.status, IntegrityRun.STATUS_FAILED)
        self.assertEqual(run.errors, 3)
        reason = summary.get('failure_message')
        self.assertTrue(reason, 'failed 运行必须写入 failure_message')
        self.assertIn('3/3', reason)
        self.assertIn('Connection refused', reason)
        self.assertIn('RuntimeError', reason)

    def test_snapshot_message_exposes_failure_reason(self):
        from stocks.integrity_scan_progress import snapshot_from_run

        run, _summary = self._run_with_batch_error(
            ['600000'], 'Code: 210. Connection refused (localhost:9000)'
        )
        snapshot = snapshot_from_run(run)
        self.assertEqual(snapshot['errors'], 1)
        self.assertIn('Connection refused', snapshot['message'])

    def test_scan_failure_reason_without_errors_is_explicit(self):
        reason = IntegrityScanTask.scan_failure_reason(0, 0, [])
        self.assertIn('未产生任何检查结果', reason)

    def test_scan_failure_reason_skips_blank_samples(self):
        reason = IntegrityScanTask.scan_failure_reason(
            2, 10, ['', 'NetworkError: connection reset']
        )
        self.assertIn('2/10', reason)
        self.assertIn('NetworkError: connection reset', reason)


class AlertErrorTests(TestCase):
    """有检查失败（errors）时也应告警。"""

    def test_alert_sent_when_errors(self):
        run = IntegrityRun.objects.create(
            trigger='schedule', status=IntegrityRun.STATUS_SUCCESS,
            total=2, checked=2, passed=0, failed=0, warning=0, errors=2,
        )
        with patch("stocks.notifications.send_alert") as mock_alert:
            IntegrityScanTask._alert_blocking_findings(run)
        self.assertTrue(mock_alert.called)
        self.assertEqual(mock_alert.call_args.kwargs['extra']['errors'], 2)


class StartScanGuardTests(TestCase):
    """重复启动保护：占位后第二次 start 应返回 already_running。"""

    def tearDown(self):
        IntegrityScanTask._ctrl['state']['running'] = False
        IntegrityScanTask._ctrl['state']['run_id'] = None
        IntegrityScanTask._ctrl['thread'] = None
        IntegrityScanTask._ctrl['stop_event'].clear()

    def test_second_start_returns_already_running(self):
        with patch.object(IntegrityScanTask, 'run_scan', lambda *a, **k: None), \
             patch('global_config.stock_info.StockInfo.get_all_stocks',
                   return_value=[{'code': '600000'}]):
            first = IntegrityScanTask.start_scan()
            second = IntegrityScanTask.start_scan()
        self.assertTrue(first['started'])
        self.assertFalse(second['started'])
        self.assertTrue(second.get('already_running'))


class FinalStatusTests(SimpleTestCase):
    """巡检状态判定：空跑与大面积报错不能记成功。"""

    def test_all_checked_succeeds(self):
        self.assertEqual(final_status(False, True, 4800, 4800, 0), 'success')

    def test_empty_run_fails(self):
        # 股票列表取数失败返回空列表时曾经记成功
        self.assertEqual(final_status(False, True, 0, 0, 0), 'failed')

    def test_no_checked_but_total_fails(self):
        self.assertEqual(final_status(False, True, 4800, 0, 0), 'failed')

    def test_high_error_ratio_fails(self):
        self.assertEqual(final_status(False, True, 100, 100, 50), 'failed')

    def test_low_error_ratio_succeeds(self):
        self.assertEqual(final_status(False, True, 1000, 1000, 5), 'success')

    def test_stopped_wins(self):
        self.assertEqual(final_status(True, True, 4800, 100, 0), 'stopped')

    def test_interrupted_fails(self):
        self.assertEqual(final_status(False, False, 4800, 100, 0), 'failed')


class EmptyStockListRunTests(TestCase):
    """股票基准列表为空时，任务必须失败并说明没有实际执行巡检。"""

    def tearDown(self):
        IntegrityScanTask._ctrl['state'].update({
            'running': False,
            'run_id': None,
            'status': IntegrityRun.STATUS_SUCCESS,
            'stage': 'done',
        })
        IntegrityScanTask._ctrl['thread'] = None
        IntegrityScanTask._ctrl['stop_event'].clear()

    def test_empty_stock_list_has_failure_message(self):
        with patch(
            'global_config.stock_info.StockInfo.get_all_stocks',
            return_value=[],
        ):
            result = IntegrityScanTask.integrity_scan_job()

        run = IntegrityRun.objects.latest('id')
        summary = json.loads(run.summary)
        self.assertEqual(run.status, IntegrityRun.STATUS_FAILED)
        self.assertEqual(summary['failure_message'], '股票列表为空，未执行巡检')
        self.assertIn('股票列表为空，未执行巡检', result)
