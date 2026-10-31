"""CSV 数据体检：格式标准化、异常定位、批量执行和 API 契约。"""

import csv
import json
import tempfile
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase
from django.utils import timezone

from stocks.models import IntegrityFinding, IntegrityRun
from stocks.tasks import CsvInspectionTask
from stocks.tasks.CsvInspectionTask import _eta_seconds, inspect_csv_file, run_csv_inspection


HEADER = ['code', 'date', 'open', 'close', 'high', 'low', 'volume', 'amount', 'turnover']


def write_csv(path: Path, rows, header=None):
    with path.open('w', encoding='utf-8-sig', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow(header or HEADER)
        writer.writerows(rows)


def issue_map(result):
    return {issue['code']: issue for issue in result['issues']}


class CsvInspectionProgressTests(SimpleTestCase):
    def test_eta_accepts_aware_stage_time_when_project_time_is_naive(self):
        started = timezone.make_aware(timezone.now() - timedelta(seconds=20))

        eta = _eta_seconds('scanning', checked=20, total=100, stage_started_at=started)

        self.assertIsNotNone(eta)
        self.assertGreater(eta, 0)


class InspectCsvFileTests(SimpleTestCase):
    def test_clean_file_passes_and_reports_last_date(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / '600000.csv'
            write_csv(path, [
                ['600000', '2026-01-05', '10', '10.5', '11', '9.5', '1000', '10500', '0.1'],
                ['600000', '2026-01-06', '10.5', '11', '11.2', '10.4', '1200', '13200', '0.12'],
            ])

            result = inspect_csv_file(path, expected_code='600000')

        self.assertEqual(result['status'], 'passed')
        self.assertTrue(result['format_ok'])
        self.assertEqual(result['total_records'], 2)
        self.assertEqual(result['last_date'], '2026-01-06')
        self.assertEqual(result['issues'], [])

    def test_headers_code_date_and_numeric_values_are_normalized(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / '600000.csv'
            header = [' Code ', 'DATE', 'Open', 'Close', 'High', 'Low', 'Volume', 'Amount', 'Turnover']
            write_csv(path, [
                ['600000.0', '20260105', '10', '10.5', '11', '9.5', '"1,000"', '10,500', '0.1'],
            ], header=header)

            result = inspect_csv_file(path, expected_code='600000')

        self.assertEqual(result['status'], 'passed')
        self.assertTrue(result['format_ok'])
        self.assertEqual(result['last_date'], '2026-01-05')

    def test_numeric_only_normalization_counts_changed_record(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / '600000.csv'
            write_csv(path, [
                ['600000', '2026-01-05', '10', '10.5', '11', '9.5', '"1,000"', '10,500', '10%'],
            ])

            result = inspect_csv_file(path, expected_code='600000')

        self.assertEqual(result['status'], 'passed')
        self.assertEqual(result['normalized_fields']['numeric'], 3)
        self.assertEqual(result['standardized_records'], 1)

    def test_invalid_values_include_row_field_raw_value_and_expected_rule(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / '600000.csv'
            write_csv(path, [
                ['600000', '2026-01-05', '-1', '10', '11', '9', '100', '1000', '0.1'],
                ['600000', '2026-01-06', '10', '10', '8', '9', '100', '-1000', '0.1'],
            ])

            result = inspect_csv_file(path, expected_code='600000')

        issues = issue_map(result)
        self.assertEqual(result['status'], 'failed')
        self.assertIn('non_positive_price', issues)
        self.assertIn('negative_amount', issues)
        self.assertIn('high_below_low', issues)
        price = issues['non_positive_price']
        self.assertEqual(price['severity'], 'failed')
        self.assertEqual(price['samples'][0]['row'], 2)
        self.assertEqual(price['samples'][0]['field'], 'open')
        self.assertEqual(price['samples'][0]['value'], '-1')
        self.assertEqual(price['samples'][0]['expected'], '> 0')

    def test_missing_and_extra_columns_are_reported_as_format_findings(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / '600000.csv'
            header = ['code', 'date', 'open', 'close', 'high', 'low', 'volume', 'amount']
            write_csv(path, [
                ['600000', '2026-01-05', '10', '10.5', '11', '9.5', '1000', '10500'],
            ], header=header)

            result = inspect_csv_file(path, expected_code='600000')

        issues = issue_map(result)
        self.assertEqual(result['status'], 'failed')
        self.assertFalse(result['format_ok'])
        self.assertIn('missing_columns', issues)
        self.assertIn('turnover', issues['missing_columns']['message'])

    def test_extra_column_is_warning_not_data_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / '600000.csv'
            write_csv(path, [
                ['600000', '2026-01-05', '10', '10.5', '11', '9.5', '1000', '10500', '0.1', 'x'],
            ], header=HEADER + ['note'])

            result = inspect_csv_file(path, expected_code='600000')

        issues = issue_map(result)
        self.assertEqual(result['status'], 'warning')
        self.assertEqual(issues['extra_columns']['severity'], 'warning')
        self.assertFalse(result['format_ok'])

    def test_duplicate_date_and_filename_code_mismatch_are_failed_findings(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / '600000.csv'
            write_csv(path, [
                ['000001', '2026-01-05', '10', '10.5', '11', '9.5', '1000', '10500', '0.1'],
                ['000001', '2026-01-05', '10', '10.5', '11', '9.5', '1000', '10500', '0.1'],
            ])

            result = inspect_csv_file(path, expected_code='600000')

        issues = issue_map(result)
        self.assertEqual(result['status'], 'failed')
        self.assertIn('code_mismatch', issues)
        self.assertIn('duplicate_date', issues)
        self.assertEqual(issues['duplicate_date']['count'], 2)

    def test_read_failure_is_check_error_not_data_issue(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / '600000.csv'
            path.write_bytes(b'\xff\xfe\x00not-a-csv')

            result = inspect_csv_file(path, expected_code='600000')

        self.assertEqual(result['status'], 'check_error')
        self.assertEqual(result['issues'][0]['code'], 'check_error')
        self.assertEqual(result['issues'][0]['category'], 'system')
        self.assertIn('无法读取', result['issues'][0]['message'])

    def test_missing_file_is_skipped_with_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = inspect_csv_file(Path(tmp) / '600000.csv', expected_code='600000')

        self.assertEqual(result['status'], 'skipped')
        self.assertEqual(result['issues'][0]['code'], 'file_missing')


class RunCsvInspectionTests(TestCase):
    def test_batch_run_persists_counts_findings_and_stage_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_csv(root / '600000.csv', [
                ['600000', '2026-01-05', '10', '10.5', '11', '9.5', '1000', '10500', '0.1'],
            ])
            write_csv(root / '600001.csv', [
                ['600001', '2026-01-05', '-1', '10.5', '11', '9.5', '1000', '10500', '0.1'],
            ])

            run = run_csv_inspection(data_dir=root, workers=2)

        run.refresh_from_db()
        self.assertEqual(run.kind, IntegrityRun.KIND_CSV)
        self.assertEqual(run.status, IntegrityRun.STATUS_SUCCESS)
        self.assertEqual((run.total, run.checked, run.passed, run.warning, run.failed), (2, 2, 1, 0, 1))
        summary = json.loads(run.summary)
        self.assertEqual(summary['final_stage'], 'done')
        self.assertEqual(summary['format_ok'], 2)
        self.assertIn('scanning', summary['stage_timings'])
        finding = run.findings.get()
        self.assertEqual(finding.code, '600001')
        self.assertEqual(json.loads(finding.issues)[0]['samples'][0]['field'], 'open')

    def test_batch_run_keeps_check_errors_out_of_data_failure_count(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / '600001.csv').write_bytes(b'\xff\xfe\x00not-a-csv')

            run = run_csv_inspection(data_dir=root, workers=1)

        run.refresh_from_db()
        self.assertEqual(run.checked, 1)
        self.assertEqual(run.failed, 0)
        self.assertEqual(run.errors, 1)
        self.assertEqual(run.findings.get().status, 'check_error')

    def test_pre_set_stop_event_marks_run_stopped_without_processing(self):
        import threading

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_csv(root / '600000.csv', [
                ['600000', '2026-01-05', '10', '10.5', '11', '9.5', '1000', '10500', '0.1'],
            ])
            stop_event = threading.Event()
            stop_event.set()

            run = run_csv_inspection(data_dir=root, workers=1, stop_event=stop_event)

        run.refresh_from_db()
        self.assertEqual(run.status, IntegrityRun.STATUS_STOPPED)
        self.assertEqual(run.checked, 0)


class CsvInspectionApiTests(TestCase):
    def setUp(self):
        self.csv_run = IntegrityRun.objects.create(
            kind=IntegrityRun.KIND_CSV,
            status=IntegrityRun.STATUS_SUCCESS,
            total=1,
            checked=1,
            failed=1,
        )
        self.market_run = IntegrityRun.objects.create(
            kind=IntegrityRun.KIND_MARKET,
            status=IntegrityRun.STATUS_SUCCESS,
            total=1,
            checked=1,
            passed=1,
        )
        self.finding = IntegrityFinding.objects.create(
            run=self.csv_run,
            code='600001',
            name='测试股票',
            status='failed',
            severity='failed',
            total_records=1,
            last_date='2026-01-05',
            issues=json.dumps([{
                'code': 'non_positive_price',
                'severity': 'failed',
                'category': 'accuracy',
                'message': 'open 存在 1 条非正值',
                'count': 1,
                'samples': [{
                    'row': 2,
                    'date': '2026-01-05',
                    'field': 'open',
                    'value': '-1',
                    'expected': '> 0',
                }],
            }], ensure_ascii=False),
        )

    def test_market_and_csv_history_are_isolated(self):
        market = self.client.get('/api/stocks/integrity/runs').json()
        csv_runs = self.client.get('/api/stocks/integrity/csv/runs').json()

        self.assertEqual([item['run_id'] for item in market['items']], [self.market_run.id])
        self.assertEqual([item['run_id'] for item in csv_runs['items']], [self.csv_run.id])

    def test_detail_supports_severity_rule_and_code_filters(self):
        response = self.client.get(
            f'/api/stocks/integrity/csv/runs/{self.csv_run.id}'
            '?severity=failed&rule=non_positive_price&q=600001'
        )

        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data['total'], 1)
        self.assertEqual(data['items'][0]['code'], '600001')
        self.assertEqual(data['items'][0]['issues'][0]['samples'][0]['row'], 2)

        filtered = self.client.get(
            f'/api/stocks/integrity/csv/runs/{self.csv_run.id}?rule=duplicate_date'
        ).json()
        self.assertEqual(filtered['total'], 0)

    def test_export_contains_actionable_row_level_columns(self):
        response = self.client.get(
            f'/api/stocks/integrity/csv/runs/{self.csv_run.id}/export'
        )

        self.assertEqual(response.status_code, 200)
        body = response.content.decode('utf-8-sig')
        self.assertIn('规则,样例行,字段,原值,期望', body)
        self.assertIn('non_positive_price,2,open,-1,> 0', body)

    def test_start_and_stop_delegate_to_background_task(self):
        with patch.object(
            CsvInspectionTask,
            'start_inspection',
            return_value={'started': True, 'run_id': 99, 'message': '已启动'},
        ) as start:
            response = self.client.post('/api/stocks/integrity/csv/start', {}, content_type='application/json')

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json()['success'])
        start.assert_called_once()

        with patch.object(
            CsvInspectionTask,
            'stop_inspection',
            return_value={'stopped': True, 'message': '已请求停止'},
        ):
            response = self.client.post('/api/stocks/integrity/csv/stop')

        self.assertTrue(response.json()['success'])

    def test_csv_detail_rejects_market_run_id(self):
        response = self.client.get(f'/api/stocks/integrity/csv/runs/{self.market_run.id}')
        self.assertEqual(response.status_code, 404)

    def test_current_status_accepts_aware_stage_timestamp(self):
        from stocks.tasks.CsvInspectionTask import _ctrl

        now = timezone.now()
        state = {
            'run_id': 123,
            'running': True,
            'stopping': False,
            'status': IntegrityRun.STATUS_RUNNING,
            'stage': 'scanning',
            'stage_started_at': timezone.make_aware(now - timedelta(seconds=20)),
            'stage_timings': {},
            'started_at': now - timedelta(seconds=20),
            'ended_at': None,
            'total': 100,
            'checked': 20,
        }

        with patch.dict(_ctrl, {'state': state}):
            response = self.client.get('/api/stocks/integrity/csv/current')

        self.assertEqual(response.status_code, 200)
        data = response.json()['data']
        self.assertEqual(data['display_status'], 'running')
        self.assertIsNotNone(data['eta_seconds'])

    def test_stale_running_run_reports_interrupted_in_chinese(self):
        from stocks.tasks.CsvInspectionTask import _ctrl

        stale_run = IntegrityRun.objects.create(
            kind=IntegrityRun.KIND_CSV,
            status=IntegrityRun.STATUS_RUNNING,
            total=10,
        )
        with patch.dict(_ctrl, {'state': {'running': False}}):
            response = self.client.get('/api/stocks/integrity/csv/current')

        self.assertEqual(response.status_code, 200)
        data = response.json()['data']
        self.assertEqual(data['run_id'], stale_run.id)
        self.assertEqual(data['display_status'], 'interrupted')
        self.assertIn('运行中断', data['message'])
