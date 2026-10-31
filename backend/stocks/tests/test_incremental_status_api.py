"""今日增量闭环接口：下载完成、CSV 产出与 ClickHouse 入库分开统计。"""

from datetime import datetime, timedelta
from unittest.mock import patch

from django.test import TestCase
from rest_framework.test import APIClient

from stocks.models import DataArchiveJob, LoadJob, Task


class IncrementalStatusApiTests(TestCase):
    url = '/api/stocks/update/incremental/status'
    day = datetime(2026, 10, 26, 12, 0, 0)

    def setUp(self):
        self.client = APIClient()
        self.pending = {'total': 0, 'items': []}

    def request(self, **params):
        query = {'date': self.day.date().isoformat()}
        query.update(params)
        with patch('views.restore_backup.pending_load_summary', return_value=self.pending), \
                patch('views.views._clickhouse_daily_coverage',
                      return_value=('2026-10-23', 1, 0)):
            return self.client.get(self.url, query)

    def make_task(self, task_id, *, task_type='STOCK_Update', status='待处理',
                  created_at=None, ended_at=None, load_status='', load_job_id='',
                  loaded_at=None, code='000001', csv_path='', error_message=''):
        return Task.objects.create(
            task_id=task_id,
            task_type=task_type,
            task_desc=f'test {code}',
            task_params=(
                '{"code":"%s","start_date":"20261020","end_date":"20261024"}' % code
            ),
            status=status,
            created_at=created_at or self.day,
            ended_at=ended_at,
            load_status=load_status,
            load_job_id=load_job_id,
            loaded_at=loaded_at,
            csv_path=csv_path,
            error_message=error_message,
        )

    def make_job(self, job_id, *, status, dataset_id='stock_daily', ended_at=None,
                 loaded_rows=0, latest='', source_task_ids=None):
        return LoadJob.objects.create(
            job_id=job_id,
            dataset_id=dataset_id,
            table_name=dataset_id,
            label=dataset_id,
            status=status,
            created_at=self.day,
            started_at=self.day,
            ended_at=ended_at,
            loaded_rows=loaded_rows,
            table_latest_date=latest,
            source_task_ids=source_task_ids or '[]',
        )

    def test_generated_and_completed_use_their_own_timestamps(self):
        self.make_task('pending', created_at=self.day)
        self.make_task(
            'completed', status='成功', created_at=self.day - timedelta(days=1),
            ended_at=self.day + timedelta(hours=1),
        )
        self.make_task(
            'failed', status='失败', created_at=self.day + timedelta(hours=2),
            ended_at=self.day + timedelta(hours=3),
        )
        self.make_task(
            'stale-success', status='成功', created_at=self.day - timedelta(days=2),
            ended_at=self.day - timedelta(days=1),
        )

        response = self.request()

        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(body['summary']['generated'], 2)
        self.assertEqual(body['summary']['download_completed'], 1)
        self.assertEqual(body['summary']['download_failed'], 1)
        self.assertEqual(body['summary']['csv_produced'], 1)
        self.assertEqual(
            {item['task_id'] for item in body['items']},
            {'pending', 'completed', 'failed'},
        )
        stock = next(item for item in body['datasets'] if item['dataset_id'] == 'stock_daily')
        self.assertEqual(stock['generated'], 2)
        self.assertEqual(stock['download_completed'], 1)
        self.assertEqual(stock['status'], '待下载')

    def test_loaded_rows_codes_and_latest_date_come_from_load_jobs(self):
        self.make_task(
            'loaded', status='成功', created_at=self.day - timedelta(days=1),
            ended_at=self.day + timedelta(hours=1), load_status='completed',
            load_job_id='load-today', loaded_at=self.day + timedelta(hours=2),
            csv_path='data/daily_append',
        )
        self.make_job(
            'load-today', status=LoadJob.STATUS_COMPLETED,
            ended_at=self.day + timedelta(hours=2), loaded_rows=120,
            latest='2026-10-23', source_task_ids='["loaded"]',
        )
        self.make_job(
            'load-older', status=LoadJob.STATUS_COMPLETED,
            ended_at=self.day - timedelta(days=1), loaded_rows=999,
            latest='2026-10-22',
        )

        body = self.request().json()

        self.assertEqual(body['summary']['loaded_rows'], 120)
        self.assertEqual(body['summary']['loaded_codes'], 1)
        stock = body['datasets'][0]
        self.assertEqual(stock['table_latest_date'], '2026-10-23')
        self.assertEqual(stock['loaded_rows'], 120)
        self.assertEqual(stock['loaded_codes'], 1)
        self.assertEqual(stock['status'], '已完成')
        self.assertEqual(body['items'][0]['load_status'], '已入库')

    def test_loaded_codes_include_tasks_linked_by_load_job(self):
        for task_id in ('linked-1', 'linked-2'):
            self.make_task(
                task_id,
                status='成功',
                ended_at=self.day + timedelta(hours=1),
                load_status='completed',
                load_job_id='load-linked',
                loaded_at=self.day + timedelta(hours=2),
                code='000001',
            )
        self.make_job(
            'load-linked',
            status=LoadJob.STATUS_COMPLETED,
            ended_at=self.day + timedelta(hours=2),
            loaded_rows=120,
            source_task_ids='[]',
        )

        body = self.request().json()

        self.assertEqual(body['summary']['loaded_codes'], 1)

    def test_loaded_codes_are_unique_across_load_jobs(self):
        for job_id, task_id in (('load-a', 'task-a'), ('load-b', 'task-b')):
            self.make_task(
                task_id,
                status='成功',
                ended_at=self.day + timedelta(hours=1),
                load_status='completed',
                load_job_id=job_id,
                loaded_at=self.day + timedelta(hours=2),
                code='000001',
            )
            self.make_job(
                job_id,
                status=LoadJob.STATUS_COMPLETED,
                ended_at=self.day + timedelta(hours=2),
            )

        body = self.request().json()

        self.assertEqual(body['summary']['loaded_codes'], 1)

    def test_no_data_tasks_are_not_counted_as_completed(self):
        """抓取成功但没有新数据的任务：不算下载完成，明细里也不该显示「已产出」。

        这类任务不会写 CSV，永远不会有入库记录；以前它算进 download_completed，
        数据集就一直显示「下载完成 3424 / 已入库 3414」，看上去像有数据没进库。
        """
        self.make_task(
            'loaded', status='成功', ended_at=self.day + timedelta(hours=1),
            load_status='completed', loaded_at=self.day + timedelta(hours=2),
        )
        self.make_task(
            'noop', status='成功', ended_at=self.day + timedelta(hours=1),
            load_status='no_data',
        )

        body = self.request().json()

        self.assertEqual(body['summary']['download_completed'], 1)
        self.assertEqual(body['summary']['no_data'], 1)
        stock = next(item for item in body['datasets'] if item['dataset_id'] == 'stock_daily')
        self.assertEqual(stock['download_completed'], 1)
        self.assertEqual(stock['no_data'], 1)
        noop = next(item for item in body['items'] if item['task_id'] == 'noop')
        self.assertEqual(noop['csv_status'], '无数据')
        self.assertEqual(noop['load_status'], '无需入库')

    def test_download_success_load_failure_is_not_counted_as_loaded(self):
        self.make_task(
            'load-failed', status='成功', ended_at=self.day + timedelta(hours=1),
            load_status='failed', load_job_id='bad-load',
            error_message='ClickHouse 拒绝写入',
        )
        self.make_job(
            'bad-load', status=LoadJob.STATUS_FAILED,
            ended_at=self.day + timedelta(hours=1),
        )

        body = self.request().json()

        self.assertEqual(body['summary']['download_completed'], 1)
        self.assertEqual(body['summary']['loaded_rows'], 0)
        stock = body['datasets'][0]
        self.assertEqual(stock['status'], '装载失败')
        self.assertEqual(stock['status_tone'], 'error')
        self.assertEqual(body['items'][0]['csv_status'], '已产出')
        self.assertEqual(body['items'][0]['load_status'], '装载失败')
        self.assertIn('ClickHouse', body['items'][0]['error'])

    def test_multiple_datasets_and_dataset_filter(self):
        self.make_task('stock', ended_at=self.day + timedelta(hours=1), status='成功')
        self.make_task(
            'etf', task_type='ETF_Update', code='510300',
            ended_at=self.day + timedelta(hours=1), status='成功',
        )

        all_body = self.request().json()
        etf_body = self.request(dataset_id='etf_daily').json()

        self.assertEqual(
            {item['dataset_id'] for item in all_body['datasets']},
            {'stock_daily', 'etf_daily'},
        )
        self.assertEqual([item['dataset_id'] for item in etf_body['datasets']], ['etf_daily'])
        self.assertEqual([item['task_id'] for item in etf_body['items']], ['etf'])
        self.assertEqual(etf_body['items'][0]['code'], '510300')

    def test_archive_jobs_do_not_affect_incremental_closure(self):
        DataArchiveJob.objects.create(
            job_id='manual-archive',
            dataset_ids='["stock_daily"]',
            status=DataArchiveJob.STATUS_COMPLETED,
            loaded_rows=5000,
            ended_at=self.day,
        )

        body = self.request().json()

        self.assertEqual(body['summary']['generated'], 0)
        self.assertEqual(body['summary']['loaded_rows'], 0)
        self.assertEqual(body['datasets'], [])
        self.assertEqual(body['items'], [])

    def test_pending_load_files_are_current_state_not_todays_tasks(self):
        self.pending = {
            'total': 1,
            'items': [{
                'table_name': 'stock_daily',
                'label': '股票日线',
                'pending_files': 1,
            }],
        }

        body = self.request().json()

        self.assertEqual(body['summary']['pending_load_files'], 1)
        self.assertEqual(body['datasets'][0]['generated'], 0)
        self.assertEqual(body['datasets'][0]['pending_load_files'], 1)
        self.assertEqual(body['datasets'][0]['status'], '待装载')

    def test_pagination_and_date_validation(self):
        for index in range(3):
            self.make_task(
                f't{index}', code=f'00000{index}', status='成功',
                ended_at=self.day + timedelta(hours=1),
            )

        page = self.request(page=2, page_size=2).json()
        self.assertEqual(page['pagination'], {
            'page': 2, 'page_size': 2, 'total': 3, 'has_more': False,
        })
        self.assertEqual(len(page['items']), 1)

        with patch('views.restore_backup.pending_load_summary',
                   return_value={'total': 0, 'items': []}):
            invalid = self.client.get(self.url, {'date': '2026/10/26'})
        self.assertEqual(invalid.status_code, 400)
        self.assertIn('YYYY-MM-DD', invalid.json()['error'])

    def test_default_date_uses_server_local_date_with_use_tz_disabled(self):
        with patch('views.views.timezone.now', return_value=self.day), \
                patch('views.restore_backup.pending_load_summary',
                      return_value={'total': 0, 'items': []}):
            response = self.client.get(self.url)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['date'], self.day.date().isoformat())
