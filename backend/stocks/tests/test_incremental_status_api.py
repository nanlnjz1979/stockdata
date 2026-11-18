"""今日增量闭环接口：下载完成、CSV 产出与 ClickHouse 入库分开统计。"""

from datetime import datetime, timedelta
from unittest.mock import Mock, patch

from django.core.cache import cache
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
                      return_value=('2026-10-23', {'000001'}, set(), True)):
            return self.client.get(self.url, query)

    def request_items(self, dataset_id='stock_daily', **params):
        """单独取明细：汇总接口不再附带 items，明细由 items_only=1 拉取。"""
        query = {
            'date': self.day.date().isoformat(),
            'dataset_id': dataset_id,
            'items_only': '1',
        }
        query.update(params)
        with patch('views.restore_backup.pending_load_summary', return_value=self.pending), \
                patch('views.views._clickhouse_daily_coverage',
                      return_value=('2026-10-23', {'000001'}, set(), True)):
            return self.client.get(self.url, query).json()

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

    def test_clickhouse_coverage_reuses_dataset_snapshot_cache(self):
        from views.views import _clickhouse_daily_coverage

        connection = type('Connection', (), {})()
        connection.execute = Mock(side_effect=lambda sql, *args, **kwargs: [
            ('2026-10-23',),
        ] if 'max(date)' in sql else [('000001',)])
        cache_key = 'incremental_ch_coverage:stock_daily:2026-10-23'
        latest_key = 'incremental_ch_latest:stock_daily'
        cache.delete_many([cache_key, latest_key])
        with patch('db.db_pool.get_conn', return_value=connection), \
                patch('db.db_pool.put_conn'), \
                patch('stocks.trading_calendar.latest_trading_day',
                      return_value=datetime(2026, 10, 23).date()):
            first = _clickhouse_daily_coverage('stock_daily', ['000001', '000002'])
            second = _clickhouse_daily_coverage('stock_daily', ['000001', '000002'])

        self.assertEqual(first[1], {'000001'})
        self.assertEqual(first[2], {'000002'})
        self.assertEqual(second, first)
        self.assertEqual(connection.execute.call_count, 2)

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
        detail = self.request_items()
        self.assertEqual(
            {item['task_id'] for item in detail['items']},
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
        detail = self.request_items()
        self.assertEqual(detail['items'][0]['load_status'], '已入库')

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
        detail = self.request_items()
        noop = next(item for item in detail['items'] if item['task_id'] == 'noop')
        self.assertEqual(noop['csv_status'], '无数据')
        self.assertEqual(noop['load_status'], '无需入库')

    def test_legacy_no_components_failure_is_presented_as_no_data(self):
        """旧进程把双源无成份记成失败；闭环应把它解释为无数据而不是下载故障。"""
        self.make_task(
            'legacy-no-components',
            task_type='INDEX_COMPONENTS_Update',
            status='失败',
            ended_at=self.day + timedelta(hours=1),
            error_message=(
                '指数 480003 成份数据源异常: 指数 480003 csindex: '
                'Excel file format cannot be determined, you must specify an engine manually. | '
                "指数 480003 sina: 'NoneType' object has no attribute 'find'"
            ),
        )
        self.make_task(
            'real-network-error',
            task_type='INDEX_COMPONENTS_Update',
            status='失败',
            ended_at=self.day + timedelta(hours=1),
            error_message=(
                '指数 480007 成份数据源异常: '
                "HTTPSConnectionPool Max retries exceeded"
            ),
        )

        body = self.request().json()
        stock_index = next(
            item for item in body['datasets']
            if item['dataset_id'] == 'stock_index'
        )
        self.assertEqual(stock_index['no_data'], 1)
        self.assertEqual(stock_index['download_failed'], 1)
        self.assertEqual(stock_index['status'], '下载失败')

        detail = self.request_items(dataset_id='stock_index')
        legacy = next(
            item for item in detail['items']
            if item['task_id'] == 'legacy-no-components'
        )
        self.assertEqual(legacy['download_status'], '无数据')
        self.assertEqual(legacy['csv_status'], '无数据')
        self.assertEqual(legacy['load_status'], '无需入库')
        self.assertEqual(legacy['error'], '')

    def test_dataset_with_only_explainable_no_data_is_not_stuck_waiting(self):
        self.make_task(
            'only-no-components',
            task_type='INDEX_COMPONENTS_Update',
            status='失败',
            ended_at=self.day + timedelta(hours=1),
            error_message=(
                '指数 480003 成份数据源异常: '
                'Excel file format cannot be determined, you must specify an engine manually. | '
                "'NoneType' object has no attribute 'find'"
            ),
        )

        body = self.request().json()
        stock_index = next(
            item for item in body['datasets']
            if item['dataset_id'] == 'stock_index'
        )

        self.assertEqual(stock_index['download_failed'], 0)
        self.assertEqual(stock_index['no_data'], 1)
        self.assertEqual(stock_index['status'], '无数据')

    def test_load_status_is_single_source_for_blank_error_no_data_rows(self):
        """0024 场景：失败行错误文本为空，只靠 load_status 也必须算无数据。"""
        self.make_task(
            'blank-error-no-data',
            task_type='INDEX_COMPONENTS_Update',
            status='失败',
            ended_at=self.day + timedelta(hours=1),
            load_status='no_data',
        )
        self.make_task(
            'real-ssl',
            task_type='INDEX_COMPONENTS_Update',
            status='失败',
            ended_at=self.day + timedelta(hours=1),
            error_message='HTTPSConnectionPool Max retries exceeded',
        )

        body = self.request().json()
        stock_index = next(
            item for item in body['datasets']
            if item['dataset_id'] == 'stock_index'
        )
        self.assertEqual(stock_index['no_data'], 1)
        self.assertEqual(stock_index['download_failed'], 1)

        detail = self.request_items(dataset_id='stock_index')
        row = next(
            item for item in detail['items']
            if item['task_id'] == 'blank-error-no-data'
        )
        self.assertEqual(row['download_status'], '无数据')
        self.assertEqual(row['csv_status'], '无数据')
        self.assertEqual(row['error'], '')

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

        with patch('views.restore_backup.pending_load_summary', return_value=self.pending), \
                patch('views.views._clickhouse_daily_coverage',
                      return_value=('2026-10-23', set(), {'000001'}, True)):
            body = self.client.get(self.url, {
                'date': self.day.date().isoformat(),
            }).json()

        self.assertEqual(body['summary']['download_completed'], 1)
        self.assertEqual(body['summary']['loaded_rows'], 0)
        stock = body['datasets'][0]
        self.assertEqual(stock['status'], '装载失败')
        self.assertEqual(stock['status_tone'], 'error')
        detail = self.request_items()
        self.assertEqual(detail['items'][0]['csv_status'], '已产出')
        self.assertEqual(detail['items'][0]['load_status'], '装载失败')
        self.assertIn('ClickHouse', detail['items'][0]['error'])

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

        page = self.request_items(page=2, page_size=2)
        self.assertEqual(page['pagination'], {
            'page': 2, 'page_size': 2, 'total': 3, 'has_more': False,
        })
        self.assertEqual(len(page['items']), 1)

    def test_items_only_paginates_without_building_the_full_snapshot(self):
        for index in range(3):
            self.make_task(
                f'page-{index}', code=f'00000{index}', status='成功',
                ended_at=self.day + timedelta(hours=index),
            )

        with patch('views.views._incremental_closure_snapshot',
                   side_effect=AssertionError('full snapshot must not run')):
            response = self.client.get(self.url, {
                'date': self.day.date().isoformat(),
                'dataset_id': 'stock_daily',
                'items_only': '1',
                'page': '2',
                'page_size': '1',
            })

        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(body['pagination']['total'], 3)
        self.assertEqual(body['pagination']['has_more'], True)
        self.assertEqual([item['task_id'] for item in body['items']], ['page-1'])

    def test_clickhouse_coverage_failure_is_not_reported_as_completed(self):
        self.make_task(
            'downloaded', status='成功', ended_at=self.day + timedelta(hours=1),
        )

        with patch('views.restore_backup.pending_load_summary', return_value=self.pending), \
                patch('views.views._clickhouse_daily_coverage',
                      return_value=(None, None, None, False)):
            body = self.client.get(self.url, {
                'date': self.day.date().isoformat(),
            }).json()

        stock = next(item for item in body['datasets'] if item['dataset_id'] == 'stock_daily')
        self.assertEqual(stock['status'], '入库查询失败')
        self.assertEqual(stock['status_tone'], 'error')
        self.assertFalse(stock['coverage_available'])
        self.assertEqual(stock['loaded_codes'], 0)

    def test_clickhouse_coverage_is_the_loaded_code_count(self):
        self.make_task(
            'downloaded-but-not-linked-to-load-job', status='成功',
            ended_at=self.day + timedelta(hours=1),
        )

        with patch('views.restore_backup.pending_load_summary', return_value=self.pending), \
                patch('views.views._clickhouse_daily_coverage',
                      return_value=('2026-10-23', {'000001'}, set(), True)):
            body = self.client.get(self.url, {
                'date': self.day.date().isoformat(),
            }).json()

        stock = next(item for item in body['datasets'] if item['dataset_id'] == 'stock_daily')
        self.assertEqual(stock['loaded_codes'], 1)
        self.assertEqual(body['summary']['loaded_codes'], 1)

        with patch('views.restore_backup.pending_load_summary',
                   return_value={'total': 0, 'items': []}):
            invalid = self.client.get(self.url, {'date': '2026/10/26'})
        self.assertEqual(invalid.status_code, 400)
        self.assertIn('YYYY-MM-DD', invalid.json()['error'])

    def test_summary_request_does_not_load_detail_items(self):
        """汇总页只用到 summary/datasets，不应再为它跑一遍明细分页查询。"""
        for index in range(3):
            self.make_task(
                f'sum-{index}', code=f'00000{index}', status='成功',
                ended_at=self.day + timedelta(hours=index),
            )

        with patch('views.views._incremental_detail_page',
                   side_effect=AssertionError('detail query must not run for summary')):
            response = self.client.get(self.url, {
                'date': self.day.date().isoformat(),
            })

        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(body['items'], [])
        self.assertEqual(body['pagination']['total'], 0)

    def test_dataset_filter_summary_still_returns_items_for_legacy_callers(self):
        """带 dataset_id 的汇总请求仍要返回明细，兼容旧调用方。"""
        self.make_task(
            'legacy', code='000001', status='成功',
            ended_at=self.day + timedelta(hours=1),
        )

        body = self.request(dataset_id='stock_daily').json()

        self.assertEqual(body['pagination']['total'], 1)
        self.assertEqual([item['task_id'] for item in body['items']], ['legacy'])

    def test_closure_counts_match_task_rows(self):
        """SQL 条件聚合的计数必须与逐行统计完全一致。"""
        self.make_task('ok', code='000001', status='成功',
                       ended_at=self.day + timedelta(hours=1))
        self.make_task('ok-nodata', code='000002', status='成功',
                       load_status='no_data', ended_at=self.day + timedelta(hours=1))
        self.make_task('bad', code='000003', status='失败',
                       ended_at=self.day + timedelta(hours=1))
        self.make_task('waiting', code='000004', status='待处理')
        self.make_task('running', code='000005', status='处理中')
        self.make_task('loaded', code='000006', status='成功',
                       load_status='completed', ended_at=self.day + timedelta(hours=1),
                       loaded_at=self.day + timedelta(hours=2))

        body = self.request().json()
        stock = next(item for item in body['datasets'] if item['dataset_id'] == 'stock_daily')

        self.assertEqual(stock['generated'], 6)
        self.assertEqual(stock['download_completed'], 2)
        self.assertEqual(stock['no_data'], 1)
        self.assertEqual(stock['download_failed'], 1)
        # 已入库按 ClickHouse 实际覆盖算：mock 里 000001 已覆盖，
        # 而当天下载完成且有代码的任务正是 000001。
        self.assertEqual(stock['loaded_codes'], 1)

    def test_closure_uses_database_aggregation_not_full_row_scan(self):
        """汇总统计必须下推到数据库，不能把当天任务全部物化成模型对象。"""
        self.make_task('one', code='000001', status='成功',
                       ended_at=self.day + timedelta(hours=1))

        from views import views as views_module

        with patch.object(views_module, '_incremental_task_aggregates') as aggregates:
            aggregates.return_value = {
                'STOCK_Update': {
                    'generated': 1, 'pending': 0, 'running': 0, 'no_data': 0,
                    'completed': 1, 'failed': 0, 'loaded': 0, 'codes': ('000001',),
                },
            }
            response = self.client.get(self.url, {
                'date': self.day.date().isoformat(),
            })

        self.assertEqual(response.status_code, 200)
        self.assertTrue(aggregates.called)

    def test_index_supports_task_date_lookups(self):
        """结束/入库时间要有索引，否则闭环统计只能全表扫描。"""
        from django.db import connection

        with connection.cursor() as cursor:
            cursor.execute("SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='tasks'")
            names = {row[0] for row in cursor.fetchall()}

        self.assertTrue(
            any('ended_at' in name for name in names),
            f'tasks 缺少 ended_at 索引，实际索引: {sorted(names)}',
        )
        self.assertTrue(
            any('loaded_at' in name for name in names),
            f'tasks 缺少 loaded_at 索引，实际索引: {sorted(names)}',
        )

    def test_default_date_uses_server_local_date_with_use_tz_disabled(self):
        with patch('views.views.timezone.now', return_value=self.day), \
                patch('views.restore_backup.pending_load_summary',
                      return_value={'total': 0, 'items': []}):
            response = self.client.get(self.url)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['date'], self.day.date().isoformat())
