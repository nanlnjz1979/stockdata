"""装载链路：排队、收尾清空、按主键合并、新表可装载。

对应方案文档 6.1 的四个阻断项里能单测的部分：
- 装载任务不再因「已有任务在跑」而丢失，改为排队；
- 导入成功后清空待装载目录（不变量：装载完成即归零）；
- 合并按 (date) 主键去重，不按整行文本，避免浮点格式差异产生重复行；
- ETF 日线 / 指数日线 / ETF 复权因子进入可装载白名单。
"""

import json
import os
import tempfile
from datetime import date, timedelta
from unittest.mock import patch

from django.conf import settings
from django.test import SimpleTestCase, TestCase
from rest_framework.test import APIClient, APIRequestFactory

from views import restore_backup
from views.restore_rows import _get_restore_columns, _get_restore_schema
from stocks.models import LoadJob


class LoadQueueTests(TestCase):
    """装载单并发，但不能丢任务。"""

    def setUp(self):
        restore_backup._merge_jobs.clear()
        restore_backup._load_queue.clear()
        restore_backup._active_merge_job_id = None
        restore_backup._load_batch_succeeded = False
        with restore_backup._auto_publish_lock:
            restore_backup._auto_publish_running = False
            restore_backup._auto_publish_rerun_requested = False

    def tearDown(self):
        restore_backup._merge_jobs.clear()
        restore_backup._load_queue.clear()
        restore_backup._active_merge_job_id = None
        restore_backup._load_batch_succeeded = False
        with restore_backup._auto_publish_lock:
            restore_backup._auto_publish_running = False
            restore_backup._auto_publish_rerun_requested = False

    def test_second_job_is_queued_not_rejected(self):
        with patch.object(restore_backup, '_launch_load_job') as launch:
            first = restore_backup.start_load_pipeline('data/daily', 'data/daily_append', 'stock_daily')
            second = restore_backup.start_load_pipeline('data/adjust_factors', 'data/adjust_factors', 'fq_factor')

        self.assertEqual(first['status'], 'running')
        self.assertEqual(second['status'], 'queued')
        self.assertEqual(second['queue_position'], 1)
        # 只启动第一个；第二个等前一个结束
        self.assertEqual(launch.call_count, 1)
        self.assertEqual(restore_backup._load_queue, [second['job_id']])

    def test_queue_rejects_job_when_pending_limit_is_reached(self):
        with patch.object(restore_backup, 'MAX_PENDING_LOAD_JOBS', 1, create=True), \
             patch.object(restore_backup, '_launch_load_job'):
            restore_backup.start_load_pipeline(
                'data/daily', 'data/daily_append', 'stock_daily'
            )
            second = restore_backup.start_load_pipeline(
                'data/adjust_factors', 'data/adjust_factors', 'fq_factor'
            )

            with self.assertRaisesRegex(RuntimeError, '装载队列已满'):
                restore_backup.start_load_pipeline(
                    'data/etf_daily', 'data/etf_daily_append', 'etf_daily'
                )

        self.assertEqual(restore_backup._load_queue, [second['job_id']])
        self.assertEqual(len(restore_backup._merge_jobs), 2)

    def test_pipeline_endpoint_returns_429_when_queue_is_full(self):
        payload = {
            'main_path': 'data/daily',
            'append_path': 'data/daily_append',
            'table_name': 'stock_daily',
        }
        with patch.object(restore_backup, 'MAX_PENDING_LOAD_JOBS', 1), \
             patch.object(restore_backup, '_launch_load_job'):
            client = APIClient()
            self.assertEqual(client.post('/api/restore/run_pipeline/', payload, format='json').status_code, 202)
            self.assertEqual(client.post('/api/restore/run_pipeline/', payload, format='json').status_code, 202)
            response = client.post('/api/restore/run_pipeline/', payload, format='json')

        self.assertEqual(response.status_code, 429)
        self.assertFalse(response.json()['success'])
        self.assertIn('装载队列已满', response.json()['message'])

    def test_download_hook_reports_full_queue_without_failing_download(self):
        response_data = {'success': True}
        with patch.object(
            restore_backup,
            'start_load_pipeline',
            side_effect=restore_backup.LoadQueueFull('装载队列已满（最多排队 1 个任务）'),
        ):
            result = restore_backup.trigger_load_after_download(
                response_data,
                'data/daily', 'data/daily_append', 'stock_daily',
            )

        self.assertTrue(result['success'])
        self.assertIn('装载队列已满', result['load_message'])

    def test_sync_caller_still_gets_busy_error(self):
        # 申万采集要同步拿结果，忙时必须立刻报错而不是排队
        with patch.object(restore_backup, '_launch_load_job'):
            restore_backup.start_load_pipeline('data/daily', 'data/daily_append', 'stock_daily')
            with self.assertRaises(restore_backup.PipelineBusy):
                restore_backup.run_load_pipeline_sync('data/sw_index_download', 'data/sw_index_append', 'sw_index')

    def test_next_job_is_promoted_after_finish(self):
        with patch.object(restore_backup, '_launch_load_job') as launch:
            restore_backup.start_load_pipeline('data/daily', 'data/daily_append', 'stock_daily')
            second = restore_backup.start_load_pipeline('data/adjust_factors', 'data/adjust_factors', 'fq_factor')
            launch.reset_mock()

            restore_backup._start_next_load_job()

        promoted = restore_backup._merge_jobs[second['job_id']]
        self.assertEqual(promoted['status'], 'running')
        self.assertEqual(promoted['queue_position'], 0)
        self.assertEqual(restore_backup._active_merge_job_id, second['job_id'])
        launch.assert_called_once()

    def test_queue_releases_slot_when_empty(self):
        with patch.object(restore_backup, '_launch_load_job'):
            restore_backup.start_load_pipeline('data/daily', 'data/daily_append', 'stock_daily')
        restore_backup._start_next_load_job()
        self.assertIsNone(restore_backup._active_merge_job_id)

    def test_empty_queue_without_success_does_not_publish(self):
        with patch.object(restore_backup, '_launch_auto_publish_job') as publish:
            restore_backup._start_next_load_job()

        publish.assert_not_called()

    def test_successful_batch_publishes_only_once(self):
        restore_backup._load_batch_succeeded = True
        with patch.object(restore_backup, '_launch_auto_publish_job') as publish:
            restore_backup._start_next_load_job()
            restore_backup._start_next_load_job()

        publish.assert_called_once_with()
        self.assertFalse(restore_backup._load_batch_succeeded)

    def test_queued_jobs_defer_publish_until_queue_is_empty(self):
        with patch.object(restore_backup, '_launch_load_job'):
            first = restore_backup.start_load_pipeline(
                'data/daily', 'data/daily_append', 'stock_daily'
            )
            second = restore_backup.start_load_pipeline(
                'data/adjust_factors', 'data/adjust_factors', 'fq_factor'
            )
            self.assertNotEqual(first['job_id'], second['job_id'])

            restore_backup._load_batch_succeeded = True
            with patch.object(restore_backup, '_launch_auto_publish_job') as publish:
                restore_backup._start_next_load_job()
                publish.assert_not_called()

                # 第二个任务也成功后才允许发布；批次成功标记仍是布尔 OR。
                restore_backup._load_batch_succeeded = True
                restore_backup._start_next_load_job()

        publish.assert_called_once_with()

    def test_mixed_batch_with_one_success_publishes_once(self):
        restore_backup._load_batch_succeeded = True
        with patch.object(restore_backup, '_launch_auto_publish_job') as publish:
            restore_backup._start_next_load_job()

        publish.assert_called_once_with()

    def test_publish_trigger_during_active_publish_is_coalesced_into_one_rerun(self):
        publish_calls = []

        def fake_publish_job():
            publish_calls.append(len(publish_calls) + 1)
            if len(publish_calls) == 1:
                # 模拟第一批发布尚未结束时，第二批装载完成并再次触发发布。
                restore_backup._launch_auto_publish_job()
            return 'ok'

        with patch(
            'stocks.dataset_auto_publish.auto_publish_job',
            side_effect=fake_publish_job,
        ), patch.object(restore_backup.threading, 'Thread') as thread_cls:
            restore_backup._launch_auto_publish_job()
            worker = thread_cls.call_args.kwargs['target']
            worker()

        self.assertEqual(publish_calls, [1, 2])
        self.assertEqual(thread_cls.call_count, 1)
        self.assertFalse(restore_backup._auto_publish_running)
        self.assertFalse(restore_backup._auto_publish_rerun_requested)

    def test_auto_publish_exception_does_not_strand_running_state(self):
        with patch(
            'stocks.dataset_auto_publish.auto_publish_job',
            side_effect=RuntimeError('publish failed'),
        ), patch.object(restore_backup.threading, 'Thread') as thread_cls:
            restore_backup._launch_auto_publish_job()
            worker = thread_cls.call_args.kwargs['target']
            worker()

        self.assertFalse(restore_backup._auto_publish_running)
        self.assertFalse(restore_backup._auto_publish_rerun_requested)


class ClearAppendDirTests(SimpleTestCase):
    """导入成功后待装载目录必须为空；快照型（同一目录）不能动。"""

    def _make(self, root):
        main = os.path.join(root, 'data', 'daily')
        append = os.path.join(root, 'data', 'daily_append')
        os.makedirs(main, exist_ok=True)
        os.makedirs(append, exist_ok=True)
        for name in ('000001.csv', '600000.csv'):
            open(os.path.join(append, name), 'w').close()
        open(os.path.join(main, '000001.csv'), 'w').close()
        return main, append

    def test_append_files_removed_after_success(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            main, append = self._make(root)
            removed = restore_backup._clear_append_dir_after_load('data/daily', 'data/daily_append')

            self.assertEqual(removed, 2)
            self.assertEqual(os.listdir(append), [])
            # 完整目录一份都不能少
            self.assertTrue(os.path.exists(os.path.join(main, '000001.csv')))

    def test_same_directory_is_untouched(self):
        # 复权因子/财务/成份是快照型，main 与 append 指向同一目录
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            main, _ = self._make(root)
            removed = restore_backup._clear_append_dir_after_load('data/daily', 'data/daily')

            self.assertEqual(removed, 0)
            self.assertTrue(os.path.exists(os.path.join(main, '000001.csv')))


class LoadProgressStepTests(SimpleTestCase):
    def test_maps_file_events_to_stage_ranges(self):
        self.assertEqual(
            restore_backup._load_progress_step('snapshot_file', 1, 2, 5)[:2],
            ('merging', 10),
        )
        self.assertEqual(
            restore_backup._load_progress_step('merge_file', 1, 2, 10)[:2],
            ('merging', 35),
        )
        self.assertEqual(
            restore_backup._load_progress_step('pack_file', 1, 2, 55)[:2],
            ('packing', 63),
        )
        self.assertEqual(
            restore_backup._load_progress_step('load_batch', 1, 2, 70)[:2],
            ('importing', 80),
        )
        self.assertEqual(
            restore_backup._load_progress_step('commit_file', 1, 2, 92)[:2],
            ('committing_files', 96),
        )

    def test_progress_never_decreases_and_unknown_total_is_safe(self):
        self.assertEqual(
            restore_backup._load_progress_step('merge_file', 0, 0, 47)[1],
            47,
        )
        self.assertEqual(
            restore_backup._load_progress_step('commit_file', 1, 10, 98)[1],
            98,
        )

    def test_failed_job_without_percent_does_not_serialize_as_complete(self):
        payload = restore_backup._serialize_load_job({
            'job_id': 'job-failed',
            'status': 'failed',
            'table_name': 'stock_daily',
        })
        self.assertEqual(payload['percent'], 0)


class LoadPipelineEndToEndTests(TestCase):
    """整条装载链路：合并 → 打包 → 导入 → 清空待装载。

    这是最容易坏、坏了又不立刻报错的一段：合并没写进去、导入失败却清了目录、
    清空失败导致下次重扫，都只有到「库里没数据」时才被发现。
    """

    def setUp(self):
        restore_backup._merge_jobs.clear()
        restore_backup._load_queue.clear()
        restore_backup._active_merge_job_id = None
        restore_backup._load_batch_succeeded = False
        self.publish_patcher = patch.object(restore_backup, '_launch_auto_publish_job')
        self.launch_auto_publish = self.publish_patcher.start()
        self.addCleanup(self.publish_patcher.stop)

    def tearDown(self):
        restore_backup._merge_jobs.clear()
        restore_backup._load_queue.clear()
        restore_backup._active_merge_job_id = None
        restore_backup._load_batch_succeeded = False

    def test_pipeline_writes_all_csv_imports_and_clears_append(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, 'import_csv_to_database',
                          return_value=(True, '导入成功', {})) as importer, \
             patch.object(restore_backup, '_table_latest_date', return_value='2026-10-21'):
            for sub in ('data/daily', 'data/daily_append'):
                os.makedirs(os.path.join(root, sub), exist_ok=True)
            header = 'code,date,open,close,high,low,volume,amount,turnover\n'
            with open(os.path.join(root, 'data/daily/000001.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000001,2026-10-20,1,1,1,1,100,100,0.1\n')
            with open(os.path.join(root, 'data/daily_append/000001.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000001,2026-10-21,2,2,2,2,200,200,0.2\n')

            job = restore_backup._register_load_job('data/daily', 'data/daily_append', 'stock_daily')
            restore_backup._run_daily_load_pipeline(
                job['job_id'], 'data/daily', 'data/daily_append', 'stock_daily'
            )

            finished = restore_backup._merge_jobs[job['job_id']]
            self.assertEqual(finished['status'], 'completed')
            self.assertEqual(finished['table_latest_date'], '2026-10-21')
            self.assertEqual(finished['append_cleared'], 1)
            self.assertEqual(os.listdir(os.path.join(root, 'data/daily_append')), [])
            # 合并后的完整文件要同时含两天
            with open(os.path.join(root, 'data/daily/000001.csv'), encoding='utf-8') as f:
                self.assertEqual(len(f.read().splitlines()), 3)
            self.assertTrue(importer.called)
            self.launch_auto_publish.assert_called_once_with()
            # 打包产物是临时文件，导入后应删掉
            self.assertFalse(os.path.exists(os.path.join(root, 'data/daily/all.csv')))

    def test_etf_daily_pipeline_keeps_all_columns(self):
        # ETF 日线 10 列（2026-10-24 起无 change/turnover），比股票日线多振幅/涨跌幅。
        # 合并与投影必须按 etf_daily 的 schema 走，否则这几列会被悄悄丢掉。
        header = ('code,date,open,close,high,low,volume,amount,'
                  'amplitude,pct_change\n')
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, 'import_csv_to_database',
                          return_value=(True, '导入成功', {})) as importer, \
             patch.object(restore_backup, '_table_latest_date', return_value='2026-10-21'):
            for sub in ('data/etf_daily', 'data/etf_daily_append'):
                os.makedirs(os.path.join(root, sub), exist_ok=True)
            with open(os.path.join(root, 'data/etf_daily/510300.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '510300,2026-10-20,1,1,1,1,100,100,1,1\n')
            with open(os.path.join(root, 'data/etf_daily_append/510300.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '510300,2026-10-21,2,2,2,2,200,200,2,2\n')

            job = restore_backup._register_load_job(
                'data/etf_daily', 'data/etf_daily_append', 'etf_daily'
            )
            restore_backup._run_daily_load_pipeline(
                job['job_id'], 'data/etf_daily', 'data/etf_daily_append', 'etf_daily'
            )

            finished = restore_backup._merge_jobs[job['job_id']]
            self.assertEqual(finished['status'], 'completed')
            self.assertEqual(finished['append_cleared'], 1)

            with open(os.path.join(root, 'data/etf_daily/510300.csv'), encoding='utf-8') as f:
                lines = f.read().splitlines()
            self.assertEqual(lines[0], header.strip())
            self.assertEqual(len(lines), 3)
            schema = importer.call_args.kwargs['schema']
            self.assertIn('amplitude', schema)
            self.assertIn('pct_change', schema)
            self.assertNotIn('turnover', schema)

    def test_index_daily_pipeline_keeps_name_column(self):
        # 指数日线 8 列，比股票日线多 name，且 date 在第 3 列。
        # 合并与投影必须按 index_daily 的 schema 走，否则 name 会被悄悄丢掉。
        header = 'code,name,date,open,close,high,low,volume\n'
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, 'import_csv_to_database',
                          return_value=(True, '导入成功', {})) as importer, \
             patch.object(restore_backup, '_table_latest_date', return_value='2026-10-21'):
            for sub in ('data/index_daily', 'data/index_daily_append'):
                os.makedirs(os.path.join(root, sub), exist_ok=True)
            with open(os.path.join(root, 'data/index_daily/000300.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000300,沪深300,2026-10-20,1,1,1,1,100\n')
            with open(os.path.join(root, 'data/index_daily_append/000300.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000300,沪深300,2026-10-21,2,2,2,2,200\n')

            job = restore_backup._register_load_job(
                'data/index_daily', 'data/index_daily_append', 'index_daily'
            )
            restore_backup._run_daily_load_pipeline(
                job['job_id'], 'data/index_daily', 'data/index_daily_append', 'index_daily'
            )

            finished = restore_backup._merge_jobs[job['job_id']]
            self.assertEqual(finished['status'], 'completed')
            self.assertEqual(finished['append_cleared'], 1)

            with open(os.path.join(root, 'data/index_daily/000300.csv'), encoding='utf-8') as f:
                lines = f.read().splitlines()
            self.assertEqual(lines[0], header.strip())
            self.assertEqual(len(lines), 3)
            schema = importer.call_args.kwargs['schema']
            self.assertIn('name', schema)
            self.assertIn('volume', schema)

    def test_failed_import_keeps_append_dir(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, 'import_csv_to_database',
                          return_value=(False, '导入失败: 连接被拒绝', None)):
            for sub in ('data/daily', 'data/daily_append'):
                os.makedirs(os.path.join(root, sub), exist_ok=True)
            header = 'code,date,open,close,high,low,volume,amount,turnover\n'
            with open(os.path.join(root, 'data/daily/000001.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000001,2026-10-20,1,1,1,1,100,100,0.1\n')
            with open(os.path.join(root, 'data/daily_append/000001.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000001,2026-10-21,2,2,2,2,200,200,0.2\n')

            job = restore_backup._register_load_job('data/daily', 'data/daily_append', 'stock_daily')
            restore_backup._run_daily_load_pipeline(
                job['job_id'], 'data/daily', 'data/daily_append', 'stock_daily'
            )

            finished = restore_backup._merge_jobs[job['job_id']]
            self.assertEqual(finished['status'], 'failed')
            self.assertIn('导入失败', finished['error'])
            # 失败绝不能清空待装载目录，否则这批数据既没进库也没了源文件
            self.assertEqual(os.listdir(os.path.join(root, 'data/daily_append')), ['000001.csv'])
            self.assertFalse(restore_backup._load_batch_succeeded)
            self.launch_auto_publish.assert_not_called()

    def test_explicit_delta_mode_uses_delta_loader(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, '_load_merged_archive',
                          return_value={'rows': 1, 'message': '增量导入成功'}) as loader:
            for sub in ('data/daily', 'data/daily_append'):
                os.makedirs(os.path.join(root, sub), exist_ok=True)
            header = 'code,date,open,close,high,low,volume,amount,turnover\n'
            with open(os.path.join(root, 'data/daily/000001.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000001,2026-10-20,1,1,1,1,100,100,0.1\n')
            with open(os.path.join(root, 'data/daily_append/000001.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000001,2026-10-21,2,2,2,2,200,200,0.2\n')

            job = restore_backup._register_load_job('data/daily', 'data/daily_append', 'stock_daily')
            restore_backup._run_daily_load_pipeline(
                job['job_id'], 'data/daily', 'data/daily_append', 'stock_daily',
                mode='merge_load_delta',
            )

            loader.assert_called_once()
            self.assertEqual(loader.call_args.kwargs['mode'], 'merge_load_delta')
            self.assertEqual(restore_backup._merge_jobs[job['job_id']]['status'], 'completed')

    def test_delta_pipeline_merges_only_pending_codes(self):
        header = 'code,date,open,close,high,low,volume,amount,turnover\n'
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, '_load_merged_archive',
                          return_value={'rows': 1, 'message': '增量导入成功'}) as loader:
            for sub in ('data/daily', 'data/daily_append'):
                os.makedirs(os.path.join(root, sub), exist_ok=True)
            with open(os.path.join(root, 'data/daily/000001.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000001,2026-10-20,1,1,1,1,100,100,0.1\n')
            with open(os.path.join(root, 'data/daily/600000.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '600000,2026-10-20,1,1,1,1,100,100,0.1\n')
            with open(os.path.join(root, 'data/daily_append/000001.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000001,2026-10-21,2,2,2,2,200,200,0.2\n')

            job = restore_backup._register_load_job(
                'data/daily', 'data/daily_append', 'stock_daily'
            )
            restore_backup._run_daily_load_pipeline(
                job['job_id'], 'data/daily', 'data/daily_append', 'stock_daily',
                mode='merge_load_delta',
            )

            finished = restore_backup._merge_jobs[job['job_id']]
            self.assertEqual(finished['status'], 'completed')
            self.assertEqual(finished['total'], 1)
            loader.assert_called_once()
            manifest = loader.call_args.args[1]
            self.assertEqual(
                list(manifest['datasets']['stock_daily']['files']),
                ['000001.csv'],
            )

    def test_delta_pipeline_without_pending_is_noop(self):
        header = 'code,date,open,close,high,low,volume,amount,turnover\n'
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, '_load_merged_archive',
                          return_value={'rows': 1, 'message': '增量导入成功'}) as loader:
            for sub in ('data/daily', 'data/daily_append'):
                os.makedirs(os.path.join(root, sub), exist_ok=True)
            for code in ('000001', '600000'):
                with open(os.path.join(root, f'data/daily/{code}.csv'), 'w', encoding='utf-8') as f:
                    f.write(header + f'{code},2026-10-20,1,1,1,1,100,100,0.1\n')

            job = restore_backup._register_load_job(
                'data/daily', 'data/daily_append', 'stock_daily'
            )
            restore_backup._run_daily_load_pipeline(
                job['job_id'], 'data/daily', 'data/daily_append', 'stock_daily',
                mode='merge_load_delta',
            )

            finished = restore_backup._merge_jobs[job['job_id']]
            self.assertEqual(finished['status'], 'completed')
            self.assertEqual(finished['total'], 0)
            self.assertEqual(finished['loaded_rows'], 0)
            self.assertEqual(finished['import_message'], '没有待装载文件')
            loader.assert_not_called()

    def test_delta_loader_import_progress_updates_stage_without_crashing(self):
        header = 'code,date,open,close,high,low,volume,amount,turnover\n'

        def loader_with_progress(*args, **kwargs):
            kwargs['progress_callback'](
                event='import_start', item_index=0, item_total=1,
            )
            return {'rows': 1, 'message': '增量导入成功'}

        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, '_load_merged_archive',
                          side_effect=loader_with_progress) as loader:
            for sub in ('data/daily', 'data/daily_append'):
                os.makedirs(os.path.join(root, sub), exist_ok=True)
            with open(os.path.join(root, 'data/daily/000001.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000001,2026-10-20,1,1,1,1,100,100,0.1\n')
            with open(os.path.join(root, 'data/daily_append/000001.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000001,2026-10-21,2,2,2,2,200,200,0.2\n')

            job = restore_backup._register_load_job(
                'data/daily', 'data/daily_append', 'stock_daily'
            )
            restore_backup._run_daily_load_pipeline(
                job['job_id'], 'data/daily', 'data/daily_append', 'stock_daily',
                mode='merge_load_delta',
            )

            finished = restore_backup._merge_jobs[job['job_id']]
            self.assertEqual(finished['status'], 'completed', finished.get('error'))
            self.assertEqual(finished['percent'], 100)
            loader.assert_called_once()

    def test_explicit_full_mode_uses_shadow_loader(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, '_load_merged_archive',
                          return_value={'rows': 1, 'message': '全量导入成功'}) as loader:
            for sub in ('data/daily', 'data/daily_append'):
                os.makedirs(os.path.join(root, sub), exist_ok=True)
            header = 'code,date,open,close,high,low,volume,amount,turnover\n'
            with open(os.path.join(root, 'data/daily/000001.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000001,2026-10-20,1,1,1,1,100,100,0.1\n')
            with open(os.path.join(root, 'data/daily_append/000001.csv'), 'w', encoding='utf-8') as f:
                f.write(header + '000001,2026-10-21,2,2,2,2,200,200,0.2\n')

            job = restore_backup._register_load_job('data/daily', 'data/daily_append', 'stock_daily')
            restore_backup._run_daily_load_pipeline(
                job['job_id'], 'data/daily', 'data/daily_append', 'stock_daily',
                mode='merge_load_full',
            )

            loader.assert_called_once()
            self.assertEqual(loader.call_args.kwargs['mode'], 'merge_load_full')
            self.assertEqual(restore_backup._merge_jobs[job['job_id']]['status'], 'completed')


class PendingLoadTests(TestCase):
    """待装载扫描与一键装载：只统计真正有待装载目录的数据集。"""

    def setUp(self):
        restore_backup._merge_jobs.clear()
        restore_backup._load_queue.clear()
        restore_backup._active_merge_job_id = None
        restore_backup._load_batch_succeeded = False

    def tearDown(self):
        restore_backup._merge_jobs.clear()
        restore_backup._load_queue.clear()
        restore_backup._active_merge_job_id = None
        restore_backup._load_batch_succeeded = False

    def _make_dirs(self, root):
        for sub in ('data/daily', 'data/daily_append', 'data/sw_index_download',
                    'data/sw_index_append', 'data/adjust_factors'):
            os.makedirs(os.path.join(root, sub), exist_ok=True)
        for name in ('000001.csv', '600000.csv'):
            open(os.path.join(root, 'data', 'daily_append', name), 'w').close()
        open(os.path.join(root, 'data', 'sw_index_append', '801010.csv'), 'w').close()
        # 快照型：目录里是全部数据，不是待装载
        open(os.path.join(root, 'data', 'adjust_factors', '000001.csv'), 'w').close()

    def test_summary_counts_only_append_dirs(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            self._make_dirs(root)
            summary = restore_backup.pending_load_summary()

        by_table = {item['table_name']: item for item in summary['items']}
        self.assertEqual(by_table['stock_daily']['pending_files'], 2)
        self.assertEqual(by_table['sw_index']['pending_files'], 1)
        # 快照型数据集没有「待装载」概念，不能计入
        self.assertNotIn('fq_factor', by_table)
        self.assertEqual(summary['total'], 3)

    def test_missing_directory_is_zero(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            summary = restore_backup.pending_load_summary()
        self.assertEqual(summary['total'], 0)

    def test_queue_pending_skips_empty_sources(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, '_launch_load_job'):
            self._make_dirs(root)
            queued = restore_backup.queue_pending_loads()

        self.assertEqual({item['table_name'] for item in queued}, {'stock_daily', 'sw_index'})
        self.assertEqual(len(restore_backup._merge_jobs), 2)
        # 第一个直接跑，第二个排队
        statuses = sorted(job['status'] for job in restore_backup._merge_jobs.values())
        self.assertEqual(statuses, ['queued', 'running'])

    def test_queue_skips_sources_already_loading(self):
        # 待装载目录要等装载成功才清空，重复点「立即装载」不能把同一批文件排两遍
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, '_launch_load_job'):
            self._make_dirs(root)
            restore_backup.queue_pending_loads()
            again = restore_backup.queue_pending_loads()

        self.assertEqual(again, [])
        self.assertEqual(len(restore_backup._merge_jobs), 2)

    def test_queue_pending_reports_full_queue_without_losing_queued_job(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, '_launch_load_job'), \
             patch.object(restore_backup, 'MAX_PENDING_LOAD_JOBS', 1):
            self._make_dirs(root)
            os.makedirs(os.path.join(root, 'data/etf_daily'), exist_ok=True)
            os.makedirs(os.path.join(root, 'data/etf_daily_append'), exist_ok=True)
            restore_backup.start_load_pipeline(
                'data/daily', 'data/daily_append', 'stock_daily'
            )
            waiting = restore_backup.start_load_pipeline(
                'data/sw_index_download', 'data/sw_index_append', 'sw_index'
            )
            summary = {
                'total': 1,
                'items': [{
                    'table_name': 'etf_daily',
                    'label': 'ETF 日线',
                    'main_path': 'data/etf_daily',
                    'append_path': 'data/etf_daily_append',
                    'pending_files': 1,
                }],
            }
            with patch.object(restore_backup, 'pending_load_summary', return_value=summary):
                queued = restore_backup.queue_pending_loads()

        self.assertEqual([item['status'] for item in queued], ['queue_full'])
        self.assertIn('装载队列已满', queued[-1]['error'])
        self.assertEqual(len(restore_backup._merge_jobs), 2)
        self.assertEqual(restore_backup._load_queue, [waiting['job_id']])

    def test_endpoint_reports_partial_queue_full(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, '_launch_load_job'), \
             patch.object(restore_backup, 'MAX_PENDING_LOAD_JOBS', 1):
            self._make_dirs(root)
            os.makedirs(os.path.join(root, 'data/etf_daily'), exist_ok=True)
            os.makedirs(os.path.join(root, 'data/etf_daily_append'), exist_ok=True)
            restore_backup.start_load_pipeline(
                'data/daily', 'data/daily_append', 'stock_daily'
            )
            summary = {
                'total': 2,
                'items': [
                    {
                        'table_name': 'etf_daily',
                        'label': 'ETF 日线',
                        'main_path': 'data/etf_daily',
                        'append_path': 'data/etf_daily_append',
                        'pending_files': 1,
                    },
                    {
                        'table_name': 'sw_index',
                        'label': '申万指数',
                        'main_path': 'data/sw_index_download',
                        'append_path': 'data/sw_index_append',
                        'pending_files': 1,
                    },
                ],
            }
            with patch.object(restore_backup, 'pending_load_summary', return_value=summary):
                response = APIClient().post('/api/restore/load_pending/')

        body = json.loads(response.content)
        self.assertEqual(response.status_code, 202)
        self.assertTrue(body['success'])
        self.assertIn('队列已满', body['message'])
        self.assertEqual(body['queued'][-1]['status'], 'queue_full')

    def test_endpoint_reports_nothing_to_load(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            response = APIClient().post('/api/restore/load_pending/')
        body = json.loads(response.content)
        self.assertEqual(response.status_code, 200)
        self.assertTrue(body['success'])
        self.assertEqual(body['queued'], [])

    def test_endpoint_queues_pending_sources(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(restore_backup, '_launch_load_job'):
            self._make_dirs(root)
            response = APIClient().post('/api/restore/load_pending/')

        body = json.loads(response.content)
        self.assertEqual(response.status_code, 202)
        self.assertTrue(body['success'])
        self.assertEqual(len(body['queued']), 2)
        self.assertIn('3 个文件', body['message'])


class MergeByDateTests(SimpleTestCase):
    """合并按 date 去重：同一交易日以追加目录为准，不产生重复行。"""

    def _merge(self, main_lines, append_lines):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            for sub in ('data/daily', 'data/daily_append'):
                os.makedirs(os.path.join(root, sub), exist_ok=True)
            main = os.path.join(root, 'data', 'daily', '000001.csv')
            append = os.path.join(root, 'data', 'daily_append', '000001.csv')
            with open(main, 'w', encoding='utf-8') as f:
                f.write('code,date,open,close,high,low,volume,amount,turnover\n')
                f.writelines(main_lines)
            with open(append, 'w', encoding='utf-8') as f:
                f.write('code,date,open,close,high,low,volume,amount,turnover\n')
                f.writelines(append_lines)

            request = APIRequestFactory().post(
                '/api/restore/mergeItem/',
                data=json.dumps({
                    'main_path': 'data/daily',
                    'append_path': 'data/daily_append',
                    'stock_code': '000001',
                }),
                content_type='application/json',
            )
            response = restore_backup.MergeStockItem.as_view()(request)

            with open(main, encoding='utf-8') as f:
                lines = f.read().splitlines()
        return response, lines

    def test_same_date_is_overwritten_not_duplicated(self):
        # 同一交易日、浮点格式不同：按整行文本比对会被判成「新增」
        response, lines = self._merge(
            main_lines=['000001,2026-10-20,1.0,1.0,1.0,1.0,100,100.0,0.1\n'],
            append_lines=['000001,2026-10-20,1.000,1.000,1.000,1.000,120,120.0,0.2\n'],
        )
        self.assertEqual(response.status_code, 200)
        body = json.loads(response.content)
        self.assertTrue(body['success'])
        self.assertEqual(body['new_lines_added'], 0)
        # 表头 + 一行，且取追加目录的值
        self.assertEqual(len(lines), 2)
        self.assertIn('120', lines[1])

    def test_new_date_is_appended_in_order(self):
        response, lines = self._merge(
            main_lines=['000001,2026-10-20,1,1,1,1,100,100.0,0.1\n'],
            append_lines=[
                '000001,2026-10-21,2,2,2,2,200,200.0,0.2\n',
                '000001,2026-10-19,3,3,3,3,300,300.0,0.3\n',
            ],
        )
        body = json.loads(response.content)
        self.assertEqual(body['new_lines_added'], 2)
        dates = [line.split(',')[1] for line in lines[1:]]
        self.assertEqual(dates, ['2026-10-19', '2026-10-20', '2026-10-21'])


class LoadableTablesTests(SimpleTestCase):
    """三张原先直插的表要能被恢复页识别，列定义与 DDL 对齐。"""

    def test_new_tables_are_loadable(self):
        for table in ('etf_daily', 'index_daily', 'etf_fq_factor'):
            self.assertIn(table, restore_backup.LOADABLE_TABLES)

    def test_etf_daily_is_a_load_source(self):
        # ETF 日线改走 CSV 后要能被「立即装载」扫描到
        tables = [item[0] for item in restore_backup.LOAD_SOURCES]
        self.assertIn('etf_daily', tables)

    def test_etf_fq_factor_is_a_snapshot_load_source(self):
        # ETF 复权因子是快照型：单目录，main 与 append 指向同一处，
        # 装载链路会自动跳过合并阶段
        sources = {item[0]: item for item in restore_backup.LOAD_SOURCES}
        self.assertIn('etf_fq_factor', sources)
        self.assertEqual(sources['etf_fq_factor'][2], 'data/etf_factors')
        self.assertEqual(sources['etf_fq_factor'][3], 'data/etf_factors')

    def test_index_daily_is_a_load_source(self):
        # 指数日线改走 CSV 后要能被「立即装载」扫描到，目录成对出现
        sources = {item[0]: item for item in restore_backup.LOAD_SOURCES}
        self.assertIn('index_daily', sources)
        self.assertEqual(sources['index_daily'][2], 'data/index_daily')
        self.assertEqual(sources['index_daily'][3], 'data/index_daily_append')

    def test_schema_columns(self):
        self.assertEqual(
            _get_restore_columns('etf_daily'),
            ['code', 'date', 'open', 'close', 'high', 'low', 'volume', 'amount',
             'amplitude', 'pct_change'],
        )
        self.assertEqual(
            _get_restore_columns('index_daily'),
            ['code', 'name', 'date', 'open', 'close', 'high', 'low', 'volume'],
        )
        self.assertEqual(_get_restore_columns('etf_fq_factor'), ['code', 'date', 'qfq', 'hfq'])

    def test_timestamp_column_is_date(self):
        for table in ('etf_daily', 'index_daily', 'etf_fq_factor'):
            _, timestamp_col = _get_restore_schema(table)
            self.assertEqual(timestamp_col, 'date')


class FreshnessTests(SimpleTestCase):
    """数据新鲜度：日线类按交易日、低频表按日历天分档，取不到数据不抛异常。

    回归重点：2026-11-09 周一凌晨，数据到周五 11-06 其实是完全最新的；
    旧口径 ``(today - latest).days`` 会算出「滞后 3 天 / stale」把卡片染红。
    """

    # 周五 11-06 是「数据本应更新到」的最近交易日；11-07/08 是周末。
    REFERENCE = date(2026, 11, 6)
    CALENDAR = {
        date(2026, 11, 2): True,
        date(2026, 11, 3): True,
        date(2026, 11, 4): True,
        date(2026, 11, 5): True,
        date(2026, 11, 6): True,
        date(2026, 11, 7): False,
        date(2026, 11, 8): False,
        date(2026, 11, 9): True,
        date(2026, 11, 10): True,
    }

    def setUp(self):
        # 结果带 60 秒缓存，测试之间要清掉，否则第二个用例读到上一个的快照
        from views import freshness_view
        freshness_view._reset_cache()

    def _collect(self, latest, *, reference=None, calendar=None,
                 calendar_error=None, force=False):
        class Conn:
            def execute(self, sql, params=None):
                return [(latest,)]

        calendar = self.CALENDAR if calendar is None else calendar
        published = patch(
            'views.freshness_view.get_published_calendar',
            side_effect=RuntimeError(calendar_error) if calendar_error else None,
            return_value=None if calendar_error else calendar,
        )
        with patch('db.db_pool.get_conn', return_value=Conn()), \
             patch('db.db_pool.put_conn'), \
             patch('views.freshness_view.latest_trading_day',
                   return_value=reference or self.REFERENCE), \
             published, \
             patch('views.freshness_view.get_projected_days', return_value=set()):
            from views.freshness_view import collect_freshness
            return collect_freshness(force=force)

    def test_data_at_latest_trading_day_is_fresh_even_on_monday(self):
        # 截屏场景：日历天差 3 天，但中间全是周末，一个交易日都没缺。
        items = self._collect(self.REFERENCE)
        entry = items['stock_daily']
        self.assertEqual(entry['lag_days'], 0)
        self.assertEqual(entry['state'], 'ok')
        self.assertEqual(entry['lag_unit'], 'trading_day')
        self.assertEqual(entry['reference'], '2026-11-06')
        for table in ('index_daily', 'etf_daily', 'sw_index'):
            self.assertEqual(items[table]['lag_days'], 0)
            self.assertEqual(items[table]['state'], 'ok')

    def test_holiday_does_not_count_as_lag(self):
        holiday_calendar = dict(self.CALENDAR)
        holiday_calendar[date(2026, 11, 5)] = False  # 法定休市
        # 11-04 → 11-06 之间只差 11-06 一个开市日
        items = self._collect(date(2026, 11, 4), calendar=holiday_calendar)
        self.assertEqual(items['stock_daily']['lag_days'], 1)
        self.assertEqual(items['stock_daily']['state'], 'ok')

    def test_multiple_trading_days_behind_is_stale(self):
        # 11-02 → 11-06 差 4 个交易日，超过 SLA 两倍（2）
        items = self._collect(date(2026, 11, 2))
        entry = items['stock_daily']
        self.assertEqual(entry['lag_days'], 4)
        self.assertEqual(entry['state'], 'stale')

    def test_one_trading_day_behind_stays_within_sla(self):
        items = self._collect(date(2026, 11, 5))
        self.assertEqual(items['stock_daily']['lag_days'], 1)
        self.assertEqual(items['stock_daily']['state'], 'ok')

    def test_low_frequency_tables_keep_calendar_day_semantics(self):
        items = self._collect(date.today() - timedelta(days=5))
        entry = items['fq_factor']
        self.assertEqual(entry['lag_days'], 5)  # 日历天，不是交易日
        self.assertEqual(entry['lag_unit'], 'calendar_day')
        self.assertEqual(entry['state'], 'ok')  # SLA 7 天

    def test_calendar_unavailable_falls_back_to_weekdays(self):
        # 基准日设为周一 11-09、数据停在周五 11-06：只数工作日 → 1 天，
        # 不会把周六周日算进去（日历天数会是 3）。
        items = self._collect(
            date(2026, 11, 6), reference=date(2026, 11, 9),
            calendar_error='clickhouse down',
        )
        self.assertEqual(items['stock_daily']['lag_days'], 1)

    def test_empty_table_reports_empty(self):
        items = self._collect(None)
        self.assertEqual(items['stock_daily']['state'], 'empty')

    def test_result_is_cached_for_a_minute(self):
        first = self._collect(date(2026, 11, 6))
        # 数据变了但缓存未过期：仍然返回上一份快照，避免每 3 秒查 7 张表
        second = self._collect(date(2026, 11, 2))
        self.assertEqual(first['stock_daily']['latest'], second['stock_daily']['latest'])

    def test_endpoint_returns_items(self):
        class Conn:
            def execute(self, sql, params=None):
                return [(date(2026, 11, 6),)]

        with patch('db.db_pool.get_conn', return_value=Conn()), \
             patch('db.db_pool.put_conn'), \
             patch('views.freshness_view.latest_trading_day',
                   return_value=self.REFERENCE), \
             patch('views.freshness_view.get_published_calendar',
                   return_value=self.CALENDAR), \
             patch('views.freshness_view.get_projected_days', return_value=set()), \
             patch('views.freshness_view.cached_listing_dates',
                   return_value={}), \
             patch('views.freshness_view.start_collection', return_value=False):
            response = APIClient().get('/api/stocks/data/freshness')
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data['success'])
        self.assertIn('stock_daily', response.data['items'])


class EtfCoverageTests(SimpleTestCase):
    """ETF 历史覆盖率：新鲜度看 max(date) 发现不了「只有最近几天」，这个能。"""

    def setUp(self):
        from views import freshness_view
        freshness_view._reset_cache()
        # 覆盖率是独立缓存，也要清
        freshness_view._coverage_cache['at'] = 0.0
        freshness_view._coverage_cache['data'] = None

    def tearDown(self):
        from views import freshness_view
        freshness_view._reset_cache()
        freshness_view._coverage_cache['at'] = 0.0
        freshness_view._coverage_cache['data'] = None

    def _collect(self, spans, listing=None):
        """spans: [(code, min_date, max_date)]；listing: {code: 上市日}。"""
        class Conn:
            def execute(self, sql, params=None):
                return spans

        with patch('db.db_pool.get_conn', return_value=Conn()), \
             patch('db.db_pool.put_conn'), \
             patch('views.freshness_view.cached_listing_dates',
                   return_value=listing if listing is not None else {}), \
             patch('views.freshness_view.start_collection', return_value=False):
            from views.freshness_view import collect_etf_coverage
            return collect_etf_coverage()

    def test_missing_history_is_stale(self):
        # 上市日 2013-01-01，库里起点 2021-03-01：2020 后的回测区间缺了一段
        coverage = self._collect(
            [('510300', date(2021, 3, 1), date(2026, 10, 26))],
            listing={'510300': '2013-01-01'},
        )
        self.assertEqual(coverage['total'], 1)
        self.assertEqual(coverage['covered'], 0)
        self.assertEqual(coverage['missing'], 1)
        self.assertEqual(coverage['state'], 'stale')

    def test_history_gap_before_2020_is_not_missing(self):
        """早期全量回填批次起点 2016-11-14 造成的历史缺口不影响 2020 后回测。

        实测有 112 只 2010~2016 上市的老 ETF 都是这种形态，页面报「缺历史」
        会让人误以为回测数据有问题。
        """
        coverage = self._collect(
            [('510300', date(2016, 11, 14), date(2026, 11, 12))],
            listing={'510300': '2013-01-01'},
        )
        self.assertEqual(coverage['total'], 1)
        self.assertEqual(coverage['covered'], 1)
        self.assertEqual(coverage['missing'], 0)
        self.assertEqual(coverage['state'], 'ok')

    def test_gap_starting_after_2020_is_missing(self):
        """库里起点晚于 2020-01-01 且不是新上市，回测区间确实缺一段。"""
        coverage = self._collect(
            [('510300', date(2022, 5, 6), date(2026, 10, 26))],
            listing={'510300': '2013-01-01'},
        )
        self.assertEqual(coverage['covered'], 0)
        self.assertEqual(coverage['missing'], 1)
        self.assertEqual(coverage['state'], 'stale')

    def test_history_starting_at_listing_date_is_covered(self):
        # 上市日 2020-11-16，库里起点 2020-11-16：完整
        coverage = self._collect(
            [('588000', date(2020, 11, 16), date(2026, 10, 26))],
            listing={'588000': '2020-11-16'},
        )
        self.assertEqual(coverage['covered'], 1)
        self.assertEqual(coverage['missing'], 0)
        self.assertEqual(coverage['state'], 'ok')

    def test_late_listed_etf_is_not_counted_as_missing(self):
        """2026 年才上市的 ETF 本来就没有更早的历史，不能算缺失。

        这是旧口径「1714 只里仅 0 只有历史」错误的根源：固定 2015-02-01 阈值
        把上市晚的新 ETF 全算成缺失。
        """
        coverage = self._collect(
            [('159065', date(2026, 6, 26), date(2026, 10, 26))],
            listing={'159065': '2026-06-26'},
        )
        self.assertEqual(coverage['covered'], 1)
        self.assertEqual(coverage['missing'], 0)
        self.assertEqual(coverage['state'], 'ok')

    def test_unknown_listing_date_is_counted_separately(self):
        coverage = self._collect(
            [('159999', date(2026, 6, 26), date(2026, 10, 26))],
            listing={},
        )
        self.assertEqual(coverage['young'], 1)
        self.assertEqual(coverage['covered'], 0)
        self.assertEqual(coverage['missing'], 0)

    def test_empty_table_is_empty(self):
        coverage = self._collect([])
        self.assertEqual(coverage['state'], 'empty')

    def test_query_error_is_error_not_crash(self):
        class Conn:
            def execute(self, sql, params=None):
                raise RuntimeError('clickhouse down')

        with patch('db.db_pool.get_conn', return_value=Conn()), \
             patch('db.db_pool.put_conn'):
            from views.freshness_view import collect_etf_coverage
            coverage = collect_etf_coverage()
        self.assertEqual(coverage['state'], 'error')

    def test_result_is_cached(self):
        first = [('510300', date(2016, 10, 10), date(2026, 10, 26))]
        listing = {'510300': '2013-01-01'}
        first_result = self._collect(first, listing=listing)
        # 第二次查询换数据，缓存期内仍返回第一份
        coverage = self._collect(
            [('510300', date(2026, 1, 1), date(2026, 10, 26))],
            listing={'510300': '2026-01-01'},
        )
        self.assertEqual(coverage['covered'], first_result['covered'])
        self.assertEqual(coverage['missing'], first_result['missing'])


class LoadJobRecoveryTests(TestCase):
    """重启后残留的装载任务要能收口，界面不能永远显示「排队中」。"""

    def setUp(self):
        restore_backup._merge_jobs.clear()
        restore_backup._load_queue.clear()
        restore_backup._active_merge_job_id = None
        restore_backup._load_batch_succeeded = False

    def tearDown(self):
        restore_backup._merge_jobs.clear()
        restore_backup._load_queue.clear()
        restore_backup._active_merge_job_id = None
        restore_backup._load_batch_succeeded = False

    def test_recover_marks_stale_jobs_failed(self):
        LoadJob.objects.create(
            job_id='job-queued', dataset_id='stock_daily', table_name='stock_daily',
            status=LoadJob.STATUS_QUEUED,
        )
        LoadJob.objects.create(
            job_id='job-running', dataset_id='index_daily', table_name='index_daily',
            status=LoadJob.STATUS_RUNNING,
        )
        LoadJob.objects.create(
            job_id='job-done', dataset_id='etf_daily', table_name='etf_daily',
            status=LoadJob.STATUS_COMPLETED,
        )

        result = restore_backup.recover_load_jobs()

        self.assertEqual(result['interrupted'], 2)
        self.assertEqual(LoadJob.objects.get(job_id='job-queued').status, LoadJob.STATUS_FAILED)
        self.assertEqual(LoadJob.objects.get(job_id='job-running').status, LoadJob.STATUS_FAILED)
        self.assertEqual(LoadJob.objects.get(job_id='job-done').status, LoadJob.STATUS_COMPLETED)
        self.assertIn('重新装载', LoadJob.objects.get(job_id='job-queued').error_message)

    def test_recover_is_noop_without_stale_jobs(self):
        LoadJob.objects.create(
            job_id='job-done', dataset_id='etf_daily', table_name='etf_daily',
            status=LoadJob.STATUS_COMPLETED,
        )

        self.assertEqual(restore_backup.recover_load_jobs(), {'interrupted': 0})

    def test_latest_load_job_prefers_running_over_queued(self):
        restore_backup._merge_jobs.update({
            'job-running': {
                'job_id': 'job-running', 'status': 'running', 'stage': 'merging',
                'table_name': 'stock_daily', 'queue_position': 0,
                'completed': 80, 'total': 100,
                'success_count': 78, 'failed_count': 2,
                'current_code': '000001', 'total_new_lines': 12345,
            },
            'job-queued': {
                'job_id': 'job-queued', 'status': 'queued', 'stage': 'queued',
                'table_name': 'index_daily', 'queue_position': 1,
            },
        })

        payload = restore_backup.latest_load_job()

        self.assertEqual(payload['job_id'], 'job-running')
        self.assertEqual(payload['queued_count'], 1)
        self.assertEqual(payload['completed_files'], 80)
        self.assertEqual(payload['total_files'], 100)
        self.assertEqual(payload['success_count'], 78)
        self.assertEqual(payload['failed_count'], 2)
        self.assertEqual(payload['current_code'], '000001')
        self.assertEqual(payload['merged_rows'], 12345)
        self.assertEqual(payload['queued_jobs'], [{
            'job_id': 'job-queued',
            'label': '指数日线',
            'table_name': 'index_daily',
            'queue_position': 1,
        }])

    def test_latest_load_job_falls_back_to_queue_head(self):
        restore_backup._merge_jobs.update({
            'job-a': {
                'job_id': 'job-a', 'status': 'queued', 'stage': 'queued',
                'table_name': 'index_daily', 'queue_position': 1,
            },
        })

        payload = restore_backup.latest_load_job()

        self.assertEqual(payload['job_id'], 'job-a')
        self.assertEqual(payload['queued_count'], 0)

    def test_status_endpoint_reads_persisted_job_after_memory_is_lost(self):
        LoadJob.objects.create(
            job_id='job-persisted',
            dataset_id='stock_daily',
            table_name='stock_daily',
            status=LoadJob.STATUS_COMPLETED,
            stage='completed',
            loaded_rows=120,
            table_latest_date='2026-10-23',
            source_task_ids='["task-a"]',
        )

        response = APIClient().get(
            '/api/restore/pipeline/status',
            {'job_id': 'job-persisted'},
        )

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json()['success'])
        self.assertEqual(response.json()['job']['job_id'], 'job-persisted')
        self.assertEqual(response.json()['job']['status'], 'completed')
        self.assertEqual(response.json()['job']['loaded_rows'], 120)
        self.assertEqual(response.json()['job']['source_task_ids'], ['task-a'])

    def test_status_endpoint_returns_404_for_unknown_job(self):
        response = APIClient().get(
            '/api/restore/pipeline/status',
            {'job_id': 'does-not-exist'},
        )

        self.assertEqual(response.status_code, 404)
        self.assertFalse(response.json()['success'])
