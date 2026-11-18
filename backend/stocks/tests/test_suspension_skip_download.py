"""下载链路跳过停牌股。

停牌股当天没有任何成交，行情源必然拿不到数据。2026-11-06 实测 6 只停牌
股在任务表里产生了 78 条重复失败任务。这里锁定两条规则：

1. 停牌股在**生成阶段**就不生成任务（不占用队列）；
2. 停牌股在**执行阶段**被跳过，任务记成功且标记「无新数据」——
   停牌不是「下载完成」，不能算进今日增量闭环。
"""

import json
from datetime import date
from unittest.mock import MagicMock, patch

from django.test import TestCase, TransactionTestCase

from stocks.models import StockSuspension, Task
from stocks.tasks import QtasksOrm
from stocks.tasks import QueueUpdateTask as queue_module
from stocks.tasks.incremental_update import IncrementalUpdateTask


class SuspensionSkipDownloadTests(TestCase):
    def setUp(self):
        Task.objects.all().delete()
        StockSuspension.objects.all().delete()
        self.day = date(2026, 11, 6)
        StockSuspension.objects.create(
            trade_date=self.day, market='sh', code='688121',
            name='*ST卓然', source=StockSuspension.SOURCE_SINA,
        )
        self.orm = QtasksOrm.get_instance()

    def test_run_skips_suspended_stock(self):
        """停牌股执行时直接跳过，不调用行情源。"""
        fetcher = MagicMock()
        task = IncrementalUpdateTask(self.orm)

        with patch('stocks.tasks.incremental_update.AkshareFetcher',
                   return_value=fetcher):
            result = task.run(
                conn=None,
                params_str=json.dumps({
                    'code': '688121',
                    'start_date': '20261029',
                    'end_date': '20261106',
                    'adjust': '',
                }),
            )

        self.assertTrue(result, '停牌应按正常跳过处理，不是失败')
        fetcher.fetch_stock_daily.assert_not_called()
        self.assertTrue(task.no_new_data, '停牌不是下载完成，应标记无新数据')

    def test_run_still_fetches_normal_stock(self):
        """正常在市的股票照常抓取。"""
        import pandas as pd

        frame = pd.DataFrame({
            'date': [pd.Timestamp('2026-11-05').date()],
            'open': [10.0], 'close': [10.5], 'high': [10.6],
            'low': [9.9], 'volume': [1000.0],
        })
        fetcher = MagicMock()
        fetcher.fetch_stock_daily.return_value = frame
        task = IncrementalUpdateTask(self.orm)

        with patch('stocks.tasks.incremental_update.AkshareFetcher',
                   return_value=fetcher):
            with patch('stocks.tasks.incremental_update._reject_amplified_daily',
                       return_value=frame):
                with patch('stocks.tasks.incremental_update.save_to_csv',
                           return_value=1):
                    result = task.run(
                        conn=None,
                        params_str=json.dumps({
                            'code': '000001',
                            'start_date': '20261104',
                            'end_date': '20261106',
                            'adjust': '',
                        }),
                    )

        fetcher.fetch_stock_daily.assert_called_once()
        self.assertTrue(result)
        self.assertFalse(task.no_new_data)

    def test_reused_task_clears_no_new_data_after_suspension(self):
        """同一任务实例复用时，正常下载不能继承上一次停牌状态。"""
        import pandas as pd

        frame = pd.DataFrame({
            'date': [pd.Timestamp('2026-11-05').date()],
            'open': [10.0], 'close': [10.5], 'high': [10.6],
            'low': [9.9], 'volume': [1000.0],
        })
        fetcher = MagicMock()
        fetcher.fetch_stock_daily.return_value = frame
        task = IncrementalUpdateTask(self.orm)

        with patch('stocks.tasks.incremental_update.AkshareFetcher',
                   return_value=fetcher), \
                patch('stocks.tasks.incremental_update._reject_amplified_daily',
                      return_value=frame), \
                patch('stocks.tasks.incremental_update.save_to_csv',
                      return_value=1):
            suspended_result = task.run(
                conn=None,
                params_str=json.dumps({
                    'code': '688121',
                    'start_date': '20261029',
                    'end_date': '20261106',
                    'adjust': '',
                }),
            )
            normal_result = task.run(
                conn=None,
                params_str=json.dumps({
                    'code': '000001',
                    'start_date': '20261104',
                    'end_date': '20261106',
                    'adjust': '',
                }),
            )

        self.assertTrue(suspended_result)
        self.assertTrue(normal_result)
        self.assertFalse(task.no_new_data)


class SuspensionSkipGenerateTests(TestCase):
    """生成阶段跳过停牌股。"""

    def setUp(self):
        Task.objects.all().delete()
        StockSuspension.objects.all().delete()
        StockSuspension.objects.create(
            trade_date=date(2026, 11, 6), market='sh', code='688121',
            name='*ST卓然', source=StockSuspension.SOURCE_SINA,
        )

    def test_suspended_code_is_not_generated(self):
        orm = QtasksOrm.get_instance()
        task = IncrementalUpdateTask(orm)
        last_dates = {'688121': date(2026, 10, 28), '000001': date(2026, 10, 28)}
        stocks = [{'code': code, 'listing_date': None} for code in last_dates]

        with patch('stocks.tasks.incremental_update.FileConfig.get',
                   return_value='csv'), \
                patch('stocks.tasks.incremental_update._get_all_stocks_last_date_cvs',
                      return_value=last_dates), \
                patch('global_config.stock_info.StockInfo.get_all_stocks',
                      return_value=stocks), \
                patch('stocks.tasks.incremental_update.latest_trading_day',
                      return_value=date(2026, 11, 6)), \
                patch('stocks.tasks.incremental_update.is_all_holiday',
                      return_value=False):
            result = task.generate(task_type='STOCK_Update')

        self.assertEqual(result['generated'], 1, '只有正常在市的股票生成任务')
        self.assertEqual(result['skipped_suspended'], 1)
        codes = [json.loads(t.task_params).get('code')
                 for t in Task.objects.all()]
        self.assertNotIn('688121', codes)
        self.assertIn('000001', codes)


class SuspensionQueueWorkerTests(TransactionTestCase):
    """停牌任务通过真实队列 worker 后不失败、不重试。

    worker 会按后台线程生命周期关闭 Django 连接；``TestCase`` 的外层事务
    不允许这样关闭调用方连接，因此这里使用不包事务的 ``TransactionTestCase``。
    """

    def setUp(self):
        Task.objects.all().delete()
        StockSuspension.objects.all().delete()
        self.day = date(2026, 11, 6)
        StockSuspension.objects.create(
            trade_date=self.day, market='sh', code='688121',
            name='*ST卓然', source=StockSuspension.SOURCE_SINA,
        )

    def test_worker_marks_suspension_as_no_data_without_retry(self):
        task_row = Task.objects.create(
            task_id='suspended-worker-task',
            task_type='STOCK_Update',
            task_desc='增量更新股票 688121',
            task_params=json.dumps({
                'code': '688121',
                'start_date': '20261029',
                'end_date': '20261106',
                'adjust': '',
            }),
            priority=1,
            status='待处理',
        )
        ctrl = queue_module.get_queue_ctrl()
        ctrl['stop_event'].clear()
        with ctrl['thread_lock']:
            ctrl['active_threads'] = 1
            ctrl['completed_types'] = set()
            ctrl['completed_task_ids'] = {}
            ctrl['state'].update({
                'running': True,
                'paused': False,
                'stopped': False,
                'updated_count': 0,
                'success_count': 0,
                'failed_count': 0,
                'retry_count': 0,
                'failure_rate': 0.0,
                'total_codes': 1,
                'initial_pending_count': 1,
                'pending_count': 1,
                'processing_count': 0,
                'current_codes': [],
                'started_at': None,
                'ended_at': None,
                'stopping': False,
                'message': '测试中',
                'circuit_break_message': '',
                'last_failure_error': '',
            })

        try:
            with patch.object(queue_module, 'get_conn', return_value=None), \
                    patch.object(queue_module, '_run_finalizers'), \
                    patch.object(queue_module, '_wait_random_request_delay',
                                 return_value=False), \
                    patch('stocks.tasks.incremental_update.AkshareFetcher') as fetcher:
                queue_module._worker_thread()
        finally:
            ctrl['stop_event'].clear()

        task_row.refresh_from_db()
        self.assertEqual(task_row.status, '成功')
        self.assertEqual(task_row.load_status, 'no_data')
        self.assertEqual(Task.objects.filter(status='待处理').count(), 0)
        self.assertEqual(Task.objects.filter(task_id=task_row.task_id).count(), 1)
        fetcher.assert_not_called()
        # 回归：no_data 任务不能进 completed_task_ids。否则 finalize 会把它
        # 当作 source_task_ids 无差别回填成 completed，覆盖掉 no_data，
        # 数据集就一直显示「待入库」（2026-11-18 ETF 530080 实测）。
        with ctrl['thread_lock']:
            self.assertTrue(all(
                task_row.task_id not in ids
                for ids in ctrl['completed_task_ids'].values()
            ), 'no_data 任务不应出现在 finalized 的回填清单里')
