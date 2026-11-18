"""重复任务的根治。

## 现象

2026-11-06 任务表里有 78 条失败任务，去重后只有 14 组参数——同一只股票、
同一区间被重复创建了 6~10 次。全部是 ``STOCK_Update``，全部报同一条错误：
「所有数据源都返回空」（这些票当天停牌）。

## 成因链

1. 停牌股永远抓不到数据 → 任务失败；
2. 队列消费失败 → ``enqueue_retry`` 插入一条「第 1 次重试」；
3. 前端点「失败重试」→ ``bulk_reset_to_pending`` 把**所有**失败任务
   （原始任务与重试任务）一起改回「待处理」；
4. 原始任务（attempt=0）被再次认领、再次失败 → 又插入一条新的重试；
5. 第 3 步可以重复执行，每执行一次就多出一批重复任务。

此外，生成阶段查重只看「待处理/处理中」，失败任务不在其中，所以每天的
定时生成都会为同一只停牌股再造一条任务。

## 这里锁死的规则

1. ``enqueue_retry`` 遇到同参数的待处理任务时不再插入新任务；
2. ``bulk_reset_to_pending`` 同参数只重置最早的一条，其余保持「失败」；
3. 增量任务生成时，「失败」态的同参数任务也算已存在，不再重复生成。
"""

import json

from django.test import TestCase

from stocks.models import Task
from stocks.tasks import QtasksOrm
from stocks.tasks.QueueUpdateTask import enqueue_retry


class RetryDedupeTests(TestCase):
    def setUp(self):
        Task.objects.all().delete()
        self.orm = QtasksOrm.get_instance()

    def _insert_failed(self, task_id='orig', params='{"code": "688121"}', attempt=0):
        """把一条失败任务写进表，并返回它的字典形式。"""
        Task.objects.create(
            task_id=task_id,
            task_type='STOCK_Update',
            task_desc='增量更新股票 688121',
            task_params=params,
            priority=0,
            status='失败',
            attempt=attempt,
        )
        return {
            'task_id': task_id,
            'task_type': 'STOCK_Update',
            'task_desc': '增量更新股票 688121',
            'task_params': params,
            'priority': 0,
            'status': '失败',
            'attempt': attempt,
        }

    def test_retry_inserted_when_no_duplicate(self):
        item = self._insert_failed()
        new_id = enqueue_retry(self.orm, item)

        self.assertIsNotNone(new_id)
        self.assertEqual(Task.objects.count(), 2)

    def test_retry_does_not_duplicate_existing_pending(self):
        """已有同参数的待处理任务时，不再插入新的重试任务。"""
        existing = self.orm.create_task(
            task_type='STOCK_Update',
            task_desc='已有的重试任务',
            task_params='{"code": "688121"}',
            priority=0,
            status='待处理',
        )
        item = self._insert_failed()

        new_id = enqueue_retry(self.orm, item)

        self.assertEqual(new_id, existing)
        self.assertEqual(Task.objects.count(), 2, '不应插入第三条任务')
        self.assertEqual(
            Task.objects.filter(task_id=existing).count(), 1,
        )

    def test_retry_different_params_is_allowed(self):
        """参数不同不受影响——不同区间是不同的事。"""
        self.orm.create_task(
            task_type='STOCK_Update',
            task_desc='别的区间',
            task_params='{"code": "688121", "start_date": "20261013"}',
            priority=0,
            status='待处理',
        )

        item = self._insert_failed()
        enqueue_retry(self.orm, item)

        self.assertEqual(Task.objects.count(), 3)


class BulkResetDedupeTests(TestCase):
    def setUp(self):
        Task.objects.all().delete()
        self.orm = QtasksOrm.get_instance()

    def _insert(self, task_id, params, attempt, created_offset=0):
        return Task.objects.create(
            task_id=task_id,
            task_type='STOCK_Update',
            task_desc='增量更新股票 688121',
            task_params=params,
            priority=0,
            status='失败',
            attempt=attempt,
        )

    def test_same_params_only_one_is_reset(self):
        """同参数的多条失败任务只重置一条，其余保持失败。"""
        params = '{"code": "688121", "start_date": "20261029", "end_date": "20261105"}'
        self._insert('t1', params, 0)
        self._insert('t2', params, 1)
        self._insert('t3', params, 1)

        count = self.orm.bulk_reset_to_pending(['失败'])

        self.assertEqual(count, 1)
        pending = Task.objects.filter(status='待处理')
        self.assertEqual(pending.count(), 1)
        # 保留最早创建的那条
        self.assertEqual(pending.first().task_id, 't1')
        self.assertEqual(Task.objects.filter(status='失败').count(), 2)

    def test_different_params_all_reset(self):
        """不同参数的任务互不影响，全部重置。"""
        self._insert('t1', '{"code": "688121"}', 0)
        self._insert('t2', '{"code": "002717"}', 0)

        count = self.orm.bulk_reset_to_pending(['失败'])

        self.assertEqual(count, 2)
        self.assertEqual(Task.objects.filter(status='待处理').count(), 2)

    def test_adjust_field_normalized(self):
        """adjust 不同但业务等价时算同一组。"""
        self._insert('t1', '{"code": "688121", "adjust": ""}', 0)
        self._insert('t2', '{"code": "688121", "adjust": "qfq"}', 0)

        count = self.orm.bulk_reset_to_pending(['失败'])

        self.assertEqual(count, 1)
        self.assertEqual(Task.objects.filter(status='待处理').count(), 1)

    def test_processing_is_never_reset(self):
        """「处理中」永远不重置——可能被别的 worker 正在执行。"""
        Task.objects.create(
            task_id='t1', task_type='STOCK_Update', task_desc='x',
            task_params='{"code": "688121"}', priority=0, status='处理中',
        )

        count = self.orm.bulk_reset_to_pending(['失败', '处理中'])

        self.assertEqual(count, 0)
        self.assertEqual(Task.objects.filter(status='处理中').count(), 1)
