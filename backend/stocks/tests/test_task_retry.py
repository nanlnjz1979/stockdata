"""任务失败自动重试：原任务保留失败记录，新任务按原参数重新入队。

重试的边界要卡死：只重试一次，否则接口改版/代码 bug 这类持续性故障会让队列
在几千条任务上无限循环。
"""

from django.test import TestCase

from stocks.models import Task
from stocks.tasks.QueueUpdateTask import MAX_TASK_ATTEMPTS, _should_retry, enqueue_retry
from stocks.tasks.tasksOrm import QtasksOrm


class TaskRetryTests(TestCase):
    def setUp(self):
        Task.objects.all().delete()
        self.orm = QtasksOrm.get_instance()

    def _item(self, attempt=0):
        return {
            'task_id': 't1',
            'task_type': 'STOCK_Update',
            'task_desc': '更新 000001',
            'task_params': '{"code": "000001"}',
            'priority': 5,
            'status': '失败',
            'attempt': attempt,
        }

    def test_first_failure_is_requeued(self):
        new_id = enqueue_retry(self.orm, self._item())

        self.assertIsNotNone(new_id)
        task = self.orm.get_task(new_id)
        self.assertEqual(task['status'], '待处理')
        self.assertEqual(task['attempt'], 1)
        # 原参数原样带过去，重试不是重新生成任务
        self.assertEqual(task['task_params'], '{"code": "000001"}')
        # 优先级递减，排到队尾，天然形成退避
        self.assertEqual(task['priority'], 4)
        self.assertIn('第 1 次重试', task['task_desc'])

    def test_second_failure_is_not_requeued(self):
        self.assertIsNone(enqueue_retry(self.orm, self._item(attempt=1)))
        self.assertEqual(Task.objects.count(), 0)

    def test_should_retry_boundary(self):
        self.assertTrue(_should_retry({'attempt': 0}))
        self.assertFalse(_should_retry({'attempt': MAX_TASK_ATTEMPTS - 1}))
        # 历史数据没有 attempt 字段、或字段损坏时，按首次执行处理（允许重试一次）
        self.assertTrue(_should_retry({}))
        self.assertTrue(_should_retry({'attempt': 'bad'}))

    def test_original_task_is_untouched(self):
        self.orm.insert_task('t1', 'STOCK_Update', '更新 000001', '{}', 5, '失败')
        enqueue_retry(self.orm, self._item())
        original = self.orm.get_task('t1')
        self.assertEqual(original['status'], '失败')
        self.assertEqual(original['attempt'], 0)
        self.assertEqual(Task.objects.count(), 2)

    def test_non_retryable_failure_is_not_requeued(self):
        self.assertIsNone(enqueue_retry(self.orm, self._item(), retryable=False))
        self.assertEqual(Task.objects.count(), 0)
