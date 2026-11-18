"""迁移 0024：把「双源无成份但错误文本为空」的失败记录规范化为无数据。

0023 依赖 error_message 里的两个解析异常标记，而 2026-11-07 那批任务由更早
一版代码执行，只打日志不写错误文本，0023 命中 0 行。这里锁住 0024 的判定边界：
窗口内 + 空错误才规范化，真实故障与其它任务类型一律不动。
"""

import datetime
from importlib import import_module

from django.apps import apps as global_apps
from django.test import TestCase

from stocks.models import Task

MIGRATION = import_module(
    'stocks.migrations.0024_normalize_blank_error_index_no_data'
)


class Migration0024Tests(TestCase):
    def setUp(self):
        Task.objects.all().delete()
        self.in_window = datetime.datetime(2026, 11, 7, 20, 0, 0)
        self.out_of_window = datetime.datetime(2026, 11, 8, 10, 0, 0)

    def _insert(self, task_id, *, created_at, task_type='INDEX_COMPONENTS_Update',
                status='失败', error='', load_status=''):
        return Task.objects.create(
            task_id=task_id,
            task_type=task_type,
            task_desc=task_id,
            task_params='{"code": "480003"}',
            status=status,
            created_at=created_at,
            error_message=error,
            load_status=load_status,
        )

    def _run(self):
        MIGRATION.normalize_blank_error_index_no_data(global_apps, None)

    def test_blank_error_rows_in_window_are_normalized(self):
        self._insert('blank', created_at=self.in_window)
        self._insert('whitespace', created_at=self.in_window, error='   ')

        self._run()

        for task_id in ('blank', 'whitespace'):
            row = Task.objects.get(task_id=task_id)
            self.assertEqual(row.status, '成功', task_id)
            self.assertEqual(row.load_status, 'no_data', task_id)

    def test_real_failures_and_other_rows_are_untouched(self):
        self._insert('ssl', created_at=self.in_window,
                     error="指数 480007 sina: SSLEOFError")
        self._insert('outside-window', created_at=self.out_of_window)
        self._insert('other-type', created_at=self.in_window,
                     task_type='STOCK_Update')
        self._insert('already-success', created_at=self.in_window, status='成功')

        self._run()

        for task_id in ('ssl', 'outside-window', 'other-type'):
            self.assertEqual(Task.objects.get(task_id=task_id).status, '失败', task_id)
        self.assertEqual(
            Task.objects.get(task_id='already-success').load_status, ''
        )

    def test_is_idempotent(self):
        self._insert('blank', created_at=self.in_window)

        self._run()
        self._run()

        self.assertEqual(
            Task.objects.filter(status='成功', load_status='no_data').count(), 1
        )
