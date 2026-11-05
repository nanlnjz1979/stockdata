"""装载回填不得把「本次无产出」的任务改写成已完成。"""

from datetime import datetime

from django.test import TestCase

from stocks.models import Task
from views import restore_backup


class NoDataBackfillTests(TestCase):
    """`no_data` 任务本次没产出 CSV，装载回填不能把它改成 completed。

    回填按代码反查任务行，会命中同一代码的历史任务行。若无视既有
    `no_data` 标记直接改成 completed，这些「本次没有新数据」的任务就被算进
    「下载完成」，数据集永远显示「待入库」（2026-11-03 ETF 实测：
    下载完成 3381、已入库 358，差额全部来自这里）。
    """

    def _make_task(self, task_id, code, load_status):
        return Task.objects.create(
            task_id=task_id,
            task_type='ETF_Update',
            task_desc='test',
            task_params='{"code":"%s","start_date":"2026-11-03","end_date":"2026-11-03"}' % code,
            status='成功',
            load_status=load_status,
        )

    def test_no_data_task_keeps_its_mark_after_backfill(self):
        self._make_task('noop', '510010', 'no_data')

        updated = restore_backup._backfill_task_load_state_by_code(
            'etf_daily',
            [{'name': '510010.csv'}],
            {'job_id': 'job-1', 'append_path': 'data/etf_daily_append'},
        )

        self.assertEqual(updated, 0)
        self.assertEqual(Task.objects.get(task_id='noop').load_status, 'no_data')

    def test_produced_task_is_backfilled_to_completed(self):
        self._make_task('produced', '510020', '')

        updated = restore_backup._backfill_task_load_state_by_code(
            'etf_daily',
            [{'name': '510020.csv'}],
            {'job_id': 'job-2', 'append_path': 'data/etf_daily_append'},
        )

        self.assertEqual(updated, 1)
        self.assertEqual(Task.objects.get(task_id='produced').load_status, 'completed')
