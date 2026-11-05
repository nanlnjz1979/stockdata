"""装载失败判定要看当天最后一次装载的结果，而不是当天有没有失败过。"""

from datetime import datetime
from unittest.mock import patch

from django.test import TestCase
from rest_framework.test import APIClient

from stocks.models import LoadJob


class RetryLoadStatusTests(TestCase):
    """重试是正常流程：早先失败、后来成功，数据集不该继续显示「装载失败」。"""

    url = '/api/stocks/update/incremental/status'
    day = datetime(2026, 11, 3, 12, 0, 0)

    def setUp(self):
        self.client = APIClient()
        self.pending = {'total': 0, 'items': []}

    def _make_job(self, job_id, status, hour):
        return LoadJob.objects.create(
            job_id=job_id,
            dataset_id='sw_index',
            table_name='sw_index',
            label='sw_index',
            status=status,
            created_at=self.day.replace(hour=hour),
            started_at=self.day.replace(hour=hour),
            ended_at=self.day.replace(hour=hour, minute=5),
            loaded_rows=100,
            table_latest_date='2026-11-02',
            source_task_ids='[]',
        )

    def _status(self):
        with patch('views.restore_backup.pending_load_summary', return_value=self.pending), \
                patch('views.views._clickhouse_daily_coverage',
                      return_value=('2026-11-02', set(), set(), True)):
            return self.client.get(self.url, {
                'date': self.day.date().isoformat(),
            }).json()

    def test_failed_then_succeeded_is_not_reported_as_failed(self):
        self._make_job('earlier-failed', LoadJob.STATUS_FAILED, 18)
        self._make_job('later-ok', LoadJob.STATUS_COMPLETED, 19)

        body = self._status()
        sw = next(item for item in body['datasets'] if item['dataset_id'] == 'sw_index')

        self.assertNotEqual(sw['status'], '装载失败')
        self.assertNotEqual(sw['status_tone'], 'error')
        self.assertEqual(sw['loaded_rows'], 100)

    def test_last_job_failed_is_reported_as_failed(self):
        self._make_job('earlier-ok', LoadJob.STATUS_COMPLETED, 18)
        self._make_job('later-failed', LoadJob.STATUS_FAILED, 19)

        body = self._status()
        sw = next(item for item in body['datasets'] if item['dataset_id'] == 'sw_index')

        self.assertEqual(sw['status'], '装载失败')
        self.assertEqual(sw['status_tone'], 'error')
