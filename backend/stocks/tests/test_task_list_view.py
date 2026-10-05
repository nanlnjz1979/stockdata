"""任务重试接口的异常处理。

回归：`for status in status_list` 曾把 status 变成函数局部变量，使同一函数里
`status=status.HTTP_500_INTERNAL_SERVER_ERROR` 抛 UnboundLocalError——即 ORM
一旦出错，错误处理分支自己再炸一次，接口直接 500 崩溃而不是返回结构化错误。
"""

from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory

from views.task_list_view import TaskListView


class RetryErrorHandlingTests(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()

    def _post(self, data, orm):
        request = self.factory.post('/stocks/tasks/retry', data, format='json')
        with patch('views.task_list_view.QtasksOrm', return_value=orm):
            return TaskListView.as_view()(request)

    def test_orm_failure_returns_500_instead_of_crashing(self):
        orm = MagicMock()
        orm.count_tasks.side_effect = RuntimeError('boom')

        response = self._post({'status': ['待处理']}, orm)

        self.assertEqual(response.status_code, 500)
        self.assertFalse(response.data['success'])
        self.assertIn('boom', response.data['error'])

    def test_empty_status_list_is_a_noop(self):
        orm = MagicMock()
        orm.count_tasks.return_value = 0

        response = self._post({'status': []}, orm)

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data['success'])
        self.assertEqual(response.data['count'], 0)
        self.assertFalse(orm.list_tasks.called)

    def test_statuses_are_queried_and_retried(self):
        orm = MagicMock()
        orm.count_tasks.return_value = 1
        orm.list_tasks.side_effect = lambda status, limit: [
            {'task_id': f'{status}-1'}
        ]

        response = self._post({'status': ['失败', '待处理']}, orm)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data['count'], 2)
        self.assertEqual(orm.list_tasks.call_count, 2)
        self.assertEqual(orm.update_task_status.call_count, 2)
