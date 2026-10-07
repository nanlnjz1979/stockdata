"""任务批量接口（TaskListView / TaskItemView）的行为。

- POST /tasks/retry：按状态批量重置为「待处理」（走 ORM 的 bulk_reset_to_pending，
  不再逐条更新）；出错时返回结构化 500 而不是崩溃。
- DELETE /tasks：无筛选删全部，带筛选只删命中项。
- 单任务 retry/delete（TaskItemView）：任务不存在返回 404。
"""

from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory

from views.task_list_view import TaskListView, TaskItemView


class RetryBulkTests(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()

    def _post(self, data, orm):
        request = self.factory.post('/stocks/tasks/retry', data, format='json')
        with patch('views.task_list_view.QtasksOrm', return_value=orm):
            return TaskListView.as_view()(request)

    def test_orm_failure_returns_500_instead_of_crashing(self):
        orm = MagicMock()
        orm.bulk_reset_to_pending.side_effect = RuntimeError('boom')

        response = self._post({'status': ['失败']}, orm)

        self.assertEqual(response.status_code, 500)
        self.assertFalse(response.data['success'])
        self.assertIn('boom', response.data['error'])

    def test_empty_status_list_is_a_noop(self):
        orm = MagicMock()

        response = self._post({'status': []}, orm)

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data['success'])
        self.assertEqual(response.data['count'], 0)
        self.assertFalse(orm.bulk_reset_to_pending.called)

    def test_statuses_are_bulk_reset(self):
        orm = MagicMock()
        orm.bulk_reset_to_pending.return_value = 2

        response = self._post({'status': ['失败', '待处理']}, orm)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data['count'], 2)
        orm.bulk_reset_to_pending.assert_called_once_with(['失败', '待处理'])


class DeleteTests(SimpleTestCase):
    """DELETE /tasks：无筛选删全部，带筛选只删命中项。"""

    def setUp(self):
        self.factory = APIRequestFactory()

    def _delete(self, query, orm):
        request = self.factory.delete('/stocks/tasks' + query)
        with patch('views.task_list_view.QtasksOrm', return_value=orm):
            return TaskListView.as_view()(request)

    def test_no_filter_deletes_all(self):
        orm = MagicMock()
        orm.count_tasks.side_effect = [3, 0]
        orm.delete_all_tasks.return_value = 3

        response = self._delete('', orm)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data['deleted_count'], 3)
        self.assertTrue(orm.delete_all_tasks.called)
        self.assertFalse(orm.delete_tasks.called)

    def test_filter_deletes_matched_only(self):
        orm = MagicMock()
        orm.count_tasks.side_effect = [10, 6]   # before / after
        orm.delete_tasks.return_value = 4

        response = self._delete('?task_type=STOCK_Update', orm)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data['deleted_count'], 4)
        self.assertEqual(response.data['before_count'], 10)
        self.assertEqual(response.data['after_count'], 6)
        orm.delete_tasks.assert_called_once_with(
            task_type='STOCK_Update', status=None, param_contains=None)
        self.assertFalse(orm.delete_all_tasks.called)


class TaskItemViewTests(SimpleTestCase):
    """单任务重试 / 删除接口（TaskItemView）。"""

    def setUp(self):
        self.factory = APIRequestFactory()

    def _post(self, task_id, orm):
        request = self.factory.post(f'/stocks/tasks/{task_id}/retry')
        with patch('views.task_list_view.QtasksOrm', return_value=orm):
            return TaskItemView.as_view()(request, task_id=task_id)

    def _delete(self, task_id, orm):
        request = self.factory.delete(f'/stocks/tasks/{task_id}')
        with patch('views.task_list_view.QtasksOrm', return_value=orm):
            return TaskItemView.as_view()(request, task_id=task_id)

    def test_retry_existing_task_sets_pending(self):
        orm = MagicMock()
        orm.get_task.return_value = {'task_id': 't1'}
        response = self._post('t1', orm)
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data['success'])
        orm.update_task_status.assert_called_once_with('t1', '待处理')

    def test_retry_missing_task_is_404(self):
        orm = MagicMock()
        orm.get_task.return_value = None
        response = self._post('ghost', orm)
        self.assertEqual(response.status_code, 404)
        self.assertFalse(orm.update_task_status.called)

    def test_delete_existing_task(self):
        orm = MagicMock()
        orm.get_task.return_value = {'task_id': 't1'}
        response = self._delete('t1', orm)
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data['success'])
        orm.delete_task.assert_called_once_with('t1')

    def test_delete_missing_task_is_404(self):
        orm = MagicMock()
        orm.get_task.return_value = None
        response = self._delete('ghost', orm)
        self.assertEqual(response.status_code, 404)
        self.assertFalse(orm.delete_task.called)
