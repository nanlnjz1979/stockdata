"""可解释“无成份数据”的统一判定与重试边界测试。"""

from django.test import RequestFactory, SimpleTestCase, TestCase

from stocks.models import Task
from stocks.tasks.QueueUpdateTask import explainable_no_data
from stocks.tasks.tasksOrm import QtasksOrm
from views.task_list_view import TaskItemView, TaskListView


class ExplainableIndexNoDataTests(SimpleTestCase):
    def test_both_sources_unsupported_is_no_data(self):
        task = {
            'task_type': 'INDEX_COMPONENTS_Update',
            'status': '失败',
            'error_message': (
                '指数 480003 成份数据源异常: 指数 480003 csindex: '
                'Excel file format cannot be determined, you must specify an engine manually. | '
                "指数 480003 sina: 'NoneType' object has no attribute 'find'"
            ),
        }

        self.assertTrue(explainable_no_data(task))

    def test_network_error_stays_a_failure(self):
        task = {
            'task_type': 'INDEX_COMPONENTS_Update',
            'status': '失败',
            'error_message': (
                '指数 480007 成份数据源异常: 指数 480007 sina: '
                "HTTPSConnectionPool(host='vip.stock.finance.sina.com.cn', port=443): "
                'Max retries exceeded'
            ),
        }

        self.assertFalse(explainable_no_data(task))

    def test_other_task_type_is_not_reclassified(self):
        task = {
            'task_type': 'STOCK_Update',
            'status': '失败',
            'error_message': (
                'Excel file format cannot be determined | '
                "'NoneType' object has no attribute 'find'"
            ),
        }

        self.assertFalse(explainable_no_data(task))

    def test_blank_error_row_normalized_by_migration_is_no_data(self):
        """0024 订正的行：错误文本为空，靠 load_status 判定，不能再看 marker。"""
        task = {
            'task_type': 'INDEX_COMPONENTS_Update',
            'status': '失败',
            'error_message': '',
            'load_status': 'no_data',
        }

        self.assertTrue(explainable_no_data(task))

    def test_success_row_with_no_data_status_is_not_a_failure(self):
        task = {
            'task_type': 'INDEX_COMPONENTS_Update',
            'status': '成功',
            'error_message': '',
            'load_status': 'no_data',
        }

        self.assertFalse(explainable_no_data(task))


class ExplainableNoDataRetryTests(TestCase):
    NO_DATA_ERROR = (
        '指数 480003 成份数据源异常: 指数 480003 csindex: '
        'Excel file format cannot be determined, you must specify an engine manually. | '
        "指数 480003 sina: 'NoneType' object has no attribute 'find'"
    )
    NETWORK_ERROR = (
        '指数 470075 成份数据源异常: 指数 470075 sina: '
        "HTTPSConnectionPool(host='vip.stock.finance.sina.com.cn', port=443): "
        'Max retries exceeded'
    )

    def setUp(self):
        Task.objects.all().delete()
        self.factory = RequestFactory()

    def _insert(self, task_id, error_message, load_status=''):
        return Task.objects.create(
            task_id=task_id,
            task_type='INDEX_COMPONENTS_Update',
            task_desc=f'指数成份更新 {task_id}',
            task_params='{"code": "480003"}',
            priority=0,
            status='失败',
            error_message=error_message,
            load_status=load_status,
        )

    def test_bulk_retry_skips_explainable_no_data(self):
        self._insert('no-data', self.NO_DATA_ERROR)
        self._insert('network-error', self.NETWORK_ERROR)

        count = QtasksOrm.get_instance().bulk_reset_to_pending(['失败'])

        self.assertEqual(count, 1)
        self.assertEqual(Task.objects.get(task_id='no-data').status, '失败')
        self.assertEqual(Task.objects.get(task_id='network-error').status, '待处理')

    def test_bulk_retry_endpoint_reports_only_actual_failures(self):
        self._insert('no-data', self.NO_DATA_ERROR)
        self._insert('network-error', self.NETWORK_ERROR)
        request = self.factory.post(
            '/api/stocks/tasks/retry',
            {'status': ['失败']},
            format='json',
        )

        response = TaskListView.as_view()(request)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data['count'], 1)
        self.assertEqual(Task.objects.get(task_id='no-data').status, '失败')
        self.assertEqual(Task.objects.get(task_id='network-error').status, '待处理')

    def test_bulk_retry_skips_migration_normalized_blank_error_rows(self):
        """0024 之后错误文本为空但 load_status=no_data 的行也不能被重试。"""
        self._insert('blank-no-data', '', load_status='no_data')
        self._insert('network-error', self.NETWORK_ERROR)

        count = QtasksOrm.get_instance().bulk_reset_to_pending(['失败'])

        self.assertEqual(count, 1)
        self.assertEqual(Task.objects.get(task_id='blank-no-data').status, '失败')
        self.assertEqual(Task.objects.get(task_id='network-error').status, '待处理')

    def test_single_retry_rejects_explainable_no_data(self):
        self._insert('no-data', self.NO_DATA_ERROR)
        request = self.factory.post('/api/stocks/tasks/no-data/retry')

        response = TaskItemView.as_view()(request, task_id='no-data')

        self.assertEqual(response.status_code, 409)
        self.assertFalse(response.data['success'])
        self.assertEqual(Task.objects.get(task_id='no-data').status, '失败')
