"""队列连续失败熔断：同一任务类型一口气失败到阈值时自动停队列。

背景：2026-10-24 凌晨东财接口整体不可达，4600+ 条 ETF 任务在 20 分钟内
全部跑成失败、又各自重试一遍，本地 CSV 一行没多写。重试解决「单条抖动」，
熔断解决「整片故障」——连续失败到阈值且零成功就停队列，剩余任务留在待处理。
"""

from unittest.mock import patch

from django.test import SimpleTestCase, TestCase

from stocks.models import Task
from stocks.tasks import QueueUpdateTask
from stocks.tasks.QueueUpdateTask import (
    CONSECUTIVE_FAILURE_LIMIT,
    _last_failure_error_locked,
    _record_task_outcome,
    _queue_ctrl,
)


class RecordOutcomeTests(SimpleTestCase):
    def setUp(self):
        self._cleanup()
        # 熔断阈值缩小到 3，便于测试
        patcher = patch.object(QueueUpdateTask, 'CONSECUTIVE_FAILURE_LIMIT', 3)
        patcher.start()
        self.addCleanup(patcher.stop)
        # 模块内函数读到的是模块全局；把 _queue_ctrl 里的计数清干净即可
        import stocks.tasks.QueueUpdateTask as m
        self.addCleanup(self._cleanup)

    def tearDown(self):
        self._cleanup()

    def _cleanup(self):
        _queue_ctrl['consecutive_failures'] = {}
        # 重置为空串而不是 pop：模块级 state 是进程内共享的，pop 掉键会
        # 污染同进程里后续跑的测试（test_queue_alert_surface 断言键存在）。
        _queue_ctrl['state']['circuit_break_message'] = ''

    def test_failures_accumulate_until_limit(self):
        self.assertFalse(_record_task_outcome('ETF_Update', False))
        self.assertFalse(_record_task_outcome('ETF_Update', False))
        self.assertTrue(_record_task_outcome('ETF_Update', False))
        self.assertEqual(
            _queue_ctrl['consecutive_failures'].get('ETF_Update'), 3)

    def test_success_resets_the_counter(self):
        _record_task_outcome('ETF_Update', False)
        _record_task_outcome('ETF_Update', False)
        self.assertFalse(_record_task_outcome('ETF_Update', True))
        self.assertNotIn('ETF_Update', _queue_ctrl['consecutive_failures'])
        # 重置后要再攒满阈值才熔断
        self.assertFalse(_record_task_outcome('ETF_Update', False))
        self.assertFalse(_record_task_outcome('ETF_Update', False))
        self.assertTrue(_record_task_outcome('ETF_Update', False))

    def test_types_are_counted_separately(self):
        # 东财挂了不该连累新浪源的申万任务：SW 第一次失败不会触发熔断
        _record_task_outcome('ETF_Update', False)
        _record_task_outcome('ETF_Update', False)
        self.assertFalse(_record_task_outcome('SW_INDEX_Update', False))
        self.assertEqual(
            _queue_ctrl['consecutive_failures'].get('SW_INDEX_Update'), 1)
        self.assertEqual(
            _queue_ctrl['consecutive_failures'].get('ETF_Update'), 2)

    def test_limit_zero_disables_breaker(self):
        with patch.object(QueueUpdateTask, 'CONSECUTIVE_FAILURE_LIMIT', 0):
            for _ in range(10):
                self.assertFalse(_record_task_outcome('ETF_Update', False))
            self.assertEqual(_queue_ctrl['consecutive_failures'].get('ETF_Update', 0), 0)

    def test_module_default_is_sane(self):
        # 默认阈值必须是正数：30 意味着并发 10 时约 3 轮就停，不会白跑太久
        self.assertGreaterEqual(CONSECUTIVE_FAILURE_LIMIT, 10)

    def test_permanent_no_components_does_not_accumulate(self):
        _record_task_outcome('ETF_Update', False)
        _record_task_outcome('ETF_Update', False)

        self.assertFalse(_record_task_outcome(
            'INDEX_COMPONENTS_Update', False, counts_toward_circuit=False))
        self.assertNotIn('INDEX_COMPONENTS_Update',
                         _queue_ctrl['consecutive_failures'])
        self.assertEqual(_queue_ctrl['consecutive_failures']['ETF_Update'], 2)

    def test_source_error_accumulates_until_limit(self):
        for _ in range(2):
            self.assertFalse(_record_task_outcome(
                'INDEX_COMPONENTS_Update', False, counts_toward_circuit=True))
        self.assertTrue(_record_task_outcome(
            'INDEX_COMPONENTS_Update', False, counts_toward_circuit=True))


class LastFailureErrorScopeTests(TestCase):
    def test_current_failure_wins_over_unrelated_recent_failure(self):
        Task.objects.all().delete()
        Task.objects.create(
            task_id='current', task_type='INDEX_COMPONENTS_Update',
            task_desc='当前', task_params='{}', priority=0, status='失败',
            error_message='指数 480003 数据源故障',
        )
        Task.objects.create(
            task_id='unrelated', task_type='STOCK_Update',
            task_desc='无关', task_params='{}', priority=0, status='失败',
            error_message='code=300237 range=20261105~20261105',
        )

        self.assertEqual(
            _last_failure_error_locked(
                task_type='INDEX_COMPONENTS_Update', task_id='current'),
            '指数 480003 数据源故障',
        )
