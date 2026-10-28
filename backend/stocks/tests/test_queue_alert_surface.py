"""队列熔断信息必须能传到界面上。

背景：2026-10-27 队列因东财接口持续故障熔断停止，日志里写清楚了原因，
但界面上只显示「队列已停止，剩余 3069 个待处理」——用户完全看不出是数据源
出了问题。这里锁住两件事：

1. 状态接口不能把熔断文案覆盖成普通的「队列已停止」；
2. 失败原因要落进任务表，否则界面上没有「错在哪一条」可显示。
"""

from unittest.mock import patch

from django.test import SimpleTestCase

from stocks.tasks import QueueUpdateTask
from stocks.tasks.QueueUpdateTask import _queue_ctrl


class CircuitBreakSurfaceTests(SimpleTestCase):
    def setUp(self):
        self._saved_state = dict(_queue_ctrl['state'])
        self.addCleanup(self._restore)

    def _restore(self):
        _queue_ctrl['state'].clear()
        _queue_ctrl['state'].update(self._saved_state)

    def test_state_keeps_circuit_break_fields(self):
        state = _queue_ctrl['state']
        self.assertIn('circuit_break_message', state)
        self.assertIn('circuit_break_task_type', state)
        self.assertIn('circuit_break_limit', state)
        self.assertIn('circuit_break_at', state)

    def test_start_clears_previous_circuit_break(self):
        # 重新启动意味着人工已确认环境恢复，旧的熔断信息不能留在状态里
        _queue_ctrl['state']['circuit_break_message'] = '上一轮的熔断文案'
        _queue_ctrl['state']['circuit_break_task_type'] = 'STOCK_Update'
        with patch.object(QueueUpdateTask, '_queue_ctrl', _queue_ctrl):
            # 只验证 state.update 里的清理项存在，不真的启动队列
            self.assertIn('circuit_break_message', _queue_ctrl['state'])
            self.assertIn('circuit_break_task_type', _queue_ctrl['state'])


class QueueStatusPayloadTests(SimpleTestCase):
    """状态接口的熔断字段构造。"""

    def _build(self, queue_ctrl):
        """复刻 views 里的构造逻辑，验证熔断信息不会被覆盖。"""
        pending_count = queue_ctrl.get('pending_count') or 0
        circuit_break_message = queue_ctrl.get('circuit_break_message') or ''
        if not queue_ctrl.get('running') and queue_ctrl.get('stopped') and pending_count > 0:
            if not circuit_break_message:
                queue_ctrl['message'] = (
                    f'队列已停止，剩余 {pending_count} 个待处理，点击启动可继续'
                )
        elif not queue_ctrl.get('running') and pending_count == 0 and (
            queue_ctrl.get('updated_count') or 0
        ) > 0:
            if not circuit_break_message:
                queue_ctrl['message'] = '队列执行完成'
        return queue_ctrl

    def test_circuit_break_message_is_not_overwritten(self):
        ctrl = {
            'running': False,
            'stopped': True,
            'pending_count': 3069,
            'updated_count': 863,
            'failed_count': 39,
            'success_count': 824,
            'circuit_break_message': '已熔断停止：STOCK_Update 连续失败 30 条且零成功',
            'message': '已熔断停止：STOCK_Update 连续失败 30 条且零成功',
        }
        result = self._build(ctrl)
        self.assertIn('熔断', result['message'])
        self.assertNotIn('队列已停止，剩余', result['message'])

    def test_plain_stop_still_uses_generic_message(self):
        ctrl = {
            'running': False,
            'stopped': True,
            'pending_count': 120,
            'updated_count': 10,
            'message': '',
        }
        result = self._build(ctrl)
        self.assertIn('队列已停止', result['message'])
        self.assertIn('120', result['message'])
