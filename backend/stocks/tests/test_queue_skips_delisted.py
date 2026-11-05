"""队列认领任务时必须跳过已确认退市的股票。

背景（2026-11-01）：STOCK_Update 队列因连续失败 30 条熔断，失败原因里
清一色是「接口返回空内容或非JSON」，涉及的代码（002680 长生退、000418 小天鹅A
等）全是已确认退市的股票。

退市股不再交易，东财/腾讯/新浪都不再返回它们的行情，抓取必然失败，必然重试。
但生成阶段的退市过滤只覆盖「CSV 里有文件」和「还在 stock_info 股票池里」的代码；
这批退市股两边都不在（CSV 无文件、已从股票池移除），过滤扫不到它们，于是
历史遗留的任务一直躺在「待处理」里反复被认领、反复失败，把整条队列拖到熔断。

修法：认领任务时（next_pending_task）直接把退市股任务判为「已取消」，不让它
进入执行路径；同时队列启动前把存量退市任务一次性清掉。
"""

import json
from datetime import date

from django.test import TestCase

from stocks.models import DelistedStock, Task
from stocks.tasks import QtasksOrm


class DelistedTaskFixtureMixin:
    def _make_delisted(self, code="002680", name="长生退", status=DelistedStock.STATUS_CONFIRMED):
        return DelistedStock.objects.create(
            code=code,
            name=name,
            market="sz",
            status=status,
            last_trade_date=date(2019, 11, 26),
            delist_date=date(2019, 11, 27),
            reason=DelistedStock.REASON_OTHER,
            note="重大违法强制退市",
            evidence_url="http://static.cninfo.com.cn/finalpage/2018-12-11/1205662986.PDF",
            created_by="tester",
            updated_by="tester",
        )

    def _make_task(self, code, task_type="STOCK_Update", status="待处理",
                   start="20200101", end="20261029", task_id=None):
        return Task.objects.create(
            task_id=task_id or f"task-{code}-{status}-{start}",
            task_type=task_type,
            task_desc=f"增量更新股票 {code}",
            task_params=json.dumps(
                {"code": code, "start_date": start, "end_date": end, "adjust": ""},
                ensure_ascii=False,
            ),
            priority=1,
            status=status,
        )


class NextPendingTaskSkipsDelistedTests(DelistedTaskFixtureMixin, TestCase):
    def test_delisted_pending_task_is_cancelled_not_claimed(self):
        """退市股的待处理任务不能被认领，应被跳过并标记为已取消。"""
        self._make_delisted()
        task = self._make_task("002680")
        live = self._make_task("600519")

        orm = QtasksOrm.get_instance()
        item = orm.next_pending_task()

        task.refresh_from_db()
        self.assertEqual(task.status, "已取消")
        # 跳过退市任务后应继续认领下一条可执行的任务，而不是直接返回 None
        self.assertIsNotNone(item)
        self.assertEqual(item["task_id"], live.task_id)

    def test_live_stock_task_is_still_claimed(self):
        """正常股票的任务照常认领，不能被误取消。"""
        self._make_delisted(code="002680")
        task = self._make_task("600519")

        orm = QtasksOrm.get_instance()
        item = orm.next_pending_task()

        task.refresh_from_db()
        self.assertEqual(task.status, "处理中")
        self.assertIsNotNone(item)
        self.assertEqual(item["task_id"], task.task_id)

    def test_pending_delisted_status_is_not_cancelled(self):
        """待核验（pending）的退市记录不取消：可能误登记，误取消会漏掉真缺口。"""
        self._make_delisted(code="600611", name="待核验样本", status=DelistedStock.STATUS_PENDING)
        task = self._make_task("600611")

        orm = QtasksOrm.get_instance()
        item = orm.next_pending_task()

        task.refresh_from_db()
        self.assertEqual(task.status, "处理中")
        self.assertIsNotNone(item)

    def test_other_task_types_are_not_cancelled(self):
        """退市过滤只作用于行情类任务，不该动其它类型的任务。"""
        self._make_delisted()
        task = self._make_task("002680", task_type="INDEX_Update")

        orm = QtasksOrm.get_instance()
        item = orm.next_pending_task(task_type="INDEX_Update")

        task.refresh_from_db()
        self.assertEqual(task.status, "处理中")
        self.assertIsNotNone(item)

    def test_delisted_tasks_scattered_in_queue_are_all_cancelled(self):
        """退市任务散落在队列中间时也要一次清掉。

        逐条跳过只能清掉「正好排在最前面」的那条；退市任务排在后面时，
        队列早就被拖垮了。认领前必须先批量取消。
        """
        self._make_delisted()
        # 造 12 条退市任务 + 1 条正常任务，正常任务排在最后（created_at 相同，
        # task_id 字典序更小，所以退市任务实际排在前面——这里只关心全部被清掉）
        for index in range(12):
            self._make_task(
                "002680", start="20200101", end=f"2026102{index}",
                task_id=f"task-delisted-{index:02d}",
            )
        live = self._make_task("600519", start="20200101", end="20261029")

        orm = QtasksOrm.get_instance()
        orm.next_pending_task()

        cancelled = Task.objects.filter(status="已取消").count()
        self.assertEqual(cancelled, 12)
        live.refresh_from_db()
        self.assertNotEqual(live.status, "已取消")
class QueueStartupCleansDelistedTests(DelistedTaskFixtureMixin, TestCase):
    def test_cleanup_cancels_non_a_share_codes(self):
        """债券/基金代码的任务也要清掉：走个股日线接口必然失败。

        2026-10-29 巡检把 010706、019xxx、111xxx 这类债券/基金代码当个股修复过，
        它们留在队列里只会失败重试，白白消耗队列。
        """
        self._make_delisted()
        bond = self._make_task("019003", start="20200101", end="20261029")
        live = self._make_task("600519")

        from stocks.tasks.tasksOrm import cancel_delisted_pending_tasks

        cancelled = cancel_delisted_pending_tasks()

        bond.refresh_from_db()
        live.refresh_from_db()
        self.assertEqual(bond.status, "已取消")
        self.assertEqual(live.status, "待处理")
        self.assertEqual(cancelled, 1)

    def test_cleanup_cancels_pending_and_failed_delisted_tasks(self):
        """队列启动前清理存量：待处理与失败两种状态都要清。"""
        self._make_delisted()
        pending = self._make_task("002680", status="待处理")
        failed = self._make_task("002680", status="失败", start="20200101", end="20261030")
        live = self._make_task("600519")

        from stocks.tasks.tasksOrm import cancel_delisted_pending_tasks

        cancelled = cancel_delisted_pending_tasks()

        pending.refresh_from_db()
        failed.refresh_from_db()
        live.refresh_from_db()
        self.assertEqual(cancelled, 2)
        self.assertEqual(pending.status, "已取消")
        self.assertEqual(failed.status, "已取消")
        self.assertEqual(live.status, "待处理")
