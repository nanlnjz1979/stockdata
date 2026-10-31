"""生成增量任务时必须跳过已确认退市的股票。

背景：2026-10-27 队列因数据源持续故障熔断，日志里失败的代码清一色是
已退市的股票（600608、601059、002231…）。ClickHouse 的 ``stock_daily``
里留着这些代码的历史行，按它生成增量任务时退市股会被反复入队、反复失败、
反复重试，把整条队列拖垮。

退市股不再交易，数据源永远抓不到，所以生成阶段就该拦掉。
"""

import json
from datetime import date
from unittest.mock import patch

from django.test import TestCase

from stocks.models import DelistedStock, Task
from stocks.tasks import QtasksOrm
from stocks.tasks.incremental_update import IncrementalUpdateTask


class IncrementalSkipsDelistedTests(TestCase):
    def setUp(self):
        self.delisted = DelistedStock.objects.create(
            code="600608",
            name="退市沪科",
            market="sh",
            status=DelistedStock.STATUS_CONFIRMED,
            last_trade_date=date(2026, 8, 20),
            delist_date=date(2026, 8, 28),
            reason=DelistedStock.REASON_OTHER,
            note="交易所终止上市清单导入",
            evidence_url="https://www.sse.com.cn/assortment/stock/list/delisting/",
            created_by="tester",
            updated_by="tester",
        )
        self.pending = DelistedStock.objects.create(
            code="600611",
            name="待核验样本",
            market="sh",
            status=DelistedStock.STATUS_PENDING,
            last_trade_date=date(2026, 8, 20),
            reason=DelistedStock.REASON_OTHER,
            note="待核验",
            evidence_url="https://www.sse.com.cn/assortment/stock/list/delisting/",
            created_by="tester",
            updated_by="tester",
        )

    def _generate(self, last_dates):
        orm = QtasksOrm.get_instance()
        task = IncrementalUpdateTask(orm)
        stocks = [{'code': code, 'listing_date': None} for code in last_dates]
        with patch("stocks.tasks.incremental_update.FileConfig.get", return_value="csv"), \
                patch("stocks.tasks.incremental_update._get_all_stocks_last_date_cvs",
                      return_value=last_dates), \
                patch("global_config.stock_info.StockInfo.get_all_stocks", return_value=stocks), \
                patch("stocks.tasks.incremental_update.latest_trading_day",
                      return_value=date(2026, 10, 20)), \
                patch("stocks.tasks.incremental_update.is_all_holiday", return_value=False):
            return task.generate("STOCK_Update", "增量更新", params={}, priority=1, conn=None)

    def test_confirmed_delisted_is_skipped(self):
        result = self._generate({
            "600608": date(2026, 10, 16),
            "000001": date(2026, 10, 16),
        })
        self.assertEqual(result["skipped_delisted"], 1)
        self.assertEqual(result["generated"], 1)

        params = [t["task_params"] for t in QtasksOrm.get_instance().list_tasks(
            status="待处理", task_type="STOCK_Update", limit=100)]
        codes = {json.loads(p)["code"] for p in params if p}
        self.assertNotIn("600608", codes)
        self.assertIn("000001", codes)

    def test_pending_delisted_is_not_skipped(self):
        # pending 说明退市状态还没核实，可能是误登记；过滤掉会漏掉真实缺口
        result = self._generate({"600611": date(2026, 10, 16)})
        self.assertEqual(result["skipped_delisted"], 0)
        self.assertEqual(result["generated"], 1)

    def test_delisted_codes_helper_only_returns_confirmed(self):
        from stocks.tasks.incremental_update import _delisted_codes

        codes = _delisted_codes()
        self.assertIn("600608", codes)
        self.assertNotIn("600611", codes)

    def test_helper_returns_empty_when_query_fails(self):
        """退市表读不出来时不能静默放行退市股，但也不能让生成整体崩掉。"""
        from stocks.tasks.incremental_update import _delisted_codes

        with patch(
            "stocks.models.DelistedStock.objects.filter",
            side_effect=RuntimeError("db down"),
        ):
            self.assertEqual(_delisted_codes(), {})


class SelfHealSkipsDelistedTests(TestCase):
    """队列自愈回收「处理中」任务时，退市股要直接取消而不是回收。

    2026-10-27 的一批退市股任务就是这样反复回到待处理的：清理时它们还处于
    别的状态，队列自愈把它们回收回「待处理」，于是又去抓一次、又失败一次。
    """

    def setUp(self):
        self.delisted = DelistedStock.objects.create(
            code="600608",
            name="退市沪科",
            market="sh",
            status=DelistedStock.STATUS_CONFIRMED,
            last_trade_date=date(2026, 8, 20),
            delist_date=date(2026, 8, 28),
            reason=DelistedStock.REASON_OTHER,
            note="交易所终止上市清单导入",
            evidence_url="https://www.sse.com.cn/assortment/stock/list/delisting/",
            created_by="tester",
            updated_by="tester",
        )
        self.alive = DelistedStock.objects.create(
            code="600609",
            name="正常样本",
            market="sh",
            status=DelistedStock.STATUS_PENDING,
            last_trade_date=date(2026, 8, 20),
            reason=DelistedStock.REASON_OTHER,
            note="待核验",
            evidence_url="https://www.sse.com.cn/assortment/stock/list/delisting/",
            created_by="tester",
            updated_by="tester",
        )

    def _insert_processing(self, code, task_id):
        QtasksOrm.get_instance().insert_task(
            task_id,
            "STOCK_Update",
            f"测试 {code}",
            json.dumps({"code": code, "start_date": "20260101", "end_date": "20261023"}),
            1,
            "处理中",
        )

    def test_delisted_processing_task_is_cancelled_not_recovered(self):
        self._insert_processing("600608", "dl-cancel-1")
        recovered = QtasksOrm.get_instance().reset_processing_tasks_to_pending()
        self.assertEqual(recovered, 0)
        task = Task.objects.get(task_id="dl-cancel-1")
        self.assertEqual(task.status, "已取消")

    def test_alive_processing_task_is_recovered(self):
        self._insert_processing("600609", "alive-recover-1")
        recovered = QtasksOrm.get_instance().reset_processing_tasks_to_pending()
        self.assertEqual(recovered, 1)
        task = Task.objects.get(task_id="alive-recover-1")
        self.assertEqual(task.status, "待处理")
