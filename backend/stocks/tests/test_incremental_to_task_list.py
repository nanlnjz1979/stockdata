"""生成增量任务 → 「计划任务」列表能看到。

这条链路是用户直接关心的：数据更新页点「生成增量任务」后，任务写进 SQLite 的
``tasks`` 表，「计划任务」页读的也是同一张表。历史上调度定义分过家（Mongo 一份、
SQLite 一份），所以这里用真实 ORM + 真实列表接口跑一遍，而不是只断言
``insert_task`` 被调用。
"""

from datetime import date
from unittest.mock import patch

from django.test import TestCase
from rest_framework.test import APIRequestFactory

from stocks.tasks import QtasksOrm
from stocks.tasks.incremental_update import IncrementalUpdateTask
from views.task_list_view import TaskListView


class IncrementalToTaskListTests(TestCase):
    def _generate(self, last_dates):
        """跑一次真实入队；数据源与日历全部打桩，不碰文件/网络。"""
        orm = QtasksOrm.get_instance()
        task = IncrementalUpdateTask(orm)
        stocks = [{"code": code, "listing_date": None} for code in last_dates]
        with patch("stocks.tasks.incremental_update.FileConfig.get", return_value="csv"), \
                patch("stocks.tasks.incremental_update._get_all_stocks_last_date_cvs",
                      return_value=last_dates), \
                patch("global_config.stock_info.StockInfo.get_all_stocks", return_value=stocks), \
                patch("stocks.tasks.incremental_update.latest_trading_day",
                      return_value=date(2026, 10, 20)), \
                patch("stocks.tasks.incremental_update.is_all_holiday", return_value=False):
            return task.generate("STOCK_Update", "增量更新", params={}, priority=1, conn=None)

    def test_generated_tasks_show_up_in_task_list(self):
        result = self._generate({
            "600000": date(2026, 10, 16),
            "000001": date(2026, 10, 16),
        })
        self.assertEqual(result["generated"], 2)

        response = TaskListView.as_view()(
            APIRequestFactory().get("/api/stocks/tasks/list")
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["total"], 2)
        self.assertEqual(response.data["summary"]["total"], 2)

        params = [item["task_params"] for item in response.data["items"]]
        self.assertEqual({p["code"] for p in params}, {"600000", "000001"})
        self.assertTrue(all(p["start_date"] == "20261017" for p in params))
        self.assertTrue(all(p["end_date"] == "20261020" for p in params))
        self.assertTrue(all(item["status"] == "待处理" for item in response.data["items"]))

    def test_no_new_range_generates_nothing(self):
        # 最后日期已是最新交易日：没有区间可补，列表保持为空（不是 bug）
        result = self._generate({"600000": date(2026, 10, 20)})
        self.assertEqual(result["generated"], 0)
        self.assertEqual(result["skipped_no_range"], 1)

        response = TaskListView.as_view()(
            APIRequestFactory().get("/api/stocks/tasks/list")
        )
        self.assertEqual(response.data["total"], 0)
