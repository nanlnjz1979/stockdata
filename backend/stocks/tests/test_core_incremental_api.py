"""核心增量一键生成接口。

一键生成不是把三个按钮简单串起来：停牌名单必须先检查并落库，只有停牌
检查成功才允许生成股票任务；停牌检查失败时，指数和 ETF 仍要独立继续。
股票复权因子是每日增量闭环的最后一个队列阶段。
"""

from datetime import date, datetime
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory

import views.core_incremental_api as core_incremental_api
from views.core_incremental_api import CoreIncrementalGenerateView


class CoreIncrementalGenerateViewTests(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()
        self.trade_day = date(2026, 11, 6)

    def _post(self, query="", suspension_result=None, stock_result=None,
              index_result=None, etf_result=None, factor_result=None,
              stock_error=None, index_error=None, etf_error=None,
              factor_error=None, sw_result=None, today=None,
              suspended_codes=None, factor_catalog=None):
        orm = MagicMock()
        orm.count_tasks.return_value = 6701

        stock_task = MagicMock()
        if stock_error:
            stock_task.generate.side_effect = stock_error
        else:
            stock_task.generate.return_value = stock_result or {
                "generated": 4812,
                "skipped_suspended": 3,
                "skipped_no_range": 38,
                "skipped_duplicate": 12,
                "skipped_delisted": 2,
                "skipped_non_trading": 3,
                "total": 4870,
                "dry_run": False,
            }

        index_task = MagicMock()
        if index_error:
            index_task.generate.side_effect = index_error
        else:
            index_task.generate.return_value = index_result or {
                "generated": 28,
                "skipped_no_range": 3,
                "skipped_duplicate": 0,
                "skipped_delisted": 0,
                "total": 31,
                "dry_run": False,
            }

        etf_task = MagicMock()
        if etf_error:
            etf_task.generate.side_effect = etf_error
        else:
            etf_task.generate.return_value = etf_result or {
                "generated": 1736,
                "skipped_no_range": 21,
                "skipped_duplicate": 0,
                "total": 1757,
                "dry_run": False,
            }

        factor_task = MagicMock()
        if factor_error:
            factor_task.generate.side_effect = factor_error
        else:
            factor_task.generate.return_value = factor_result or {
                "generated": 4800,
                "skipped_duplicate": 0,
                "total": 4800,
                "dry_run": False,
            }

        with patch("views.core_incremental_api.latest_trading_day",
                   return_value=self.trade_day), \
                patch.object(
                    core_incremental_api,
                    "_current_local_date",
                    create=True,
                    return_value=today or self.trade_day,
                ), \
                patch("views.core_incremental_api.sync_stock_suspension_job",
                      return_value=suspension_result or {
                          "status": "success",
                          "trade_date": self.trade_day.isoformat(),
                          "suspended_count": 3,
                          "codes": ["000001", "000002", "000003"],
                      }) as suspension_sync, \
                patch("views.core_incremental_api.registry_codes",
                      return_value=(
                          suspended_codes
                          if suspended_codes is not None
                          else {"000001", "000002", "000003"}
                      )), \
                patch("stocks.tasks.QtasksOrm.get_instance", return_value=orm), \
                patch("stocks.tasks.IncrementalUpdateTask", return_value=stock_task), \
                patch("stocks.tasks.IndexUpdateTask", return_value=index_task), \
                patch("stocks.tasks.EtfUpdateTask", return_value=etf_task), \
                patch("stocks.tasks.AdjustFactorTask", return_value=factor_task), \
                patch.object(
                    core_incremental_api,
                    "_start_sw_incremental",
                    create=True,
                    return_value=sw_result or {
                        "started": True,
                        "start_date": "2026-11-07",
                        "end_date": "2026-11-08",
                        "message": "已启动",
                    },
                ) as sw_start, \
                patch(
                    "views.core_incremental_api._factor_catalog_size",
                    return_value=4800 if factor_catalog is None else factor_catalog,
                ), \
                patch("db.db_pool.get_conn", return_value=object()), \
                patch("db.db_pool.put_conn"):
            request = self.factory.post(
                f"/api/stocks/update/core-incremental/generate{query}"
            )
            response = CoreIncrementalGenerateView.as_view()(request)

        self.orm = orm
        self.stock_task = stock_task
        self.index_task = index_task
        self.etf_task = etf_task
        self.factor_task = factor_task
        self.sw_start = sw_start
        self.suspension_sync = suspension_sync
        return response

    def test_current_local_date_supports_naive_project_time(self):
        with patch.object(
            core_incremental_api.timezone,
            "now",
            return_value=datetime(2026, 11, 9, 8, 30, 0),
        ):
            self.assertEqual(
                core_incremental_api._current_local_date(),
                date(2026, 11, 9),
            )

    def test_success_runs_all_six_stages_in_order(self):
        response = self._post()

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["success"])
        self.assertEqual(response.data["status"], "success")
        self.assertEqual([stage["key"] for stage in response.data["stages"]], [
            "suspension", "stock", "index", "etf", "sw_index", "fq_factor",
        ])
        self.assertEqual(
            [stage["status"] for stage in response.data["stages"]],
            ["success", "success", "success", "success", "success", "success"],
        )
        self.assertEqual(response.data["generated"], 11376)
        self.assertEqual(response.data["pending_after"], 6701)
        self.assertEqual(response.data["suspension"]["count"], 3)
        self.assertFalse(response.data["fast_preview"])
        self.suspension_sync.assert_called_once_with(trade_date=self.trade_day)
        self.stock_task.generate.assert_called_once()
        for task in (self.stock_task, self.index_task, self.etf_task):
            _, kwargs = task.generate.call_args
            self.assertFalse(kwargs["fast_preview"])
        self.sw_start.assert_called_once_with()
        sw_stage = response.data["stages"][-2]
        self.assertEqual(sw_stage["start_date"], "2026-11-07")
        self.assertEqual(sw_stage["end_date"], "2026-11-08")
        factor_stage = response.data["stages"][-1]
        self.assertEqual(factor_stage["label"], "股票复权因子")
        self.assertEqual(factor_stage["generated"], 4800)
        self.factor_task.generate.assert_called_once()
        _, kwargs = self.factor_task.generate.call_args
        self.assertEqual(kwargs["params"], {"force": True})
        self.assertFalse(kwargs["dry_run"])

    def test_factor_preview_does_not_call_stock_info_or_enqueue(self):
        response = self._post("?dry_run=1")

        self.assertEqual(response.status_code, 200)
        factor_stage = response.data["stages"][-1]
        self.assertEqual(factor_stage["status"], "preview")
        self.assertEqual(factor_stage["generated"], 0)
        self.assertEqual(factor_stage["total"], 4800)
        self.assertIn("4,800", factor_stage["message"])
        self.factor_task.generate.assert_not_called()

    def test_factor_failure_marks_partial_without_rolling_back_earlier_stages(self):
        response = self._post(factor_error=RuntimeError("factor catalog down"))

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["status"], "partial")
        stages = {stage["key"]: stage for stage in response.data["stages"]}
        self.assertEqual(stages["stock"]["generated"], 4812)
        self.assertEqual(stages["fq_factor"]["status"], "failed")
        self.assertIn("factor catalog down", stages["fq_factor"]["error"])
        self.factor_task.generate.assert_called_once()

    def test_suspension_failure_blocks_stock_but_continues_index_and_etf(self):
        response = self._post(suspension_result={
            "status": "failed",
            "trade_date": self.trade_day.isoformat(),
            "suspended_count": 0,
            "codes": [],
            "error": "新浪实时行情为空",
        })

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["success"])
        self.assertEqual(response.data["status"], "partial")
        stages = {stage["key"]: stage for stage in response.data["stages"]}
        self.assertEqual(stages["suspension"]["status"], "failed")
        self.assertEqual(stages["stock"]["status"], "blocked")
        self.assertEqual(stages["index"]["generated"], 28)
        self.assertEqual(stages["etf"]["generated"], 1736)
        self.assertEqual(stages["sw_index"]["status"], "success")
        self.assertEqual(stages["fq_factor"]["status"], "success")
        self.stock_task.generate.assert_not_called()
        self.index_task.generate.assert_called_once()
        self.etf_task.generate.assert_called_once()

    def test_non_current_trade_day_reuses_existing_suspension_snapshot(self):
        response = self._post(
            today=date(2026, 11, 8),
            suspension_result={
                "status": "failed",
                "trade_date": self.trade_day.isoformat(),
                "suspended_count": 0,
                "codes": [],
                "error": "实时行情只能采集当天，历史停牌请用回填任务",
            },
            suspended_codes={"000001", "000002", "000003"},
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["status"], "success")
        stages = {stage["key"]: stage for stage in response.data["stages"]}
        self.assertEqual(stages["suspension"]["status"], "success")
        self.assertTrue(stages["suspension"]["reused"])
        self.assertIn("复用", stages["suspension"]["message"])
        self.assertEqual(stages["stock"]["status"], "success")
        self.suspension_sync.assert_not_called()
        self.stock_task.generate.assert_called_once()

    def test_non_current_trade_day_without_snapshot_still_blocks_stock(self):
        response = self._post(
            today=date(2026, 11, 8),
            suspended_codes=set(),
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["status"], "partial")
        stages = {stage["key"]: stage for stage in response.data["stages"]}
        self.assertEqual(stages["suspension"]["status"], "failed")
        self.assertEqual(stages["stock"]["status"], "blocked")
        self.assertIn("没有可复用的停牌名单", stages["suspension"]["message"])
        self.suspension_sync.assert_not_called()
        self.stock_task.generate.assert_not_called()

    def test_one_market_failure_does_not_stop_later_markets(self):
        response = self._post(index_error=RuntimeError("index source down"))

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["status"], "partial")
        stages = {stage["key"]: stage for stage in response.data["stages"]}
        self.assertEqual(stages["stock"]["generated"], 4812)
        self.assertEqual(stages["index"]["status"], "failed")
        self.assertEqual(stages["etf"]["generated"], 1736)
        self.assertEqual(stages["sw_index"]["status"], "success")
        self.assertEqual(stages["fq_factor"]["status"], "success")
        self.etf_task.generate.assert_called_once()

    def test_dry_run_previews_without_syncing_or_enqueuing(self):
        response = self._post("?dry_run=1")

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["dry_run"])
        self.assertTrue(response.data["fast_preview"])
        self.assertEqual(
            [stage["status"] for stage in response.data["stages"]],
            ["preview", "preview", "preview", "preview", "preview", "preview"],
        )
        self.suspension_sync.assert_not_called()
        self.sw_start.assert_not_called()
        for task in (self.stock_task, self.index_task, self.etf_task):
            _, kwargs = task.generate.call_args
            self.assertTrue(kwargs["dry_run"])
            # 三类任务都要收到 fast_preview，否则预览会退回扫 5,667 个 CSV
            # 和刷新外部 ETF 列表（实测 45s+）。
            self.assertTrue(kwargs["fast_preview"])
        self.factor_task.generate.assert_not_called()
        self.assertEqual(response.data["generated"], 6576)

    def test_non_current_dry_run_explains_suspension_snapshot_reuse(self):
        response = self._post(
            "?dry_run=1",
            today=date(2026, 11, 8),
            suspended_codes={"000001", "000002", "000003"},
        )

        suspension_stage = response.data["stages"][0]
        self.assertEqual(suspension_stage["status"], "preview")
        self.assertIn("复用", suspension_stage["message"])

    def test_sw_already_running_is_non_failing_stage(self):
        response = self._post(sw_result={
            "started": False,
            "message": "已有更新在进行中",
        })

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["status"], "success")
        stages = {stage["key"]: stage for stage in response.data["stages"]}
        self.assertEqual(stages["sw_index"]["status"], "running")
        self.assertEqual(stages["fq_factor"]["status"], "success")
        self.assertIn("已有更新", stages["sw_index"]["message"])

    def test_sw_start_failure_marks_partial_without_rollback(self):
        response = self._post(sw_result={
            "started": False,
            "message": "确定抓取区间失败",
        })

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["status"], "partial")
        stages = {stage["key"]: stage for stage in response.data["stages"]}
        self.assertEqual(stages["sw_index"]["status"], "failed")
        self.assertEqual(stages["stock"]["generated"], 4812)
        self.assertEqual(stages["fq_factor"]["status"], "success")
