"""三条 CSV 链路的队列任务：复权因子 / 财务数据 / 指数成份。

它们与指数日线同一套模式：``generate`` 逐只入队、``run`` 抓单只写 CSV、
``finalize`` 在队列跑空后把整目录装载进 ClickHouse。这里分别覆盖三段，外加
三个生成接口的返回文案与参数透传。

用假的 ORM 而不是真库：这些用例只关心「入了哪些参数」「跳过了几个」，
``active_codes`` 读的是 ``list_tasks`` 返回的字典，给个列表就够。
"""

import json
from datetime import datetime
from unittest.mock import patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory, APIClient

from stocks.tasks import (
    AdjustFactorTask,
    FinancialDataTask,
    IndexComponentsTask,
)


class _FakeOrm:
    """最小 ORM 替身：记录 insert_task，list_tasks 回放已有任务。"""

    def __init__(self, existing=None):
        self.inserted = []
        self._existing = list(existing or [])

    def list_tasks(self, status=None, task_type=None, limit=None):
        return [item for item in self._existing if item.get("status") == status]

    def insert_task(self, task_id, task_type, task_desc, task_params, priority, status):
        self.inserted.append({
            "task_id": task_id,
            "task_type": task_type,
            "task_desc": task_desc,
            "task_params": task_params,
            "priority": priority,
            "status": status,
        })

    def params(self):
        return [json.loads(item["task_params"]) for item in self.inserted]


class _Saturday(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 10, 24, 19, 0)   # 周六


class _Wednesday(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 10, 21, 19, 0)   # 周三


class AdjustFactorTaskTests(SimpleTestCase):
    def _generate(self, orm, params=None, dry_run=False):
        with patch("stocks.tasks.adjust_factor_update.StockInfo", create=True), \
             patch("global_config.stock_info.StockInfo.get_all_stocks",
                   return_value=[{"code": "000001"}, {"code": "600000"}]):
            return AdjustFactorTask(orm).generate(
                "ADJUST_FACTOR_Update", "复权因子", params=params or {},
                priority=1, conn=object(), dry_run=dry_run,
            )

    def test_weekday_without_force_generates_nothing(self):
        orm = _FakeOrm()
        with patch("stocks.tasks.adjust_factor_update.datetime", _Wednesday), \
             patch("stocks.tasks.adjust_factor_update._factor_is_stale", return_value=False):
            result = self._generate(orm)
        self.assertEqual(result["generated"], 0)
        self.assertIn("非周六", result["skipped_reason"])
        self.assertEqual(orm.inserted, [])

    def test_weekday_with_stale_factor_generates(self):
        # 因子过期时不必等周六，下一次调度就补
        orm = _FakeOrm()
        with patch("stocks.tasks.adjust_factor_update.datetime", _Wednesday), \
             patch("stocks.tasks.adjust_factor_update._factor_is_stale", return_value=True):
            result = self._generate(orm)
        self.assertEqual(result["generated"], 2)

    def test_force_bypasses_saturday_gate(self):
        orm = _FakeOrm()
        with patch("stocks.tasks.adjust_factor_update.datetime", _Wednesday), \
             patch("stocks.tasks.adjust_factor_update._factor_is_stale", return_value=False):
            result = self._generate(orm, params={"force": True})
        self.assertEqual(result["generated"], 2)
        self.assertEqual([p["code"] for p in orm.params()], ["000001", "600000"])

    def test_saturday_generates_all(self):
        orm = _FakeOrm()
        with patch("stocks.tasks.adjust_factor_update.datetime", _Saturday), \
             patch("stocks.tasks.adjust_factor_update._factor_is_stale", return_value=False):
            result = self._generate(orm)
        self.assertEqual(result["generated"], 2)
        self.assertEqual(orm.inserted[0]["task_type"], "ADJUST_FACTOR_Update")

    def test_codes_parameter_limits_generation_to_requested_catalog_codes(self):
        orm = _FakeOrm()
        result = self._generate(
            orm,
            params={"force": True, "codes": "600000,999999,600000"},
        )

        self.assertEqual(result["generated"], 1)
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["unknown_codes"], ["999999"])
        self.assertEqual([p["code"] for p in orm.params()], ["600000"])

    def test_existing_queue_entry_is_not_duplicated(self):
        existing = [{
            "status": "待处理", "task_params": json.dumps({"code": "000001"}),
        }]
        orm = _FakeOrm(existing)
        with patch("stocks.tasks.adjust_factor_update.datetime", _Saturday), \
             patch("stocks.tasks.adjust_factor_update._factor_is_stale", return_value=False):
            result = self._generate(orm)
        self.assertEqual(result["generated"], 1)
        self.assertEqual(result["skipped_duplicate"], 1)

    def test_dry_run_does_not_insert(self):
        orm = _FakeOrm()
        with patch("stocks.tasks.adjust_factor_update.datetime", _Saturday), \
             patch("stocks.tasks.adjust_factor_update._factor_is_stale", return_value=False):
            result = self._generate(orm, dry_run=True)
        self.assertEqual(result["generated"], 2)
        self.assertTrue(result["dry_run"])
        self.assertEqual(orm.inserted, [])

    def test_run_writes_csv_through_view_helper(self):
        with patch("views.adjust_factor_views.fetch_adjust_factor_csv",
                   return_value=(True, 10, None)) as fetch:
            ok = AdjustFactorTask(_FakeOrm()).run(params_str='{"code":"000001"}')
        self.assertTrue(ok)
        fetch.assert_called_once_with("000001")

    def test_run_reports_fetch_failure(self):
        with patch("views.adjust_factor_views.fetch_adjust_factor_csv",
                   return_value=(False, 0, "没有获取到有效数据")):
            ok = AdjustFactorTask(_FakeOrm()).run(params_str='{"code":"000001"}')
        self.assertFalse(ok)

    def test_run_without_code_fails(self):
        self.assertFalse(AdjustFactorTask(_FakeOrm()).run(params_str="{}"))

    def test_finalize_loads_adjust_factor_table(self):
        # 真实实现是把 load_message 写回传入的 dict，返回什么并不重要
        def fake_load(data, main_path, append_path, table_name, *args, **kwargs):
            data["load_message"] = f"已自动启动装载（{table_name}）"
            return data

        with patch("views.restore_backup.trigger_load_after_download",
                   side_effect=fake_load) as load:
            message = AdjustFactorTask.finalize()
        self.assertIn("fq_factor", message)
        args = load.call_args[0]
        self.assertEqual(args[1], "data/adjust_factors")
        self.assertEqual(args[3], "fq_factor")


class FinancialDataTaskTests(SimpleTestCase):
    def _generate(self, orm, codes, params=None, dry_run=False):
        with patch("views.financial_data_views.select_pending_stock_codes",
                   return_value=(codes, {"total": len(codes), "skipped_fresh": 0,
                                         "skipped_duplicate": 0, "mode": "incremental"})):
            return FinancialDataTask(orm).generate(
                "FINANCIAL_DATA_Update", "财务数据", params=params or {},
                priority=1, conn=object(), dry_run=dry_run,
            )

    def test_generates_one_task_per_code(self):
        orm = _FakeOrm()
        result = self._generate(orm, ["000001", "600000"])
        self.assertEqual(result["generated"], 2)
        self.assertEqual(result["mode"], "incremental")
        self.assertEqual([p["code"] for p in orm.params()], ["000001", "600000"])

    def test_full_mode_is_forwarded(self):
        orm = _FakeOrm()
        result = self._generate(orm, ["000001"], params={"mode": "full"})
        self.assertEqual(result["mode"], "full")
        self.assertEqual(orm.params()[0]["mode"], "full")

    def test_nothing_pending_reports_zero(self):
        orm = _FakeOrm()
        result = self._generate(orm, [])
        self.assertEqual(result["generated"], 0)
        self.assertEqual(orm.inserted, [])

    def test_existing_queue_entry_is_not_duplicated(self):
        existing = [{"status": "处理中", "task_params": json.dumps({"code": "000001"})}]
        orm = _FakeOrm(existing)
        result = self._generate(orm, ["000001", "600000"])
        self.assertEqual(result["generated"], 1)
        self.assertEqual(result["skipped_duplicate"], 1)

    def test_dry_run_does_not_insert(self):
        orm = _FakeOrm()
        self._generate(orm, ["000001"], dry_run=True)
        self.assertEqual(orm.inserted, [])

    def test_run_writes_csv(self):
        with patch("views.financial_data_views.fetch_financial_csv",
                   return_value=(True, 40, None)) as fetch:
            ok = FinancialDataTask(_FakeOrm()).run(params_str='{"code":"000001"}')
        self.assertTrue(ok)
        fetch.assert_called_once_with("000001", "incremental")

    def test_run_without_data_is_failure(self):
        with patch("views.financial_data_views.fetch_financial_csv",
                   return_value=(False, 0, "没有获取到有效数据")):
            self.assertFalse(FinancialDataTask(_FakeOrm()).run(params_str='{"code":"000001"}'))

    def test_finalize_loads_stock_fin(self):
        def fake_load(data, main_path, append_path, table_name, *args, **kwargs):
            data["load_message"] = "ok"
            return data

        with patch("views.restore_backup.trigger_load_after_download",
                   side_effect=fake_load) as load:
            FinancialDataTask.finalize()
        args = load.call_args[0]
        self.assertEqual(args[1], "data/financial_data")
        self.assertEqual(args[3], "stock_fin")


class IndexComponentsTaskTests(SimpleTestCase):
    INDICES = [
        {"code": "000300", "name": "沪深300"},
        {"code": "000905", "name": "中证500"},
    ]

    def _generate(self, orm, params=None, indices=None, dry_run=False, existing_csv=()):
        with patch("global_config.data_fetch.AkshareFetcher") as fetcher, \
             patch("views.index_components_views.components_csv_path",
                   side_effect=lambda code: f"/tmp/{code}.csv"), \
             patch("stocks.tasks.index_components_update.os.path.exists",
                   side_effect=lambda path: path.split("/")[-1][:-4] in existing_csv):
            fetcher.return_value.get_all_indices.return_value = (
                self.INDICES if indices is None else indices)
            return IndexComponentsTask(orm).generate(
                "INDEX_COMPONENTS_Update", "指数成份", params=params or {},
                priority=1, conn=object(), dry_run=dry_run,
            )

    def test_weekday_without_force_is_skipped(self):
        orm = _FakeOrm()
        with patch("stocks.tasks.index_components_update.datetime", _Wednesday):
            result = self._generate(orm)
        self.assertEqual(result["generated"], 0)
        self.assertIn("周六", result["skipped_reason"])
        self.assertEqual(orm.inserted, [])

    def test_force_generates_on_weekday(self):
        orm = _FakeOrm()
        with patch("stocks.tasks.index_components_update.datetime", _Wednesday):
            result = self._generate(orm, params={"force": True})
        self.assertEqual(result["generated"], 2)
        self.assertEqual(orm.params()[0]["name"], "沪深300")

    def test_incremental_skips_existing_csv(self):
        orm = _FakeOrm()
        with patch("stocks.tasks.index_components_update.datetime", _Saturday):
            result = self._generate(orm, existing_csv=("000300",))
        self.assertEqual(result["generated"], 1)
        self.assertEqual(result["skipped_no_range"], 1)
        self.assertEqual(orm.params()[0]["code"], "000905")

    def test_refresh_regenerates_existing_csv(self):
        orm = _FakeOrm()
        with patch("stocks.tasks.index_components_update.datetime", _Saturday):
            result = self._generate(orm, params={"mode": "refresh"}, existing_csv=("000300",))
        self.assertEqual(result["generated"], 2)

    def test_refresh_is_skipped_when_already_generated_today(self):
        """重启补跑 + 正点计划不能在同一天生成两批 refresh。"""
        class _Orm(_FakeOrm):
            def generated_tasks_today(self, task_type):
                return True

            def known_no_data_codes(self, task_type):
                return set()

        with patch("stocks.tasks.index_components_update.datetime", _Saturday):
            result = self._generate(_Orm(), params={"mode": "refresh"})

        self.assertEqual(result["generated"], 0)
        self.assertIn("今天已生成过", result["skipped_reason"])

    def test_force_bypasses_same_day_guard_and_whitelist(self):
        """手工 force 是运维强制重查入口，不能被去重和白名单挡住。"""
        class _Orm(_FakeOrm):
            def generated_tasks_today(self, task_type):
                return True

            def known_no_data_codes(self, task_type):
                return {"000300"}

        with patch("stocks.tasks.index_components_update.datetime", _Saturday):
            result = self._generate(_Orm(), params={"mode": "refresh", "force": True})

        self.assertEqual(result["generated"], 2)
        self.assertEqual(result["skipped_known_no_data"], 0)

    def test_known_no_data_codes_are_not_enqueued(self):
        """双源确定无成份的指数不再白等约 18 秒/个。"""
        class _Orm(_FakeOrm):
            def generated_tasks_today(self, task_type):
                return False

            def known_no_data_codes(self, task_type):
                return {"000300"}

        orm = _Orm()
        with patch("stocks.tasks.index_components_update.datetime", _Saturday):
            result = self._generate(orm, params={"mode": "refresh"})

        self.assertEqual(result["generated"], 1)
        self.assertEqual(result["skipped_known_no_data"], 1)
        self.assertEqual([item["code"] for item in orm.params()], ["000905"])

    def test_dry_run_is_not_blocked_by_same_day_guard(self):
        class _Orm(_FakeOrm):
            def generated_tasks_today(self, task_type):
                return True

            def known_no_data_codes(self, task_type):
                return set()

        with patch("stocks.tasks.index_components_update.datetime", _Saturday):
            result = self._generate(_Orm(), params={"mode": "refresh"}, dry_run=True)

        self.assertEqual(result["generated"], 2)

    def test_empty_index_list_raises(self):
        with patch("stocks.tasks.index_components_update.datetime", _Saturday):
            with self.assertRaises(RuntimeError):
                self._generate(_FakeOrm(), indices=[])

    def test_dry_run_does_not_insert(self):
        orm = _FakeOrm()
        with patch("stocks.tasks.index_components_update.datetime", _Saturday):
            self._generate(orm, dry_run=True)
        self.assertEqual(orm.inserted, [])

    def test_run_writes_csv(self):
        with patch("views.index_components_views.fetch_index_components_csv",
                   return_value=(True, 300, None)) as fetch:
            ok = IndexComponentsTask(_FakeOrm()).run(
                params_str='{"code":"000300","name":"沪深300"}')
        self.assertTrue(ok)
        fetch.assert_called_once_with("000300", "沪深300")

    def test_run_without_components_is_successful_no_data(self):
        task = IndexComponentsTask(_FakeOrm())
        result = (False, 0, '指数 480003 无成份股',
                  'NO_COMPONENTS', {'retryable': False, 'counts_toward_circuit': False})
        with patch("views.index_components_views.fetch_index_components_csv",
                   return_value=result):
            ok = task.run(params_str='{"code":"480003","name":"湾区综指R"}')

        self.assertTrue(ok)
        self.assertTrue(task.no_new_data)
        self.assertFalse(task.retryable)
        self.assertFalse(task.counts_toward_circuit)
        self.assertIn('480003', task.last_error)

    def test_run_source_error_records_error_for_retry(self):
        task = IndexComponentsTask(_FakeOrm())
        result = (False, 0, '指数 000300 数据源故障',
                  'SOURCE_ERROR', {'retryable': True, 'counts_toward_circuit': True})
        with patch("views.index_components_views.fetch_index_components_csv",
                   return_value=result):
            ok = task.run(params_str='{"code":"000300","name":"沪深300"}')

        self.assertFalse(ok)
        self.assertTrue(task.retryable)
        self.assertTrue(task.counts_toward_circuit)
        self.assertIn('000300', task.last_error)

    def test_run_without_code_fails(self):
        self.assertFalse(IndexComponentsTask(_FakeOrm()).run(params_str="{}"))

    def test_legacy_three_tuple_failure_still_runs(self):
        task = IndexComponentsTask(_FakeOrm())
        with patch("views.index_components_views.fetch_index_components_csv",
                   return_value=(False, 0, '旧调用方')):
            ok = task.run(params_str='{"code":"000300","name":"沪深300"}')

        self.assertFalse(ok)
        self.assertEqual(task.last_error, '旧调用方')
        self.assertTrue(task.retryable)


class IndexComponentsCsvStatusTests(SimpleTestCase):
    def test_no_components_metadata_is_not_retryable(self):
        from views.index_components_views import fetch_index_components_csv

        with patch("views.index_components_views.AkshareFetcher") as fetcher_class, \
                patch("views.index_components_views.os.makedirs"):
            fetcher_class.return_value.fetch_index_stock_cons_with_status.return_value = (
                [], 'NO_COMPONENTS', '指数 480003 无成份股')
            result = fetch_index_components_csv('480003', '湾区综指R')

        self.assertEqual(result[0], False)
        self.assertEqual(result[3], 'NO_COMPONENTS')
        self.assertFalse(result[4]['retryable'])
        self.assertFalse(result[4]['counts_toward_circuit'])

    def test_finalize_loads_stock_index(self):
        def fake_load(data, main_path, append_path, table_name, *args, **kwargs):
            data["load_message"] = "ok"
            return data

        with patch("views.restore_backup.trigger_load_after_download",
                   side_effect=fake_load) as load:
            IndexComponentsTask.finalize()
        args = load.call_args[0]
        self.assertEqual(args[1], "data/index_components")
        self.assertEqual(args[3], "stock_index")


class GenerateViewTests(SimpleTestCase):
    """三个生成接口：返回文案、参数透传、异常不炸成 500 以外的东西。"""

    def setUp(self):
        self.factory = APIRequestFactory()

    def _post(self, view_cls, task_path, query="", result=None):
        payload = result or {"generated": 3, "skipped_duplicate": 1,
                             "total": 4, "dry_run": False}
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch(task_path, return_value=payload) as generate:
            response = view_cls.as_view()(self.factory.post(f"/x{query}"))
        return response, generate

    def test_adjust_factor_message_and_force(self):
        from views.adjust_factor_views import AdjustFactorGenerateView

        response, generate = self._post(
            AdjustFactorGenerateView, "stocks.tasks.AdjustFactorTask.generate")
        self.assertEqual(response.status_code, 200)
        self.assertIn("已生成 3 个", response.data["message"])
        self.assertTrue(generate.call_args.kwargs["params"]["force"])

    def test_adjust_factor_force_can_be_disabled(self):
        from views.adjust_factor_views import AdjustFactorGenerateView

        _, generate = self._post(
            AdjustFactorGenerateView, "stocks.tasks.AdjustFactorTask.generate", "?force=0")
        self.assertEqual(generate.call_args.kwargs["params"], {})

    def test_adjust_factor_codes_filter_is_forwarded(self):
        from views.adjust_factor_views import AdjustFactorGenerateView

        _, generate = self._post(
            AdjustFactorGenerateView,
            "stocks.tasks.AdjustFactorTask.generate",
            "?codes=688111,688001,688111",
        )
        self.assertEqual(
            generate.call_args.kwargs["params"]["codes"],
            ["688111", "688001"],
        )

    def test_adjust_factor_reports_skipped_reason(self):
        from views.adjust_factor_views import AdjustFactorGenerateView

        response, _ = self._post(
            AdjustFactorGenerateView, "stocks.tasks.AdjustFactorTask.generate",
            result={"generated": 0, "skipped_duplicate": 0, "total": 0,
                    "dry_run": False, "skipped_reason": "非周六且复权因子未过期"})
        self.assertIn("未生成任务", response.data["message"])

    def test_financial_mode_is_forwarded(self):
        from views.financial_data_views import FinancialDataGenerateView

        response, generate = self._post(
            FinancialDataGenerateView, "stocks.tasks.FinancialDataTask.generate",
            "?mode=full")
        self.assertEqual(response.data["mode"], "full")
        self.assertEqual(generate.call_args.kwargs["params"], {"mode": "full"})

    def test_financial_nothing_pending_message(self):
        from views.financial_data_views import FinancialDataGenerateView

        response, _ = self._post(
            FinancialDataGenerateView, "stocks.tasks.FinancialDataTask.generate",
            result={"generated": 0, "skipped_duplicate": 0, "skipped_no_range": 0,
                    "total": 0, "dry_run": False, "mode": "incremental",
                    "nothing_pending": True})
        self.assertIn("报告期均已是最新", response.data["message"])

    def test_index_components_dry_run_is_forwarded(self):
        from views.index_components_views import IndexComponentsGenerateView

        response, generate = self._post(
            IndexComponentsGenerateView, "stocks.tasks.IndexComponentsTask.generate",
            "?dry_run=1",
            result={"generated": 2, "skipped_duplicate": 0, "total": 2,
                    "dry_run": True, "mode": "incremental"})
        self.assertTrue(response.data["dry_run"])
        self.assertIn("将生成 2 个", response.data["message"])
        self.assertTrue(generate.call_args.kwargs["dry_run"])

    def test_generate_error_returns_500(self):
        from views.index_components_views import IndexComponentsGenerateView

        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.tasks.IndexComponentsTask.generate",
                   side_effect=RuntimeError("akshare down")):
            response = IndexComponentsGenerateView.as_view()(self.factory.post("/x"))
        self.assertEqual(response.status_code, 500)
        self.assertFalse(response.data["success"])


class QueueFinalizerTests(SimpleTestCase):
    """队列跑空后按任务类型各调一次 finalize，并且只调一次。"""

    def setUp(self):
        from stocks.tasks import QueueUpdateTask

        self.queue = QueueUpdateTask
        self.queue._queue_ctrl['completed_types'] = set()

    def tearDown(self):
        self.queue._queue_ctrl['completed_types'] = set()

    def test_finalize_runs_for_completed_types_only(self):
        calls = []

        class Done:
            @classmethod
            def finalize(cls, stats=None):
                calls.append("done")
                return "loaded"

        class NeverRun:
            @classmethod
            def finalize(cls, stats=None):
                calls.append("never")
                return None

        self.queue._queue_ctrl['completed_types'] = {"Done"}
        with patch("stocks.tasks.TASK_CLASSES", {"Done": Done, "NeverRun": NeverRun}):
            self.queue._run_finalizers()

        self.assertEqual(calls, ["done"])
        # 收尾跑完要清空，否则下次跑空会重复装载
        self.assertEqual(self.queue._queue_ctrl['completed_types'], set())

    def test_finalize_failure_does_not_stop_others(self):
        calls = []

        class Broken:
            @classmethod
            def finalize(cls, stats=None):
                raise RuntimeError("load pipeline busy")

        class Healthy:
            @classmethod
            def finalize(cls, stats=None):
                calls.append("healthy")
                return None

        self.queue._queue_ctrl['completed_types'] = {"Broken", "Healthy"}
        with patch("stocks.tasks.TASK_CLASSES", {"Broken": Broken, "Healthy": Healthy}):
            self.queue._run_finalizers()

        self.assertEqual(calls, ["healthy"])


class FinancialScheduleTests(SimpleTestCase):
    """财务数据必须手动触发。

    财务一季才更新一次，每天 20:00 的自动任务在首次全量下载后必然生成
    0 条任务（增量按报告期判定），留着只会让人误以为在跑。
    """

    def test_scheduled_financial_job_is_disabled(self):
        from stocks.schedule_configs import DEFAULT_CONFIGS

        config = DEFAULT_CONFIGS.get("FINANCIAL_DATA_Update")
        self.assertIsNotNone(config)
        self.assertFalse(config["enabled"])
