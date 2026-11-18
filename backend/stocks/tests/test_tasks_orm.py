"""任务队列 ORM 测试（stocks/tasks/tasksOrm.py）。

QtasksOrm 是队列的存储层，任务状态机（待处理 → 处理中 → 成功/失败）在此落地。
任务队列已从 MongoDB 迁到 SQLite，这里直接打真实测试库，重点覆盖状态转换时
started_at/ended_at 的写入规则、筛选与排序、认领的原子性，以及总览缓存。
"""

from django.db import transaction
from django.test import TestCase, TransactionTestCase

from stocks.models import Task
from stocks.tasks.tasksOrm import QtasksOrm


class OrmTestCase(TestCase):
    def setUp(self):
        self.orm = QtasksOrm.get_instance()
        # 单例跨用例复用，清掉上一轮留下的聚合缓存，避免读到旧数据
        self.orm._invalidate_caches()

    def make_task(self, task_id="t1", task_type="TYPE", params="{}", priority=0,
                  status="待处理", desc="desc"):
        return Task.objects.create(
            task_id=task_id, task_type=task_type, task_desc=desc,
            task_params=params, priority=priority, status=status,
        )


class InsertTaskTests(OrmTestCase):
    def test_inserts_expected_fields(self):
        self.orm.insert_task("t1", "TYPE", "desc", "{}", 3, "待处理")

        task = Task.objects.get(task_id="t1")
        self.assertEqual(task.task_type, "TYPE")
        self.assertEqual(task.priority, 3)
        self.assertEqual(task.status, "待处理")
        self.assertIsNone(task.started_at)
        self.assertIsNone(task.ended_at)
        self.assertIsNotNone(task.created_at)

    def test_priority_is_coerced_to_int(self):
        self.orm.insert_task("t", "T", "", "{}", None, "待处理")
        self.assertEqual(Task.objects.get(task_id="t").priority, 0)

    def test_duplicate_task_id_raises(self):
        self.make_task("dup")
        # IntegrityError 会弄脏当前事务，必须包一层 atomic，否则后续查询全部报错
        with self.assertRaises(Exception):
            with transaction.atomic():
                self.orm.insert_task("dup", "T", "", "{}", 0, "待处理")
        self.assertEqual(Task.objects.filter(task_id="dup").count(), 1)


class UpdateStatusTests(OrmTestCase):
    def _updated(self, status):
        self.make_task("t1")
        self.orm.update_task_status("t1", status)
        return Task.objects.get(task_id="t1")

    def test_pending_clears_timestamps(self):
        task = self._updated("待处理")
        self.assertIsNone(task.started_at)
        self.assertIsNone(task.ended_at)

    def test_processing_sets_started_only(self):
        task = self._updated("处理中")
        self.assertIsNotNone(task.started_at)
        self.assertIsNone(task.ended_at)

    def test_success_sets_ended(self):
        task = self._updated("成功")
        self.assertIsNotNone(task.ended_at)

    def test_failure_sets_ended(self):
        self.assertIsNotNone(self._updated("失败").ended_at)

    def test_cancelled_sets_ended(self):
        self.assertIsNotNone(self._updated("已取消").ended_at)

    def test_unknown_status_only_changes_status(self):
        self.make_task("t1")
        self.orm.update_task_status("t1", "某个新状态")
        task = Task.objects.get(task_id="t1")
        self.assertEqual(task.status, "某个新状态")
        self.assertIsNone(task.started_at)
        self.assertIsNone(task.ended_at)

    def test_missing_task_is_tolerated(self):
        # 不存在只记警告，不抛异常
        self.orm.update_task_status("ghost", "成功")
        self.assertFalse(Task.objects.filter(task_id="ghost").exists())


class UpdateTaskLoadStateTests(OrmTestCase):
    def test_batch_updates_only_supplied_fields(self):
        self.make_task("a")
        self.make_task("b")
        self.make_task("untouched")

        updated = self.orm.update_task_load_state(
            ["a", "b"], load_job_id="job-1", load_status="loading",
            csv_path="data/daily_append",
        )

        self.assertEqual(updated, 2)
        for task_id in ("a", "b"):
            task = Task.objects.get(task_id=task_id)
            self.assertEqual(task.load_job_id, "job-1")
            self.assertEqual(task.load_status, "loading")
            self.assertEqual(task.csv_path, "data/daily_append")
            self.assertEqual(task.loaded_rows, 0)
            self.assertIsNone(task.loaded_at)
        self.assertEqual(Task.objects.get(task_id="untouched").load_job_id, "")

    def test_empty_ids_are_a_noop(self):
        self.assertEqual(self.orm.update_task_load_state([], load_status="completed"), 0)

    def test_no_data_is_not_overwritten_by_load_backfill(self):
        """no_data 是「本轮无产出」的终态，装载回填不能改写它。

        2026-11-18 ETF 530080 实测：任务被 finalize 的 completed 回填覆盖后，
        下载完成 1668 / 已入库 1667，数据集一直显示「待入库」。
        """
        self.make_task("nodata")
        self.assertEqual(
            self.orm.update_task_load_state(["nodata"], load_status="no_data"), 1
        )
        self.assertEqual(Task.objects.get(task_id="nodata").load_status, "no_data")

        # finalize 的 completed 回填必须跳过它
        updated = self.orm.update_task_load_state(
            ["nodata"], load_status="completed", loaded_at="2026-11-18 10:25:00"
        )
        self.assertEqual(updated, 0)
        task = Task.objects.get(task_id="nodata")
        self.assertEqual(task.load_status, "no_data")
        self.assertIsNone(task.loaded_at)

        # 同一批里的普通任务照常回填，互不影响
        self.make_task("normal")
        updated = self.orm.update_task_load_state(
            ["nodata", "normal"], load_status="completed"
        )
        self.assertEqual(updated, 1)
        self.assertEqual(Task.objects.get(task_id="normal").load_status, "completed")
        self.assertEqual(Task.objects.get(task_id="nodata").load_status, "no_data")


class QueryTests(OrmTestCase):
    def setUp(self):
        super().setUp()
        self.make_task("a", task_type="STOCK_Update", params='{"code":"000001"}', priority=1)
        self.make_task("b", task_type="STOCK_Update", params='{"code":"600000"}', priority=5)
        self.make_task("c", task_type="INDEX_Update", params='{"code":"000300"}', status="成功")

    def test_list_filters_by_status_and_type(self):
        rows = self.orm.list_tasks(status="待处理", task_type="STOCK_Update")
        self.assertEqual({r["task_id"] for r in rows}, {"a", "b"})

    def test_list_sorts_by_priority_desc(self):
        rows = self.orm.list_tasks(task_type="STOCK_Update")
        self.assertEqual([r["task_id"] for r in rows], ["b", "a"])

    def test_list_honours_limit_and_offset(self):
        rows = self.orm.list_tasks(task_type="STOCK_Update", limit=1, offset=1)
        self.assertEqual([r["task_id"] for r in rows], ["a"])

    def test_list_supports_custom_sort(self):
        rows = self.orm.list_tasks(task_type="STOCK_Update", sort_order=[("priority", 1)])
        self.assertEqual([r["task_id"] for r in rows], ["a", "b"])

    def test_param_contains_matches_substring(self):
        rows = self.orm.list_tasks(param_contains="600000")
        self.assertEqual([r["task_id"] for r in rows], ["b"])

    def test_param_contains_escapes_like_wildcards(self):
        # 用户输入 % 不应被当成「匹配任意内容」的通配符
        self.assertEqual(self.orm.list_tasks(param_contains="%"), [])

    def test_get_task_returns_expected_shape(self):
        task = self.orm.get_task("a")
        self.assertEqual(
            set(task), {"task_id", "task_type", "task_desc", "task_params",
                        "priority", "status", "attempt", "created_at", "started_at", "ended_at",
                        "load_job_id", "load_status", "loaded_rows", "loaded_at",
                        "csv_path", "error_message"}
        )
        self.assertIsNone(self.orm.get_task("missing"))

    def test_count_uses_same_filters(self):
        self.assertEqual(self.orm.count_tasks(status="待处理"), 2)
        self.assertEqual(self.orm.count_tasks(task_type="INDEX_Update"), 1)
        self.assertEqual(self.orm.count_tasks(), 3)

    def test_list_task_types_is_sorted_and_distinct(self):
        self.assertEqual(self.orm.list_task_types(), ["INDEX_Update", "STOCK_Update"])


class DeleteTests(OrmTestCase):
    def setUp(self):
        super().setUp()
        self.make_task("a", status="成功")
        self.make_task("b", status="失败", task_type="INDEX_Update")

    def test_delete_task_returns_none(self):
        # 沿用旧行为：无返回值，调用方不能据返回值判断是否真的删掉
        self.assertIsNone(self.orm.delete_task("a"))
        self.assertFalse(Task.objects.filter(task_id="a").exists())

    def test_delete_all_returns_count(self):
        self.assertEqual(self.orm.delete_all_tasks(), 2)
        self.assertEqual(Task.objects.count(), 0)

    def test_delete_tasks_rejects_empty_filter(self):
        # 无条件删除会清空整表，必须显式走 delete_all_tasks；这里直接拒绝
        with self.assertRaises(ValueError):
            self.orm.delete_tasks()
        self.assertEqual(Task.objects.count(), 2)

    def test_delete_tasks_deletes_by_filter(self):
        self.assertEqual(self.orm.delete_tasks(status="失败"), 1)
        self.assertEqual([t.task_id for t in Task.objects.all()], ["a"])

    def test_delete_tasks_supports_param_contains(self):
        self.make_task("c", params='{"code":"002813"}')
        self.assertEqual(self.orm.delete_tasks(param_contains="002813"), 1)


class ResetTests(OrmTestCase):
    def test_resets_processing_to_pending(self):
        self.make_task("a", status="处理中")
        self.make_task("b", status="处理中", task_type="INDEX_Update")
        self.assertEqual(self.orm.reset_processing_tasks_to_pending(), 2)
        self.assertEqual(Task.objects.filter(status="待处理").count(), 2)

    def test_reset_is_scoped_by_task_type(self):
        self.make_task("a", status="处理中")
        self.make_task("b", status="处理中", task_type="INDEX_Update")
        self.assertEqual(self.orm.reset_processing_tasks_to_pending(task_type="INDEX_Update"), 1)
        self.assertEqual(Task.objects.get(task_id="a").status, "处理中")

    def test_bulk_reset_is_noop_for_empty_statuses(self):
        self.make_task("a", status="失败")
        self.assertEqual(self.orm.bulk_reset_to_pending([]), 0)
        self.assertEqual(Task.objects.get(task_id="a").status, "失败")

    def test_bulk_reset_sets_pending_and_clears_timestamps(self):
        self.make_task("a", status="失败")
        Task.objects.filter(task_id="a").update(started_at=None, ended_at=None)
        self.assertEqual(self.orm.bulk_reset_to_pending(["失败", "处理中"]), 1)
        task = Task.objects.get(task_id="a")
        self.assertEqual(task.status, "待处理")
        self.assertIsNone(task.started_at)
        self.assertIsNone(task.ended_at)

    def test_bulk_reset_never_touches_processing(self):
        # 处理中的任务可能正被 worker 执行，重置会被第二个 worker 重复认领
        self.make_task("a", status="处理中")
        self.assertEqual(self.orm.bulk_reset_to_pending(["处理中"]), 0)
        self.assertEqual(Task.objects.get(task_id="a").status, "处理中")


class ClaimTests(OrmTestCase):
    def test_next_pending_claims_highest_priority(self):
        self.make_task("low", priority=1)
        self.make_task("high", priority=9)
        item = self.orm.next_pending_task()
        self.assertEqual(item["task_id"], "high")
        self.assertEqual(item["status"], "处理中")
        self.assertIsNotNone(Task.objects.get(task_id="high").started_at)
        self.assertEqual(Task.objects.get(task_id="low").status, "待处理")

    def test_next_pending_returns_none_when_empty(self):
        self.assertIsNone(self.orm.next_pending_task())

    def test_next_pending_honours_task_type(self):
        self.make_task("a", task_type="INDEX_Update", priority=9)
        self.make_task("b", task_type="STOCK_Update", priority=1)
        self.assertEqual(self.orm.next_pending_task(task_type="STOCK_Update")["task_id"], "b")

    def test_claim_task_succeeds_once(self):
        self.make_task("t1")
        self.assertTrue(self.orm.claim_task("t1"))
        self.assertFalse(self.orm.claim_task("t1"))
        self.assertEqual(Task.objects.get(task_id="t1").status, "处理中")

    def test_claim_task_returns_false_for_missing(self):
        self.assertFalse(self.orm.claim_task("ghost"))

    def test_complete_task_sets_terminal_status(self):
        self.make_task("t1", status="处理中")
        self.orm.complete_task("t1", True)
        task = Task.objects.get(task_id="t1")
        self.assertEqual(task.status, "成功")
        self.assertIsNotNone(task.ended_at)


class ConcurrentClaimTests(TransactionTestCase):
    """多线程同时认领：同一条任务不能被两个 worker 各执行一遍。"""

    def test_each_task_claimed_exactly_once(self):
        import threading

        orm = QtasksOrm.get_instance()
        orm._invalidate_caches()
        for i in range(20):
            Task.objects.create(task_id=f"t{i}", task_type="T", task_params="{}", priority=i)

        claimed = []
        lock = threading.Lock()

        def worker():
            while True:
                item = orm.next_pending_task()
                if item is None:
                    return
                with lock:
                    claimed.append(item["task_id"])

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(len(claimed), 20)
        self.assertEqual(len(set(claimed)), 20, "同一条任务被认领了两次")
        self.assertEqual(Task.objects.filter(status="处理中").count(), 20)


class SummaryTests(OrmTestCase):
    def setUp(self):
        super().setUp()
        self.make_task("a", status="成功", task_type="T")
        self.make_task("b", status="成功", task_type="T")
        self.make_task("c", status="失败", task_type="T")

    def test_summary_aggregates_by_type_and_status(self):
        summary = self.orm.get_summary()
        self.assertEqual(summary["total"], 3)
        self.assertEqual(summary["types"]["T"]["total"], 3)
        self.assertEqual(summary["types"]["T"]["成功"], 2)
        self.assertEqual(summary["status_total"]["失败"], 1)

    def test_summary_is_cached_within_ttl(self):
        first = self.orm.get_summary()
        self.make_task("d", status="待处理", task_type="T")  # 绕过 orm，缓存不失效
        self.assertIs(self.orm.get_summary(), first)

    def test_write_invalidates_summary_cache(self):
        self.orm.get_summary()
        self.orm.delete_all_tasks()
        self.assertEqual(self.orm.get_summary()["total"], 0)


class CreateTaskTests(OrmTestCase):
    def test_create_task_returns_generated_id(self):
        tid = self.orm.create_task("TYPE", task_desc="d", task_params='{"a":1}', priority=2)
        self.assertTrue(tid)
        task = Task.objects.get(task_id=tid)
        self.assertEqual(task.task_type, "TYPE")
        self.assertEqual(task.priority, 2)
        self.assertEqual(task.status, "待处理")

    def test_create_task_accepts_explicit_id(self):
        self.assertEqual(self.orm.create_task("T", task_id="fixed"), "fixed")
        self.assertTrue(Task.objects.filter(task_id="fixed").exists())
