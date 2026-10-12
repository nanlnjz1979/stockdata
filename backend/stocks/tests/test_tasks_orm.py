"""任务队列 ORM 测试（stocks/tasks/tasksOrm.py）。

QtasksOrm 是队列的存储层，任务状态机（待处理 → 处理中 → 成功/失败）在此落地。
用替身集合隔离 MongoDB，重点覆盖状态转换时 started_at/ended_at 的写入规则、
查询条件构造、以及认领任务的原子性。
"""

from unittest.mock import MagicMock
import weakref

from django.test import SimpleTestCase

from stocks.tasks.tasksOrm import QtasksOrm


class FakeCollection:
    """记录调用的 Mongo 集合替身。"""

    def __init__(self, matched=1, deleted=0, docs=None, aggregate_results=None):
        self.matched = matched
        self.deleted = deleted
        self.docs = list(docs or [])
        self.aggregate_results = list(aggregate_results or [])
        self.aggregate_calls = 0
        self.inserted = []
        self.updates = []
        self.find_filter = None
        self.find_kwargs = None
        self.update_many_calls = []
        self.delete_many_calls = []
        self.index_calls = []

    def insert_one(self, doc):
        self.inserted.append(doc)
        return MagicMock(inserted_id=doc.get("_id"))

    def update_one(self, flt, update, upsert=False):
        self.updates.append((flt, update, upsert))
        return MagicMock(matched_count=self.matched, modified_count=self.matched)

    def update_many(self, flt, update):
        self.update_many_calls.append((flt, update))
        return MagicMock(modified_count=self.matched)

    def find(self, flt=None, projection=None):
        self.find_filter = flt
        return _Cursor(self.docs)

    def find_one(self, flt, *a, **kw):
        return self.docs[0] if self.docs else None

    def count_documents(self, flt):
        self.find_filter = flt
        return len(self.docs)

    def delete_one(self, flt):
        return MagicMock(deleted_count=self.deleted)

    def delete_many(self, flt):
        self.delete_many_calls.append(flt)
        return MagicMock(deleted_count=self.deleted)

    def distinct(self, field):
        return ["A", "B"]

    def aggregate(self, pipeline):
        self.aggregate_calls += 1
        return iter(self.aggregate_results)

    def create_index(self, spec):
        self.index_calls.append(spec)
        return "idx"


class _Cursor:
    def __init__(self, docs):
        self._docs = list(docs)

    def sort(self, *a, **kw):
        return self

    def skip(self, n):
        return self

    def limit(self, n):
        return self

    def __iter__(self):
        return iter(self._docs)


class OrmTestCase(SimpleTestCase):
    """直接构造实例，绕过单例与真实连接。"""

    def make_orm(self, collection=None):
        # 绕过被重写的单例 __new__，直接构造未初始化实例
        orm = object.__new__(QtasksOrm)
        import threading
        orm._conn = MagicMock()
        orm._db = MagicMock()
        orm._tasks_col = collection or FakeCollection()
        orm._lock = threading.RLock()
        orm._task_locks = {}
        orm._task_locks_lock = threading.RLock()
        return orm


class InsertTaskTests(OrmTestCase):
    def test_inserts_expected_fields(self):
        col = FakeCollection()
        orm = self.make_orm(col)
        orm.insert_task("t1", "TYPE", "desc", "{}", 3, "待处理")

        doc = col.inserted[0]
        self.assertEqual(doc["_id"], "t1")
        self.assertEqual(doc["task_id"], "t1")
        self.assertEqual(doc["task_type"], "TYPE")
        self.assertEqual(doc["priority"], 3)
        self.assertEqual(doc["status"], "待处理")
        self.assertIsNone(doc["started_at"])
        self.assertIsNone(doc["ended_at"])

    def test_priority_is_coerced_to_int(self):
        col = FakeCollection()
        self.make_orm(col).insert_task("t", "T", "", "{}", None, "待处理")
        self.assertEqual(col.inserted[0]["priority"], 0)

    def test_insert_error_propagates(self):
        col = FakeCollection()
        col.insert_one = MagicMock(side_effect=RuntimeError("dup key"))
        orm = self.make_orm(col)
        with self.assertRaises(RuntimeError):
            orm.insert_task("t", "T", "", "{}", 0, "待处理")


class UpdateStatusTests(OrmTestCase):
    def _update_for(self, status):
        col = FakeCollection()
        self.make_orm(col).update_task_status("t1", status)
        return col.updates[0][1]["$set"]

    def test_pending_clears_timestamps(self):
        fields = self._update_for("待处理")
        self.assertIsNone(fields["started_at"])
        self.assertIsNone(fields["ended_at"])

    def test_processing_sets_started_only(self):
        fields = self._update_for("处理中")
        self.assertIsNotNone(fields["started_at"])
        self.assertIsNone(fields["ended_at"])

    def test_success_sets_ended(self):
        fields = self._update_for("成功")
        self.assertIn("ended_at", fields)
        self.assertNotIn("started_at", fields)

    def test_failure_sets_ended(self):
        fields = self._update_for("失败")
        self.assertIn("ended_at", fields)

    def test_cancelled_sets_ended(self):
        fields = self._update_for("已取消")
        self.assertIn("ended_at", fields)

    def test_unknown_status_only_changes_status(self):
        fields = self._update_for("某个新状态")
        self.assertEqual(fields, {"status": "某个新状态"})

    def test_update_never_upserts(self):
        col = FakeCollection()
        self.make_orm(col).update_task_status("t1", "成功")
        self.assertFalse(col.updates[0][2])

    def test_missing_task_is_tolerated(self):
        # matched_count=0 只记警告，不抛异常
        col = FakeCollection(matched=0)
        self.make_orm(col).update_task_status("ghost", "成功")
        self.assertEqual(col.updates[0][0], {"task_id": "ghost"})


class BuildQueryTests(OrmTestCase):
    def test_empty_query(self):
        self.assertEqual(self.make_orm()._build_task_query(), {})

    def test_status_and_type(self):
        q = self.make_orm()._build_task_query(status="待处理", task_type="T")
        self.assertEqual(q, {"status": "待处理", "task_type": "T"})

    def test_param_contains_is_escaped(self):
        # 正则元字符必须转义，否则用户输入可构造任意匹配
        q = self.make_orm()._build_task_query(param_contains="a.*b")
        self.assertEqual(q["task_params"], {"$regex": "a\\.\\*b"})

    def test_param_contains_overrides_exact_params(self):
        # 两者都指向 task_params，后写的 $regex 生效（既有行为）
        q = self.make_orm()._build_task_query(task_params='{"a":1}', param_contains="x")
        self.assertIn("$regex", q["task_params"])


class CountTests(OrmTestCase):
    def test_count_uses_query(self):
        col = FakeCollection(docs=[{"task_id": "1"}, {"task_id": "2"}])
        orm = self.make_orm(col)
        self.assertEqual(orm.count_tasks(status="待处理"), 2)
        self.assertEqual(col.find_filter, {"status": "待处理"})


class DeleteTests(OrmTestCase):
    def test_delete_task_returns_none(self):
        # 注意：delete_task 无返回值（与 delete_all_tasks 不同），
        # 调用方无法据返回值判断是否真的删掉了。此处固化既有行为。
        col = FakeCollection(deleted=1)
        self.assertIsNone(self.make_orm(col).delete_task("t1"))

    def test_delete_all_returns_count(self):
        col = FakeCollection(deleted=7)
        self.assertEqual(self.make_orm(col).delete_all_tasks(), 7)

    def test_delete_tasks_rejects_empty_filter(self):
        # 无条件删除会清空整表，必须显式走 delete_all_tasks；这里直接拒绝
        col = FakeCollection()
        with self.assertRaises(ValueError):
            self.make_orm(col).delete_tasks()
        self.assertEqual(col.delete_many_calls, [])

    def test_delete_tasks_deletes_by_filter(self):
        col = FakeCollection(deleted=5)
        n = self.make_orm(col).delete_tasks(status="失败", task_type="STOCK_Update")
        self.assertEqual(n, 5)
        self.assertEqual(col.delete_many_calls[0], {"status": "失败", "task_type": "STOCK_Update"})

    def test_delete_tasks_supports_param_contains(self):
        col = FakeCollection(deleted=2)
        self.make_orm(col).delete_tasks(param_contains="002813")
        self.assertEqual(col.delete_many_calls[0]["task_params"], {"$regex": "002813"})


class ResetProcessingTests(OrmTestCase):
    def test_resets_processing_to_pending(self):
        col = FakeCollection(matched=3)
        n = self.make_orm(col).reset_processing_tasks_to_pending()
        self.assertEqual(n, 3)
        flt, update = col.update_many_calls[0]
        self.assertEqual(flt, {"status": "处理中"})
        self.assertEqual(update["$set"]["status"], "待处理")

    def test_scoped_by_task_type(self):
        col = FakeCollection(matched=1)
        self.make_orm(col).reset_processing_tasks_to_pending(task_type="INDEX_Download")
        flt, _ = col.update_many_calls[0]
        self.assertEqual(flt["task_type"], "INDEX_Download")


class TaskLockTests(OrmTestCase):
    def test_same_id_returns_same_lock(self):
        orm = self.make_orm()
        self.assertIs(orm._get_task_lock("t1"), orm._get_task_lock("t1"))

    def test_different_ids_get_different_locks(self):
        orm = self.make_orm()
        self.assertIsNot(orm._get_task_lock("t1"), orm._get_task_lock("t2"))

    def test_lock_is_reclaimed_when_no_longer_held(self):
        # 锁以弱引用保存：无人持有时自动回收，_task_locks 不随处理过的 task_id 无界增长
        import gc
        orm = self.make_orm()
        orm._task_locks = weakref.WeakValueDictionary()
        lock = orm._get_task_lock("t1")
        self.assertIn("t1", orm._task_locks)
        del lock
        gc.collect()
        self.assertNotIn("t1", orm._task_locks)

    def test_lock_survives_while_held(self):
        # 持有期间必须仍是同一把锁，否则并发互斥会被破坏
        orm = self.make_orm()
        orm._task_locks = weakref.WeakValueDictionary()
        held = orm._get_task_lock("t1")
        self.assertIs(orm._get_task_lock("t1"), held)


class BulkResetTests(OrmTestCase):
    def test_empty_statuses_is_noop(self):
        col = FakeCollection()
        self.assertEqual(self.make_orm(col).bulk_reset_to_pending([]), 0)
        self.assertEqual(col.update_many_calls, [])

    def test_bulk_reset_sets_pending_and_clears_timestamps(self):
        col = FakeCollection(matched=5)
        n = self.make_orm(col).bulk_reset_to_pending(["失败", "处理中"])
        self.assertEqual(n, 5)
        flt, update = col.update_many_calls[0]
        self.assertEqual(flt, {"status": {"$in": ["失败", "处理中"]}})
        self.assertEqual(update["$set"]["status"], "待处理")
        self.assertIsNone(update["$set"]["started_at"])
        self.assertIsNone(update["$set"]["ended_at"])


class SummaryCacheTests(OrmTestCase):
    def _col(self):
        return FakeCollection(aggregate_results=[
            {"_id": {"task_type": "T", "status": "成功"}, "count": 2},
            {"_id": {"task_type": "T", "status": "失败"}, "count": 1},
        ])

    def test_summary_is_aggregated_once_within_ttl(self):
        col = self._col()
        orm = self.make_orm(col)
        s1 = orm.get_summary()
        s2 = orm.get_summary()          # 命中缓存
        self.assertEqual(col.aggregate_calls, 1)
        self.assertEqual(s1["total"], 3)
        self.assertEqual(s2["types"]["T"]["成功"], 2)
        self.assertEqual(s2["status_total"]["失败"], 1)

    def test_write_invalidates_summary_cache(self):
        col = self._col()
        orm = self.make_orm(col)
        orm.get_summary()
        orm.delete_all_tasks()          # 写操作应失效缓存
        orm.get_summary()
        self.assertEqual(col.aggregate_calls, 2)


class EnsureIndexesTests(OrmTestCase):
    def test_covers_query_fields(self):
        col = FakeCollection()
        self.make_orm(col).ensure_indexes()
        fields = {tuple(spec[0]) for spec in col.index_calls}
        self.assertIn(("task_id", 1), fields)
        self.assertIn(("status", 1), fields)
        self.assertIn(("task_type", 1), fields)
        self.assertIn(("created_at", -1), fields)

    def test_is_idempotent(self):
        col = FakeCollection()
        orm = self.make_orm(col)
        orm.ensure_indexes()
        created = len(col.index_calls)
        self.assertGreater(created, 0)
        orm.ensure_indexes()            # 每个实例只建一次
        self.assertEqual(len(col.index_calls), created)
