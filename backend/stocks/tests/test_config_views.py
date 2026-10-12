"""定时任务配置接口测试（views/config_views.py）。

这两个接口直接读写 MongoDB 的 schedule_configs 集合，是「改配置 → 立即生效」
链路的前半段。MongoDB 用替身对象模拟，不依赖真实连接。
"""

from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory

from views.config_views import ScheduleApplyView, ScheduleConfigView


class FakeCollection:
    """模拟 schedule_configs 集合：安全写只需 replace_one + delete_many({_id: {$nin}})。"""

    def __init__(self, docs=None):
        self.docs = list(docs or [])
        self.upserts = []
        self.deleted_filter = None

    def find(self, *a, **kw):
        return list(self.docs)

    def replace_one(self, flt, doc, upsert=False):
        self.upserts.append(dict(doc))
        for i, d in enumerate(self.docs):
            if d.get("_id") == doc["_id"]:
                self.docs[i] = dict(doc)
                return
        self.docs.append(dict(doc))

    def delete_many(self, flt):
        self.deleted_filter = flt
        nin = (flt or {}).get("_id", {}).get("$nin")
        if nin is None:
            self.docs = []
        else:
            self.docs = [d for d in self.docs if d.get("_id") in nin]


class FakeConn(dict):
    """支持 conn['stockdata']['schedule_configs'] 的取值方式。"""

    def __init__(self, collection):
        super().__init__()
        self.collection = collection

    def __getitem__(self, key):
        return {"schedule_configs": self.collection}


class ConfigViewTestCase(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()
        self.collection = FakeCollection()
        self.conn = FakeConn(self.collection)

    def _patch(self):
        return patch.multiple(
            "db",
            get_mongo_conn=MagicMock(return_value=self.conn),
            put_mongo_conn=MagicMock(),
        )

    def _get(self):
        with self._patch():
            return ScheduleConfigView.as_view()(self.factory.get("/api/configs/schedule"))

    def _put(self, payload):
        with self._patch():
            return ScheduleConfigView.as_view()(
                self.factory.put("/api/configs/schedule", payload, format="json")
            )


class ReadConfigTests(ConfigViewTestCase):
    def test_returns_items(self):
        self.collection.docs = [{
            "_id": "STOCK_Update", "name": "个股更新", "task_desc": "d",
            "params": "", "schedule_time": "16:30:00", "enabled": 1,
        }]
        response = self._get()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["items"][0]["id"], "STOCK_Update")

    def test_projects_only_expected_fields(self):
        # 只取白名单字段，避免把 Mongo 内部结构透给前端
        self.collection.docs = [{"_id": "a", "secret": "should-not-leak"}]
        response = self._get()
        self.assertNotIn("secret", response.data["items"][0])
        self.assertIn("id", response.data["items"][0])

    def test_empty_collection_returns_empty_list(self):
        response = self._get()
        self.assertEqual(response.data["items"], [])

    def test_connection_error_returns_500(self):
        with patch.multiple("db",
                            get_mongo_conn=MagicMock(side_effect=RuntimeError("mongo down")),
                            put_mongo_conn=MagicMock()):
            response = ScheduleConfigView.as_view()(self.factory.get("/api/configs/schedule"))
        self.assertEqual(response.status_code, 500)
        self.assertIn("查询失败", response.data["error"])


class WriteConfigTests(ConfigViewTestCase):
    def test_saves_items_list(self):
        response = self._put({"items": [{"id": "a", "name": "A", "enabled": 1}]})
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["saved"])
        self.assertEqual(self.collection.upserts[0]["_id"], "a")

    def test_accepts_configs_dict_form(self):
        # 前端另一处传的是 {configs: {id: {...}}}，两种格式都要认
        response = self._put({"configs": {"a": {"name": "A"}, "b": {"name": "B"}}})
        self.assertEqual(response.status_code, 200)
        ids = {d["_id"] for d in self.collection.upserts}
        self.assertEqual(ids, {"a", "b"})

    def test_replaces_existing_documents(self):
        # 「覆盖保存」语义：新项 upsert 后，旧项（不在新集合里）被删除，否则会残留
        self.collection.docs = [{"_id": "old"}]
        self._put({"items": [{"id": "new"}]})
        self.assertEqual(self.collection.deleted_filter, {"_id": {"$nin": ["new"]}})
        self.assertEqual([d["_id"] for d in self.collection.docs], ["new"])

    def test_keeps_documents_still_present(self):
        # 仍在新集合中的旧项不应被删除
        self.collection.docs = [{"_id": "keep"}, {"_id": "drop"}]
        self._put({"items": [{"id": "keep"}]})
        self.assertEqual([d["_id"] for d in self.collection.docs], ["keep"])

    def test_upsert_happens_before_delete(self):
        # 安全写的关键顺序：先 upsert 再删多余，失败时旧配置仍在
        self.collection.docs = [{"_id": "old"}]
        self._put({"items": [{"id": "new"}]})
        self.assertEqual(self.collection.upserts[0]["_id"], "new")

    def test_missing_both_forms_rejected(self):
        response = self._put({})
        self.assertEqual(response.status_code, 400)
        self.assertIn("items", response.data["error"])

    def test_items_wrong_type_rejected(self):
        response = self._put({"items": "not-a-list"})
        self.assertEqual(response.status_code, 400)

    def test_entries_without_id_are_skipped(self):
        self._put({"items": [{"id": "a"}, {"name": "no id"}, {"id": "  "}]})
        self.assertEqual([d["_id"] for d in self.collection.upserts], ["a"])

    def test_count_reflects_written_items(self):
        # count 取实际写入条数：无 id 的条目被跳过，不应计入
        response = self._put({"items": [{"id": "a"}, {"name": "no id"}]})
        self.assertEqual(response.data["count"], 1)
        self.assertEqual(len(self.collection.upserts), 1)

    def test_empty_items_writes_nothing(self):
        response = self._put({"items": []})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.collection.upserts, [])

    def test_save_error_returns_500(self):
        self.collection.replace_one = MagicMock(side_effect=RuntimeError("write failed"))
        response = self._put({"items": [{"id": "a"}]})
        self.assertEqual(response.status_code, 500)
        self.assertIn("保存失败", response.data["error"])

    def test_failure_during_upsert_does_not_delete_existing(self):
        # 安全写回归：upsert 中途失败时绝不能执行删除，原配置必须完整保留
        self.collection.docs = [{"_id": "old"}]
        self.collection.replace_one = MagicMock(side_effect=RuntimeError("write failed"))
        response = self._put({"items": [{"id": "new"}]})
        self.assertEqual(response.status_code, 500)
        self.assertIsNone(self.collection.deleted_filter)
        self.assertEqual([d["_id"] for d in self.collection.docs], ["old"])


class ApplyConfigTests(ConfigViewTestCase):
    def test_applies_and_reports_count(self):
        with patch("stocks.tasks.scheduler.build_schedules_from_global_config",
                   return_value=5):
            response = ScheduleApplyView.as_view()(
                self.factory.post("/api/configs/schedule/apply")
            )
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["success"])
        self.assertEqual(response.data["count"], 5)

    def test_failure_returns_500(self):
        with patch("stocks.tasks.scheduler.build_schedules_from_global_config",
                   side_effect=RuntimeError("scheduler down")):
            response = ScheduleApplyView.as_view()(
                self.factory.post("/api/configs/schedule/apply")
            )
        self.assertEqual(response.status_code, 500)
        self.assertFalse(response.data["success"])
