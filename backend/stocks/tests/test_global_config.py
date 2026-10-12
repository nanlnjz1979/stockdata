"""调度配置（GlobalConfig）初始化写回行为的测试。

回归：`GlobalConfig.__init__` 原先无条件调用 `save_all_schedule_configs_to_db`
（delete_many({}) + insert_many），只读构造也会先清空再重写整个集合。现在只在
确实补入了缺失的默认项时才回写，且「缺失项会被补进去」的语义不变。
"""

from django.test import SimpleTestCase

from global_config.config import GlobalConfig


class FakeCollection:
    def __init__(self, docs=None):
        self.docs = [dict(d) for d in (docs or [])]
        self.deleted = False
        self.inserted = None

    def find(self, *a, **kw):
        return [dict(d) for d in self.docs]

    def delete_many(self, *a, **kw):
        self.deleted = True
        self.docs = []

    def insert_many(self, docs):
        self.inserted = list(docs)
        self.docs.extend(docs)


class FakeConn:
    """支持 conn['stockdata']['schedule_configs'] 的取值方式。"""

    def __init__(self, collection):
        self.collection = collection

    def __getitem__(self, key):
        return {"schedule_configs": self.collection}


def _default_docs():
    return [{"_id": key, **value} for key, value in GlobalConfig.DEFAULT_SCHEDULE_CONFIGS.items()]


class GlobalConfigWritebackTests(SimpleTestCase):
    def test_readonly_init_does_not_rewrite_when_defaults_present(self):
        conn = FakeConn(FakeCollection(_default_docs()))
        GlobalConfig(mongo_conn=conn)
        # 默认项齐全 → 库与内存一致 → 不应触发破坏性的清空/重写
        self.assertFalse(conn.collection.deleted)
        self.assertIsNone(conn.collection.inserted)

    def test_missing_defaults_are_backfilled(self):
        conn = FakeConn(FakeCollection([]))
        gc = GlobalConfig(mongo_conn=conn)
        self.assertTrue(conn.collection.deleted)
        ids = {doc["_id"] for doc in conn.collection.inserted}
        self.assertEqual(ids, set(GlobalConfig.DEFAULT_SCHEDULE_CONFIGS))
        # 内存字典同样补齐了默认项
        self.assertEqual(set(gc._schedule_configs), set(GlobalConfig.DEFAULT_SCHEDULE_CONFIGS))

    def test_existing_custom_config_kept_and_defaults_added(self):
        custom = {"_id": "CUSTOM", "name": "自定义", "task_desc": "d",
                  "params": "{}", "schedule_time": "09:00", "enabled": 1}
        conn = FakeConn(FakeCollection([custom]))
        GlobalConfig(mongo_conn=conn)
        ids = {doc["_id"] for doc in conn.collection.inserted}
        self.assertIn("CUSTOM", ids)
        self.assertEqual(ids, {"CUSTOM"} | set(GlobalConfig.DEFAULT_SCHEDULE_CONFIGS))

    def test_readonly_init_reads_all_rows(self):
        conn = FakeConn(FakeCollection(_default_docs()))
        gc = GlobalConfig(mongo_conn=conn)
        self.assertEqual(gc.get_schedule_config("STOCK_Update")["name"], "更新新每日股票数据")
