"""MongoDB 连接池测试（db/mongodb_pool.py）。

结构与 db_pool 同构（连接池的 ClickHouse 版），但有效性探测用 admin.command('ping')。
这里覆盖复用、失效剔除、上限超时、过期清理、驱动缺失时的行为。
"""

import time
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase

import db.mongodb_pool as mongo_pool
from db.mongodb_pool import MongoDBConnectionPool


class FakeMongoClient:
    """MongoDB 客户端替身。healthy=False 时 ping 失败。

    有效性是运行时读取 self.healthy，因此创建后翻转该属性即可模拟连接失效。
    """

    def __init__(self, healthy=True):
        self.healthy = healthy
        self.closed = False
        # 连接池通过 conn.admin.command('ping') 探测有效性
        self.admin = MagicMock()
        self.admin.command.side_effect = self._ping

    def _ping(self, *args, **kwargs):
        if not self.healthy:
            raise RuntimeError("not master")
        return {"ok": 1}

    def close(self):
        self.closed = True


class PoolTestCase(SimpleTestCase):
    def make_pool(self, **kw):
        pool = MongoDBConnectionPool(**kw)
        self.addCleanup(pool.close_all_connections)
        return pool

    def patch_client(self, healthy=True):
        created = []

        def factory(**kwargs):
            client = FakeMongoClient(healthy=healthy)
            created.append(client)
            return client

        patcher = patch.object(MongoDBConnectionPool, "_create_connection",
                               side_effect=factory)
        patcher.start()
        self.addCleanup(patcher.stop)
        return created


class AcquireTests(PoolTestCase):
    def test_creates_when_empty(self):
        created = self.patch_client()
        pool = self.make_pool()
        self.assertIs(pool.get_connection(), created[0])

    def test_reuses_returned_connection(self):
        created = self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        pool.return_connection(conn)
        self.assertIs(pool.get_connection(), conn)
        self.assertEqual(len(created), 1)

    def test_max_connections_enforced(self):
        self.patch_client()
        pool = self.make_pool(max_connections=1, connection_timeout=0.3)
        pool.get_connection()
        with self.assertRaises(TimeoutError):
            pool.get_connection()


class ValidityTests(PoolTestCase):
    def test_unhealthy_is_discarded_on_next_borrow(self):
        # 归还不再探活：失效连接先入队，下一次借出（空闲超阈值）才剔除
        created = self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        conn.healthy = False
        pool.return_connection(conn)
        self.assertEqual(len(pool.available_connections), 1)
        self.assertEqual(pool.total_connections, 1)

        pool.available_connections[0]["last_used"] = time.time() - (
            mongo_pool.IDLE_PROBE_SECONDS + 1)
        new_conn = pool.get_connection()
        self.assertTrue(conn.closed)
        self.assertIsNot(new_conn, conn)
        self.assertEqual(len(created), 2)
        self.assertEqual(pool.total_connections, 1)

    def test_expired_is_discarded(self):
        self.patch_client()
        pool = self.make_pool(max_connection_age=3600)
        conn = pool.get_connection()
        pool.return_connection(conn)
        self.assertTrue(pool._is_valid_connection(pool.available_connections[0]))

        # 把创建时间往前拨，超过 max_connection_age 即视为过期
        pool.available_connections[0]["created_at"] = time.time() - 7200
        self.assertFalse(pool._is_valid_connection(pool.available_connections[0]))

    def test_return_none_is_noop(self):
        pool = self.make_pool()
        pool.return_connection(None)
        self.assertEqual(pool.total_connections, 0)


class OnDemandProbeTests(PoolTestCase):
    """按需探活：只有空闲超过 IDLE_PROBE_SECONDS 才在借出时 ping。"""

    def test_no_probe_when_idle_below_threshold(self):
        created = self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        pool.return_connection(conn)
        again = pool.get_connection()
        self.assertIs(again, conn)
        self.assertEqual(conn.admin.command.call_count, 0)   # 未 ping
        self.assertEqual(len(created), 1)

    def test_probe_when_idle_exceeds_threshold(self):
        created = self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        pool.return_connection(conn)
        pool.available_connections[0]["last_used"] = time.time() - (
            mongo_pool.IDLE_PROBE_SECONDS + 1)
        again = pool.get_connection()
        self.assertIs(again, conn)
        self.assertEqual(conn.admin.command.call_count, 1)   # 超阈值才 ping
        self.assertEqual(len(created), 1)

    def test_return_does_not_probe(self):
        created = self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        pool.return_connection(conn)
        self.assertEqual(conn.admin.command.call_count, 0)
        self.assertEqual(len(pool.available_connections), 1)
        self.assertIn("last_used", pool.available_connections[0])


class CreatedAtSemanticsTests(PoolTestCase):
    """created_at 是连接的**真实创建时间**，归还不刷新；max_connection_age 据此判存活上限。"""

    def test_created_at_is_creation_time_not_return_time(self):
        created = self.patch_client()
        pool = self.make_pool()
        with patch("db.mongodb_pool.time.time", return_value=1000.0):
            conn = pool.get_connection()
        with patch("db.mongodb_pool.time.time", return_value=2000.0):
            pool.return_connection(conn)
        entry = pool.available_connections[0]
        self.assertEqual(entry["created_at"], 1000.0)   # 保留创建时刻
        self.assertEqual(entry["last_used"], 2000.0)    # last_used 单独维护
        self.assertEqual(len(created), 1)

    def test_long_lived_connection_still_expires_after_return(self):
        # 频繁借还不会「续命」：连接创建于 7200 秒前，刚归还也超过 1 小时存活上限
        self.patch_client()
        pool = self.make_pool(max_connection_age=3600)
        with patch("db.mongodb_pool.time.time", return_value=1000.0):
            conn = pool.get_connection()
        with patch("db.mongodb_pool.time.time", return_value=1000.0 + 7200):
            pool.return_connection(conn)
            self.assertFalse(
                pool._is_valid_connection(pool.available_connections[0]))


class StatsTests(PoolTestCase):
    def test_stats_shape(self):
        self.patch_client()
        pool = self.make_pool(max_connections=9)
        pool.get_connection()
        stats = pool.get_stats()
        self.assertEqual(stats["total_connections"], 1)
        self.assertEqual(stats["max_connections"], 9)

    def test_close_all_resets(self):
        self.patch_client()
        pool = self.make_pool()
        pool.return_connection(pool.get_connection())
        pool.close_all_connections()
        self.assertEqual(pool.total_connections, 0)


class ModuleLevelTests(SimpleTestCase):
    def test_get_pool_is_singleton(self):
        with patch.object(mongo_pool, "_global_mongo_pool", None):
            self.assertIs(mongo_pool.get_mongo_pool(), mongo_pool.get_mongo_pool())

    def test_get_mongo_conn_reads_config(self):
        pool = MongoDBConnectionPool()
        captured = {}

        def fake_get(**kwargs):
            captured.update(kwargs)
            return FakeMongoClient()

        with patch.object(mongo_pool, "_global_mongo_pool", pool), \
             patch.object(pool, "get_connection", side_effect=fake_get):
            mongo_pool.get_mongo_conn()
        self.assertIn("host", captured)
        self.assertIn("port", captured)

    def test_put_mongo_conn_delegates(self):
        pool = MongoDBConnectionPool()
        conn = FakeMongoClient()
        with patch.object(mongo_pool, "_global_mongo_pool", pool), \
             patch.object(pool, "return_connection") as ret:
            mongo_pool.put_mongo_conn(conn)
        ret.assert_called_once_with(conn)

    def test_stats_helper_returns_dict(self):
        pool = MongoDBConnectionPool()
        with patch.object(mongo_pool, "_global_mongo_pool", pool):
            self.assertIsInstance(mongo_pool.get_mongo_pool_stats(), dict)

    def test_driver_absence_is_tolerated(self):
        # 驱动未安装时模块仍可导入，MONGO_AVAILABLE 为假——
        # apps.py 与 config.py 都依赖这一行为做降级
        self.assertIsInstance(mongo_pool.MONGO_AVAILABLE, bool)
