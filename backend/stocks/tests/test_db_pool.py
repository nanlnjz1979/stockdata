"""ClickHouse 连接池测试（db/db_pool.py）。

连接池是所有行情查询的必经之路，出错的后果是查询静默失败或连接泄漏。这里用
替身客户端覆盖：复用、失效剔除、上限与超时、过期清理、归还时的有效性检查，
以及 get_stats 的一致性。
"""

import time
from unittest.mock import patch

from django.test import SimpleTestCase

import db.db_pool as db_pool
from db.db_pool import DatabaseConnectionPool


class FakeClient:
    """ClickHouse 客户端替身。healthy=False 时 SELECT 1 抛错。"""

    def __init__(self, healthy=True):
        self.healthy = healthy
        self.disconnected = False
        self.executed = []

    def execute(self, sql, settings=None):
        self.executed.append(sql)
        if not self.healthy:
            raise RuntimeError("connection lost")
        return [(1,)]

    def disconnect(self):
        self.disconnected = True

    def close(self):
        self.disconnected = True


class PoolTestCase(SimpleTestCase):
    def make_pool(self, **kw):
        pool = DatabaseConnectionPool(**kw)
        self.addCleanup(pool.close_all_connections)
        return pool

    def patch_client(self, healthy=True):
        """让 _create_connection 返回替身，并记录创建的实例。"""
        created = []

        def factory(**kwargs):
            client = FakeClient(healthy=healthy)
            created.append(client)
            return client

        patcher = patch.object(DatabaseConnectionPool, "_create_connection",
                               side_effect=factory)
        patcher.start()
        self.addCleanup(patcher.stop)
        return created


class BasicAcquireTests(PoolTestCase):
    def test_creates_connection_when_pool_empty(self):
        created = self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        self.assertIs(conn, created[0])
        self.assertEqual(pool.total_connections, 1)

    def test_reuses_returned_connection(self):
        created = self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        pool.return_connection(conn)
        again = pool.get_connection()
        self.assertIs(again, conn)
        self.assertEqual(len(created), 1)          # 没有新建
        self.assertEqual(pool.total_connections, 1)

    def test_respects_max_connections(self):
        self.patch_client()
        pool = self.make_pool(max_connections=2, connection_timeout=0.3)
        pool.get_connection()
        pool.get_connection()
        with self.assertRaises(TimeoutError):
            pool.get_connection()


class ValidityTests(PoolTestCase):
    def test_unhealthy_connection_is_discarded_on_next_borrow(self):
        # 归还不再探活：失效连接会先入队，直到下一次借出（空闲超阈值触发探活）才被剔除
        created = self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        conn.healthy = False                       # 连接失效
        pool.return_connection(conn)
        # 归还时不探活，先入队
        self.assertEqual(len(pool.available_connections), 1)
        self.assertEqual(pool.total_connections, 1)

        # 强制下次借出触发探活：失效连接被剔除、计数回落，并补建新连接
        pool.available_connections[0]["last_used"] = time.time() - (
            db_pool.IDLE_PROBE_SECONDS + 1)
        new_conn = pool.get_connection()
        self.assertTrue(conn.disconnected)
        self.assertIsNot(new_conn, conn)
        self.assertEqual(len(created), 2)          # 旧连接剔除后补建了一个
        self.assertEqual(pool.total_connections, 1)

    def test_expired_connection_is_discarded_on_cleanup(self):
        self.patch_client()
        pool = self.make_pool(max_connection_age=0)  # 立即过期
        conn = pool.get_connection()
        pool.return_connection(conn)
        pool.last_cleanup_time = 0                   # 强制触发清理
        with patch.object(pool, "_cleanup_connections",
                          wraps=pool._cleanup_connections):
            pool._cleanup_connections()
        self.assertEqual(len(pool.available_connections), 0)

    def test_cleanup_discards_unhealthy_and_decrements(self):
        # 清理（force_probe）探活失败时剔除连接并减计数
        pool = self.make_pool()
        conn = FakeClient(healthy=False)
        pool.available_connections.append(
            {"conn": conn, "created_at": time.time(), "last_used": time.time()})
        pool.total_connections = 1
        pool.last_cleanup_time = 0
        pool._cleanup_connections()
        self.assertEqual(pool.total_connections, 0)
        self.assertEqual(pool.available_connections, [])
        self.assertTrue(conn.disconnected)

    def test_cleanup_is_throttled(self):
        self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        pool.return_connection(conn)
        pool.last_cleanup_time = time.time()         # 刚清理过
        pool._cleanup_connections()
        # 60 秒内不重复清理，可用连接保持
        self.assertEqual(len(pool.available_connections), 1)

    def test_return_none_is_noop(self):
        pool = self.make_pool()
        pool.return_connection(None)
        self.assertEqual(pool.total_connections, 0)


class OnDemandProbeTests(PoolTestCase):
    """按需探活：只有空闲超过 IDLE_PROBE_SECONDS 才在借出时探活。"""

    def test_no_probe_when_idle_below_threshold(self):
        created = self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        pool.return_connection(conn)
        # 距上次使用很短，借出时应直接复用、不探活
        again = pool.get_connection()
        self.assertIs(again, conn)
        self.assertEqual(conn.executed, [])          # 未执行 SELECT 1
        self.assertEqual(len(created), 1)

    def test_probe_when_idle_exceeds_threshold(self):
        created = self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        pool.return_connection(conn)
        pool.available_connections[0]["last_used"] = time.time() - (
            db_pool.IDLE_PROBE_SECONDS + 1)
        again = pool.get_connection()
        self.assertIs(again, conn)
        self.assertEqual(conn.executed, ["SELECT 1"])  # 超阈值才探活
        self.assertEqual(len(created), 1)

    def test_probe_uses_max_execution_time(self):
        # 借出时的探活必须带 max_execution_time，否则会卡住连接池锁
        captured = {}

        class Conn(FakeClient):
            def execute(self, sql, settings=None):
                captured["settings"] = settings
                return [(1,)]

        pool = self.make_pool()
        pool.available_connections.append({
            "conn": Conn(), "created_at": time.time(),
            "last_used": time.time() - (db_pool.IDLE_PROBE_SECONDS + 1)})
        pool.total_connections = 1
        pool.get_connection()
        self.assertEqual(captured["settings"], {"max_execution_time": 2})

    def test_return_does_not_probe(self):
        # 归还只记录 last_used 并入队，不再执行 SELECT 1
        created = self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        pool.return_connection(conn)
        self.assertEqual(conn.executed, [])
        self.assertEqual(len(pool.available_connections), 1)
        self.assertIn("last_used", pool.available_connections[0])


class ReturnTests(PoolTestCase):
    def test_valid_connection_is_returned_to_pool(self):
        self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        pool.return_connection(conn)
        self.assertEqual(len(pool.available_connections), 1)
        self.assertEqual(pool.total_connections, 1)

    def test_double_return_creates_duplicate_entries(self):
        """记录一个健壮性缺口：return_connection 不记录「已归还」。

        同一个连接被归还两次，会在 available_connections 里留下两个指向同一
        client 的条目。此后两个并发 get_connection() 会拿到同一个连接对象，
        ClickHouse 客户端并非线程安全，可能互相干扰。

        当前代码未触发此路径（各调用点均为「取一次、还一次」），但缺少防护。
        此测试固化现状，若将来加上去重逻辑，它会失败并提示更新。
        """
        self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        pool.return_connection(conn)
        pool.return_connection(conn)
        self.assertEqual(len(pool.available_connections), 2)

        # 印证后果：两次获取拿到同一个对象
        first = pool.get_connection()
        second = pool.get_connection()
        self.assertIs(first, second)


class CreatedAtSemanticsTests(PoolTestCase):
    """created_at 是连接的**真实创建时间**，归还不刷新；max_connection_age 据此判存活上限。"""

    def test_created_at_is_creation_time_not_return_time(self):
        created = self.patch_client()
        pool = self.make_pool()
        with patch("db.db_pool.time.time", return_value=1000.0):
            conn = pool.get_connection()
        with patch("db.db_pool.time.time", return_value=2000.0):
            pool.return_connection(conn)
        entry = pool.available_connections[0]
        self.assertEqual(entry["created_at"], 1000.0)   # 保留创建时刻
        self.assertEqual(entry["last_used"], 2000.0)    # last_used 单独维护
        self.assertEqual(len(created), 1)

    def test_long_lived_connection_still_expires_after_return(self):
        # 频繁借还不会「续命」：连接创建于 7200 秒前，刚归还也超过 1 小时存活上限
        self.patch_client()
        pool = self.make_pool(max_connection_age=3600)
        with patch("db.db_pool.time.time", return_value=1000.0):
            conn = pool.get_connection()
        with patch("db.db_pool.time.time", return_value=1000.0 + 7200):
            pool.return_connection(conn)
            self.assertFalse(
                pool._is_valid_connection(pool.available_connections[0]))


class StatsTests(PoolTestCase):
    def test_stats_reflect_state(self):
        self.patch_client()
        pool = self.make_pool(max_connections=7)
        pool.get_connection()
        stats = pool.get_stats()
        self.assertEqual(stats["total_connections"], 1)
        self.assertEqual(stats["available_connections"], 0)
        self.assertEqual(stats["max_connections"], 7)

    def test_close_all_resets_state(self):
        self.patch_client()
        pool = self.make_pool()
        conn = pool.get_connection()
        pool.return_connection(conn)
        pool.close_all_connections()
        self.assertEqual(pool.total_connections, 0)
        self.assertEqual(pool.available_connections, [])


class GlobalPoolTests(SimpleTestCase):
    def test_get_pool_is_singleton(self):
        with patch.object(db_pool, "_global_pool", None):
            first = db_pool.get_pool()
            second = db_pool.get_pool()
        self.assertIs(first, second)

    def test_get_conn_falls_back_to_config(self):
        # 不传参时应从配置读取 host/port 等
        pool = DatabaseConnectionPool()
        captured = {}

        def fake_get(**kwargs):
            captured.update(kwargs)
            return FakeClient()

        with patch.object(db_pool, "_global_pool", pool), \
             patch.object(pool, "get_connection", side_effect=fake_get):
            db_pool.get_conn()
        self.assertIn("host", captured)
        self.assertIn("port", captured)

    def test_get_conn_passes_explicit_kwargs(self):
        pool = DatabaseConnectionPool()
        captured = {}

        def fake_get(**kwargs):
            captured.update(kwargs)
            return FakeClient()

        with patch.object(db_pool, "_global_pool", pool), \
             patch.object(pool, "get_connection", side_effect=fake_get):
            db_pool.get_conn(host="h", port=1234)
        self.assertEqual(captured, {"host": "h", "port": 1234})
