"""针对 2026-10-11 审计发现问题的回归测试。

覆盖：调度器 once 不再无限重跑、连接池剔除失效连接用 disconnect。

原先还覆盖龙虎榜的 SELECT 参数形式与 DTB 任务的自建连接归还；龙虎榜功能已于
2026-10-20 整体下线，相关用例随之删除。
"""

from django.test import SimpleTestCase

from db.db_pool import DatabaseConnectionPool
from stocks import scheduler_light


class SchedulerOnceTests(SimpleTestCase):
    """once 类型：没有下次运行时间，避免每 10 分钟无限重跑。"""

    def test_compute_next_run_once_is_none(self):
        self.assertIsNone(scheduler_light._compute_next_run('once'))

    def test_unknown_type_still_raises(self):
        with self.assertRaises(ValueError):
            scheduler_light._compute_next_run('weekly')


class DbPoolDisconnectTests(SimpleTestCase):
    """剔除失效连接必须用 disconnect()（Client 没有 close()），且计数要减。"""

    def test_invalid_connection_evicted_with_disconnect(self):
        pool = DatabaseConnectionPool(max_connections=1)
        calls = []

        class FakeClient:
            # 故意不提供 close()，只提供 disconnect()（与 clickhouse_driver.Client 一致）
            def disconnect(self):
                calls.append('disconnect')

        pool.available_connections = [{'conn': FakeClient(), 'created_at': 0.0}]
        pool.total_connections = 1
        pool._is_valid_connection = lambda info, force_probe=False: False  # 强制走剔除分支
        new_conn = object()
        pool._create_connection = lambda **kw: new_conn

        conn = pool.get_connection()

        self.assertIs(conn, new_conn)
        # 用 disconnect()（不是 close()）剔除失效连接；旧代码调 close() 会被吞掉、calls 为空
        self.assertEqual(calls, ['disconnect'])
