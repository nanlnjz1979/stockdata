"""针对 2026-10-11 审计发现问题的回归测试。

覆盖：龙虎榜 SELECT 参数形式、调度器 once 不再无限重跑、连接池剔除失效连接
用 disconnect、DTB 自建连接归还与幂等守卫。
"""

import json
from datetime import datetime
from unittest.mock import patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory

from db.db_pool import DatabaseConnectionPool
from stocks import scheduler_light
from stocks.tasks.DTBInstTradingTracker import DTBInstTradingTrackerTask
from stocks.data import dragon_tiger


class DragonTigerQueryTests(SimpleTestCase):
    """龙虎榜 SELECT 必须用 dict 参数：传 list 会被 clickhouse-driver 当成 INSERT 数据。"""

    def _run(self, **kwargs):
        captured = {}

        class Conn:
            def execute(self, sql, params=None):
                captured['sql'] = sql
                captured['params'] = params
                return [('000001', 'X', 1, 2, 3, 4, 5, '5')]

        with patch.object(dragon_tiger, 'get_conn', return_value=Conn()), \
             patch.object(dragon_tiger, 'put_conn'):
            rows = dragon_tiger._query_dragon_tiger(**kwargs)
        return captured, rows

    def test_params_is_dict_with_named_placeholders(self):
        captured, rows = self._run(ingest_date='2026-10-11')
        self.assertIsInstance(captured['params'], dict)
        self.assertIn('%(ingest_date)s', captured['sql'])
        self.assertEqual(captured['params']['ingest_date'], '2026-10-11')
        self.assertEqual(rows, [['000001', 'X', 1, 2, 3, 4, 5, '5']])

    def test_query_type_filter_uses_named_placeholder(self):
        captured, _ = self._run(ingest_date='2026-10-11', query_type='5')
        self.assertIn('%(query_type)s', captured['sql'])
        self.assertEqual(captured['params']['query_type'], '5')


class DragonTigerViewParamTests(SimpleTestCase):
    """视图参数名：榜单类型以 query_type 承载，旧的 symbol 名仍兼容。"""

    def _get(self, params):
        captured = {}

        def fake_query(ingest_date, query_type):
            captured['ingest_date'] = ingest_date
            captured['query_type'] = query_type
            return []

        factory = APIRequestFactory()
        with patch.object(dragon_tiger, '_query_dragon_tiger', side_effect=fake_query):
            response = dragon_tiger.DragonTigerView.as_view()(
                factory.get('/api/stocks/data/dragon_tiger', params)
            )
        return response, captured

    def test_query_type_param_is_used(self):
        response, captured = self._get({'date': '2026-10-11', 'query_type': '5'})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(captured['query_type'], '5')

    def test_legacy_symbol_param_still_accepted(self):
        response, captured = self._get({'date': '2026-10-11', 'symbol': '5'})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(captured['query_type'], '5')

    def test_query_type_takes_precedence_over_symbol(self):
        _, captured = self._get({'query_type': '5', 'symbol': '9'})
        self.assertEqual(captured['query_type'], '5')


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


class DTBConnectionTests(SimpleTestCase):
    """run() 自建连接必须在 finally 归还；last_update_date 兼容带时间的字符串。"""

    def _task(self, params):
        task = DTBInstTradingTrackerTask.__new__(DTBInstTradingTrackerTask)
        task.params_str = json.dumps(params)
        return task

    def test_self_acquired_conn_is_returned(self):
        fake_conn = object()
        task = self._task({'last_update_date': None})
        with patch('stocks.tasks.DTBInstTradingTracker.get_conn', return_value=fake_conn), \
             patch('stocks.tasks.DTBInstTradingTracker.put_conn') as put, \
             patch('stocks.tasks.DTBInstTradingTracker._aggregate_lhb', return_value=[]):
            result = task.run()
        self.assertTrue(result)
        put.assert_called_once_with(fake_conn)

    def test_guard_triggers_for_datetime_string(self):
        today = datetime.now().date().isoformat()
        task = self._task({'last_update_date': f'{today} 16:30:05'})
        with patch('stocks.tasks.DTBInstTradingTracker.get_conn', return_value=object()), \
             patch('stocks.tasks.DTBInstTradingTracker.put_conn'), \
             patch('stocks.tasks.DTBInstTradingTracker._aggregate_lhb') as agg:
            result = task.run()
        self.assertTrue(result)
        agg.assert_not_called()  # 当日已跑过，不应再抓取
