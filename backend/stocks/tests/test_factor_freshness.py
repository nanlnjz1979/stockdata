"""复权因子的新鲜度与时效判断。

背景：``fq_factor`` 只存除权/分红事件点，``etf_fq_factor`` 会被单只补刷拉新，
两者都不能用 ``max(date)`` 回答「数据刷没刷新」。卡片改看 ``load_jobs`` 里最近
一次成功装载；调度侧也统一到同一口径，避免工作日空跑或误报过期。
"""

from datetime import date, datetime, time, timedelta
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase
from django.utils import timezone

from stocks.load_recency import last_completed_load
from stocks.models import LoadJob
from stocks.tasks import adjust_factor_update
from views import freshness_view


class _Conn:
    """所有 max(date) 查询都返回同一个日期。"""

    def __init__(self, latest):
        self.latest = latest

    def execute(self, sql, params=None):
        return [(self.latest,)]


class FactorFreshnessTests(SimpleTestCase):
    def setUp(self):
        freshness_view._reset_cache()

    def tearDown(self):
        freshness_view._reset_cache()

    def _collect(self, latest, loads):
        with patch('db.db_pool.get_conn', return_value=_Conn(latest)), \
             patch('db.db_pool.put_conn'), \
             patch('views.freshness_view.latest_trading_day',
                   return_value=date.today()), \
             patch('views.freshness_view._trading_day_lag', return_value=0), \
             patch('views.freshness_view._last_completed_loads',
                   return_value=loads):
            return freshness_view.collect_freshness(force=True)

    @staticmethod
    def _loads_ago(days, at=time(18, 12)):
        return datetime.combine(date.today() - timedelta(days=days), at)

    def test_factor_entries_use_last_successful_load(self):
        items = self._collect(
            date.today() - timedelta(days=4),
            {
                'fq_factor': self._loads_ago(2),
                'etf_fq_factor': self._loads_ago(3, time(19, 31)),
            },
        )

        stock = items['fq_factor']
        self.assertEqual(stock['last_refresh_at'],
                         f'{(date.today() - timedelta(days=2)).isoformat()} 18:12')
        self.assertEqual(stock['lag_days'], 2)
        self.assertEqual(stock['lag_unit'], 'calendar_day')
        self.assertEqual(stock['state'], 'ok')
        # 事件日期仍然保留，前端放在 tooltip 里
        self.assertEqual(stock['latest_event_date'],
                         (date.today() - timedelta(days=4)).isoformat())

        etf = items['etf_fq_factor']
        self.assertEqual(etf['lag_days'], 3)
        self.assertEqual(etf['state'], 'ok')

    def test_refresh_lag_drives_state(self):
        items = self._collect(
            date.today() - timedelta(days=30),
            {'fq_factor': self._loads_ago(20), 'etf_fq_factor': self._loads_ago(20)},
        )
        self.assertEqual(items['fq_factor']['state'], 'stale')
        self.assertEqual(items['etf_fq_factor']['state'], 'stale')

    def test_without_load_record_falls_back_to_event_date(self):
        items = self._collect(date.today() - timedelta(days=4), {})
        entry = items['fq_factor']
        self.assertNotIn('last_refresh_at', entry)
        self.assertEqual(entry['latest'], (date.today() - timedelta(days=4)).isoformat())
        self.assertEqual(entry['lag_days'], 4)


class LoadRecencyTests(TestCase):
    """load_recency 直接查 load_jobs，字段名/状态过滤写错时这里会先炸。"""

    def _job(self, job_id, status, ended_at):
        return LoadJob.objects.create(
            job_id=job_id, dataset_id='fq_factor', table_name='fq_factor',
            status=status, ended_at=ended_at,
        )

    def test_picks_latest_completed_load(self):
        older = timezone.now() - timedelta(days=8)
        newer = timezone.now() - timedelta(days=1)
        self._job('old', LoadJob.STATUS_COMPLETED, older)
        self._job('new', LoadJob.STATUS_COMPLETED, newer)
        self._job('failed', LoadJob.STATUS_FAILED, timezone.now())

        self.assertEqual(last_completed_load('fq_factor').date(), newer.date())

    def test_other_tables_do_not_leak(self):
        self._job('other', LoadJob.STATUS_COMPLETED, timezone.now())
        self.assertIsNone(last_completed_load('etf_fq_factor'))

    def test_batch_lookup_returns_one_entry_per_table(self):
        now = timezone.now()
        self._job('fq', LoadJob.STATUS_COMPLETED, now)
        LoadJob.objects.create(
            job_id='etf', dataset_id='etf_fq_factor', table_name='etf_fq_factor',
            status=LoadJob.STATUS_COMPLETED, ended_at=now - timedelta(days=2),
        )
        loads = freshness_view._last_completed_loads(
            {'fq_factor', 'etf_fq_factor'}
        )
        self.assertEqual(set(loads), {'fq_factor', 'etf_fq_factor'})
        self.assertEqual(loads['etf_fq_factor'].date(),
                         (now - timedelta(days=2)).date())


class StockFactorStalenessTests(SimpleTestCase):
    """股票因子过期与否看「上次成功装载」，不看 max(fq_factor)。"""

    def _stale(self, last):
        with patch.object(adjust_factor_update, 'last_completed_load',
                          return_value=last):
            return adjust_factor_update._factor_is_stale()

    def test_never_loaded_is_stale(self):
        self.assertTrue(self._stale(None))

    def test_within_one_week_is_fresh(self):
        self.assertFalse(self._stale(timezone.now() - timedelta(days=6)))

    def test_missed_one_saturday_is_stale(self):
        self.assertTrue(self._stale(timezone.now() - timedelta(days=8)))
