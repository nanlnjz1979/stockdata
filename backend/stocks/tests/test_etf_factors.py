"""ETF 复权因子：换算、刷新流程（写 CSV + 装载）、定时入口。"""

import os
import tempfile
from datetime import date, datetime
from unittest.mock import patch

from django.conf import settings
from django.test import SimpleTestCase

from stocks.tasks import etf_factors


class _Saturday(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 10, 24, 19, 30)


class _Wednesday(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 10, 21, 19, 30)


class ComputeFactorRowsTests(SimpleTestCase):
    def test_factor_math(self):
        rows = etf_factors.compute_factor_rows(
            {date(2026, 1, 5): 10.0},
            {date(2026, 1, 5): 8.0},
            {date(2026, 1, 5): 20.0},
        )
        self.assertEqual(rows, [(date(2026, 1, 5), 1.25, 2.0)])

    def test_missing_or_invalid_prices_are_skipped(self):
        rows = etf_factors.compute_factor_rows(
            {date(2026, 1, 5): 10.0, date(2026, 1, 6): 0.0},
            {date(2026, 1, 5): 0.0, date(2026, 1, 6): 9.0},
            {date(2026, 1, 5): 20.0, date(2026, 1, 6): 19.0},
        )
        self.assertEqual(rows, [])

    def test_date_not_in_adjusted_series_is_skipped(self):
        rows = etf_factors.compute_factor_rows(
            {date(2026, 1, 5): 10.0, date(2026, 1, 6): 11.0},
            {date(2026, 1, 5): 10.0},
            {date(2026, 1, 5): 10.0},
        )
        self.assertEqual(len(rows), 1)


class RefreshFactorsTests(SimpleTestCase):
    def setUp(self):
        etf_factors._state.update(running=False, done=0, total=0, rows=0, failed=0)

    def test_refresh_writes_csv_and_triggers_load(self):
        captured = {}
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(etf_factors, 'get_conn', return_value=object()), \
             patch.object(etf_factors, 'put_conn'), \
             patch.object(etf_factors, '_etf_codes', return_value=['510300']), \
             patch.object(etf_factors, '_raw_closes',
                          return_value={date(2026, 1, 5): 10.0}), \
             patch.object(etf_factors, '_fetch_adjusted',
                          side_effect=[{date(2026, 1, 5): 8.0},
                                       {date(2026, 1, 5): 20.0}]), \
             patch('views.restore_backup.run_load_pipeline_sync',
                   return_value={'status': 'completed', 'job_id': 'j1'}) as load:
            result = etf_factors.refresh_factors()
            self.assertTrue(result['started'])
            self.assertEqual(result['rows'], 1)
            # 同步装载要被触发，且走快照型同目录模式
            load.assert_called_once_with('data/etf_factors', 'data/etf_factors', 'etf_fq_factor')
            # 因子落 CSV 快照，供恢复/重装（目录随 with 退出被清理，断言要放在里面）
            path = os.path.join(root, 'data', 'etf_factors', '510300.csv')
            with open(path, encoding='utf-8') as f:
                captured['lines'] = f.read().splitlines()

        self.assertEqual(captured['lines'][0], 'code,date,qfq,hfq')
        self.assertEqual(captured['lines'][1], '510300,2026-01-05,1.25,2.0')

    def test_refresh_without_etf_data_raises(self):
        with patch.object(etf_factors, 'get_conn', return_value=object()), \
             patch.object(etf_factors, 'put_conn'), \
             patch.object(etf_factors, '_etf_codes', return_value=[]):
            with self.assertRaises(RuntimeError):
                etf_factors.refresh_factors()

    def test_load_failure_does_not_fail_refresh(self):
        # 装载失败不能让刷新结果变成异常：CSV 已保留，可稍后重新装载
        captured = {}
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(etf_factors, 'get_conn', return_value=object()), \
             patch.object(etf_factors, 'put_conn'), \
             patch.object(etf_factors, '_etf_codes', return_value=['510300']), \
             patch.object(etf_factors, '_raw_closes',
                          return_value={date(2026, 1, 5): 10.0}), \
             patch.object(etf_factors, '_fetch_adjusted',
                          side_effect=[{date(2026, 1, 5): 8.0},
                                       {date(2026, 1, 5): 20.0}]), \
             patch('views.restore_backup.run_load_pipeline_sync',
                   return_value={'status': 'failed', 'error': '连接被拒绝'}):
            result = etf_factors.refresh_factors()
            self.assertTrue(result['started'])
            self.assertEqual(result['rows'], 1)
            path = os.path.join(root, 'data', 'etf_factors', '510300.csv')
            captured['exists'] = os.path.exists(path)

        self.assertTrue(captured['exists'])


class WriteFactorsCsvTests(SimpleTestCase):
    """快照 CSV 写入：整份覆盖、按日期排序、原子替换。"""

    def test_overwrites_and_sorts_by_date(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            first = [(date(2026, 1, 6), 1.1, 2.1), (date(2026, 1, 5), 1.0, 2.0)]
            self.assertEqual(etf_factors.write_factors_csv('510300', first), 2)
            # 第二次整份覆盖：只剩 1-8 一天
            second = [(date(2026, 1, 8), 1.3, 2.3)]
            self.assertEqual(etf_factors.write_factors_csv('510300', second), 1)

            path = os.path.join(root, 'data', 'etf_factors', '510300.csv')
            with open(path, encoding='utf-8') as f:
                lines = f.read().splitlines()
            self.assertEqual(len(lines), 2)
            self.assertEqual(lines[1], '510300,2026-01-08,1.3,2.3')

    def test_empty_rows_write_nothing(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            self.assertEqual(etf_factors.write_factors_csv('510300', []), 0)
            self.assertFalse(os.path.exists(
                os.path.join(root, 'data', 'etf_factors', '510300.csv')))


class EtfFactorJobTests(SimpleTestCase):
    def test_skips_on_weekday_when_fresh(self):
        with patch.object(etf_factors, 'datetime', _Wednesday), \
             patch.object(etf_factors, '_factors_missing', return_value=False), \
             patch.object(etf_factors, 'refresh_factors') as refresh:
            outcome = etf_factors.etf_factor_sync_job()
        self.assertIn('skipped', outcome)
        refresh.assert_not_called()

    def test_runs_on_weekday_when_missing(self):
        with patch.object(etf_factors, 'datetime', _Wednesday), \
             patch.object(etf_factors, '_factors_missing', return_value=True), \
             patch.object(etf_factors, 'refresh_factors',
                          return_value={'started': True, 'codes': 1, 'rows': 5, 'failed': 0}):
            outcome = etf_factors.etf_factor_sync_job()
        self.assertIn('done', outcome)

    def test_runs_on_saturday(self):
        with patch.object(etf_factors, 'datetime', _Saturday), \
             patch.object(etf_factors, '_factors_missing', return_value=False), \
             patch.object(etf_factors, 'refresh_factors',
                          return_value={'started': True, 'codes': 2, 'rows': 8, 'failed': 0}):
            outcome = etf_factors.etf_factor_sync_job()
        self.assertIn('2 只', outcome)

    def test_failure_is_reported(self):
        with patch.object(etf_factors, 'datetime', _Saturday), \
             patch.object(etf_factors, '_factors_missing', return_value=False), \
             patch.object(etf_factors, 'refresh_factors',
                          return_value={'started': True, 'codes': 2, 'rows': 0, 'failed': 1}):
            self.assertIn('failed', etf_factors.etf_factor_sync_job())


class EtfAdjustmentWiringTests(SimpleTestCase):
    """Manifest 与视图必须真的接上因子表。"""

    def test_manifest_points_to_adjustment_views(self):
        from stocks.dataset_auto_publish import ETF_TABLES

        self.assertEqual(ETF_TABLES, {
            'none': 'etf_daily_v',
            'qfq': 'etf_daily_qfq_v',
            'hfq': 'etf_daily_hfq_v',
        })

    def test_view_sql_joins_factor_table(self):
        from pathlib import Path
        from django.conf import settings

        sql_dir = Path(settings.BASE_DIR) / 'db' / 'sql'
        qfq = (sql_dir / 'etf_daily_qfq_v.sql').read_text(encoding='utf-8')
        hfq = (sql_dir / 'etf_daily_hfq_v.sql').read_text(encoding='utf-8')
        self.assertIn('ASOF INNER JOIN default.etf_fq_factor', qfq)
        self.assertIn('s.close / f.qfq', qfq)
        self.assertIn('ASOF INNER JOIN default.etf_fq_factor', hfq)
        self.assertIn('s.close * f.hfq', hfq)
