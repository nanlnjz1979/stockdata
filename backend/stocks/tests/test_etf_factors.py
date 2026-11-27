"""ETF 复权因子：换算、刷新流程（写 CSV + 装载）、定时入口。"""

import os
import tempfile
from datetime import date, datetime
from unittest.mock import Mock, patch

from django.conf import settings
from django.test import SimpleTestCase

from stocks.tasks import etf_factors


SENTINEL_EVENT = {
    'date': date(1900, 1, 1),
    's': 1.0,
    'u': 0.0,
}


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


class SinaFactorTests(SimpleTestCase):
    def test_parses_json_with_trailing_signature_comment(self):
        text = (
            'var _510500_qfq = {"total":2,"data":['
            '{"d":"2022-08-29","f":"1","s":"1.0000","u":"0.3890"},'
            '{"d":"1900-01-01","f":"1","s":"1.0000","u":"0.0000"}]};'
            '// SIGNATURE'
        )

        events = etf_factors._parse_sina_events(text)

        self.assertEqual([event['date'] for event in events], [
            date(1900, 1, 1), date(2022, 8, 29),
        ])
        self.assertEqual(events[-1]['s'], 1.0)
        self.assertEqual(events[-1]['u'], 0.389)

    def test_filters_registration_day_pseudo_event_but_keeps_real_event(self):
        events = [
            SENTINEL_EVENT,
            {'date': date(2022, 8, 26), 's': 1.0, 'u': 0.0},
            {'date': date(2022, 8, 29), 's': 1.0, 'u': 0.389},
        ]

        filtered = etf_factors._filter_sina_events(events)

        self.assertEqual([event['date'] for event in filtered], [
            date(1900, 1, 1), date(2022, 8, 29),
        ])

    def test_qfq_uses_sina_scale_and_offset_formula(self):
        raw = {date(2022, 8, 29): 6.3}
        events = [
            SENTINEL_EVENT,
            {'date': date(2022, 8, 29), 's': 1.0, 'u': 0.389},
        ]

        factors = etf_factors._sina_factor_series(raw, events, 'qfq')

        self.assertAlmostEqual(factors[date(2022, 8, 29)], 6.3 / (6.3 - 0.389))

    def test_existing_factor_is_preserved_and_tail_is_anchored(self):
        day1 = date(2022, 8, 26)
        day2 = date(2022, 8, 29)
        raw = {day1: 7.22, day2: 6.3}
        existing = {day1: (1.220625528317836, 0.2803324099722992)}
        qfq_events = [
            SENTINEL_EVENT,
            {'date': day2, 's': 1.0, 'u': 0.389},
        ]
        hfq_events = [
            SENTINEL_EVENT,
            {'date': day2, 's': 0.3210812570337, 'u': 0.0},
        ]

        rows = etf_factors.build_factor_rows(raw, existing, qfq_events, hfq_events)

        self.assertEqual(rows[0], (day1, *existing[day1]))
        qfq_candidate = etf_factors._sina_factor_series(raw, qfq_events, 'qfq')
        hfq_candidate = etf_factors._sina_factor_series(raw, hfq_events, 'hfq')
        qfq_scale = existing[day1][0] / qfq_candidate[day1]
        hfq_scale = existing[day1][1] / hfq_candidate[day1]
        self.assertAlmostEqual(rows[1][1], qfq_candidate[day2] * qfq_scale)
        self.assertAlmostEqual(rows[1][2], hfq_candidate[day2] * hfq_scale)

    def test_code_without_existing_factor_gets_complete_series(self):
        day = date(2026, 10, 23)
        raw = {day: 1.0}

        rows = etf_factors.build_factor_rows(
            raw, {}, [SENTINEL_EVENT], [SENTINEL_EVENT],
        )

        self.assertEqual(rows, [(day, 1.0, 1.0)])


class RefreshFactorsTests(SimpleTestCase):
    def setUp(self):
        etf_factors._state.update(running=False, done=0, total=0, rows=0, failed=0)
        etf_factors._reset_fetch_circuit()

    def test_refresh_writes_csv_and_triggers_load(self):
        captured = {}
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(etf_factors, 'get_conn', return_value=object()), \
             patch.object(etf_factors, 'put_conn'), \
             patch.object(etf_factors, '_etf_codes', return_value=['510300']), \
             patch.object(etf_factors, '_raw_closes',
                          return_value={date(2026, 1, 5): 10.0}), \
             patch.object(etf_factors, '_existing_factors', return_value={}), \
             patch.object(etf_factors, '_fetch_sina_events',
                          side_effect=[[SENTINEL_EVENT], [SENTINEL_EVENT]]), \
             patch.object(etf_factors, '_fetch_adjusted') as eastmoney, \
             patch('views.restore_backup.run_load_pipeline_sync',
                   return_value={'status': 'completed', 'job_id': 'j1'}) as load:
            result = etf_factors.refresh_factors()
            self.assertTrue(result['started'])
            self.assertEqual(result['rows'], 1)
            eastmoney.assert_not_called()
            # 同步装载要被触发，且走快照型同目录模式
            load.assert_called_once_with('data/etf_factors', 'data/etf_factors', 'etf_fq_factor')
            # 因子落 CSV 快照，供恢复/重装（目录随 with 退出被清理，断言要放在里面）
            path = os.path.join(root, 'data', 'etf_factors', '510300.csv')
            with open(path, encoding='utf-8') as f:
                captured['lines'] = f.read().splitlines()

        self.assertEqual(captured['lines'][0], 'code,date,qfq,hfq')
        self.assertEqual(captured['lines'][1], '510300,2026-01-05,1.0,1.0')

    def test_empty_sina_events_are_success_and_do_not_use_eastmoney(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(etf_factors, 'get_conn', return_value=object()), \
             patch.object(etf_factors, 'put_conn'), \
             patch.object(etf_factors, '_etf_codes', return_value=['510300']), \
             patch.object(etf_factors, '_raw_closes',
                          return_value={date(2026, 1, 5): 10.0}), \
             patch.object(etf_factors, '_existing_factors', return_value={}), \
             patch.object(etf_factors, '_fetch_sina_events', side_effect=[[], []]), \
             patch.object(etf_factors, '_fetch_adjusted') as eastmoney, \
             patch('views.restore_backup.run_load_pipeline_sync',
                   return_value={'status': 'completed', 'job_id': 'j1'}):
            result = etf_factors.refresh_factors()

        self.assertEqual(result['rows'], 1)
        eastmoney.assert_not_called()

    def test_refresh_reports_failed_load_instead_of_claiming_loaded_data(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(etf_factors, 'get_conn', return_value=object()), \
             patch.object(etf_factors, 'put_conn'), \
             patch.object(etf_factors, '_etf_codes', return_value=['510300']), \
             patch.object(etf_factors, '_raw_closes',
                          return_value={date(2026, 1, 5): 10.0}), \
             patch.object(etf_factors, '_existing_factors', return_value={}), \
             patch.object(etf_factors, '_fetch_sina_events',
                          side_effect=[[SENTINEL_EVENT], [SENTINEL_EVENT]]), \
             patch('views.restore_backup.run_load_pipeline_sync',
                   return_value={'status': 'failed', 'job_id': 'j2',
                                 'error': 'Connection refused'}):
            result = etf_factors.refresh_factors()

        self.assertEqual(result['rows'], 1)
        self.assertEqual(result['load_status'], 'failed')
        self.assertFalse(result['loaded'])
        self.assertEqual(result['load_error'], 'Connection refused')

    def test_sina_failure_falls_back_to_eastmoney(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(etf_factors, 'get_conn', return_value=object()), \
             patch.object(etf_factors, 'put_conn'), \
             patch.object(etf_factors, '_etf_codes', return_value=['510300']), \
             patch.object(etf_factors, '_raw_closes',
                          return_value={date(2026, 1, 5): 10.0}), \
             patch.object(etf_factors, '_fetch_sina_events',
                          side_effect=[None, [SENTINEL_EVENT]]), \
             patch.object(etf_factors, '_fetch_adjusted',
                          side_effect=[{date(2026, 1, 5): 8.0},
                                       {date(2026, 1, 5): 20.0}]) as eastmoney, \
             patch('views.restore_backup.run_load_pipeline_sync',
                   return_value={'status': 'completed', 'job_id': 'j1'}):
            result = etf_factors.refresh_factors()

        self.assertEqual(result['rows'], 1)
        self.assertEqual(eastmoney.call_count, 2)

    def test_code_without_valid_factor_is_reported_as_failure(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch.object(etf_factors, 'get_conn', return_value=object()), \
             patch.object(etf_factors, 'put_conn'), \
             patch.object(etf_factors, '_etf_codes', return_value=['158078']), \
             patch.object(etf_factors, '_raw_closes',
                          return_value={date(2026, 10, 28): 0.995}), \
             patch.object(etf_factors, '_fetch_sina_events',
                          side_effect=[None, None]), \
             patch.object(etf_factors, '_fetch_adjusted', return_value={}), \
             patch.object(etf_factors, '_trigger_factors_load') as load:
            result = etf_factors.refresh_factors()

        self.assertEqual(result['failed'], 1)
        self.assertEqual(result['failed_codes'], ['158078'])
        load.assert_not_called()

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
             patch.object(etf_factors, '_existing_factors', return_value={}), \
             patch.object(etf_factors, '_fetch_sina_events',
                          side_effect=[[SENTINEL_EVENT], [SENTINEL_EVENT]]), \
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


class FactorCoverageTests(SimpleTestCase):
    def test_missing_factor_codes_finds_codes_absent_from_factor_table(self):
        """判定「完全没有因子」的 ETF，不能按日期做反连接。

        etf_fq_factor 存的是**因子变化点**（实测 2016-11-04 起 2425 个日期），
        不是每日一行。按 ``r.date = f.date`` 反连接会让绝大多数正常 ETF 也被判成
        缺因子（实测 1717/1717 只全中），工作日就会触发全量因子重抓，
        同时把真正缺因子的新 ETF 淹没在里面。
        """
        conn = Mock()
        conn.execute.return_value = [("158065",), ("158079",)]

        codes = etf_factors._missing_factor_codes(conn)

        self.assertEqual(codes, ["158065", "158079"])
        sql = conn.execute.call_args.args[0]
        # 只按代码反连接，不带日期条件
        self.assertIn("FROM default.etf_daily AS r FINAL", sql)
        self.assertIn("LEFT ANTI JOIN default.etf_fq_factor AS f FINAL", sql)
        self.assertIn("r.code = f.code", sql)
        self.assertNotIn("r.date = f.date", sql)
        self.assertNotIn("max(date) FROM default.etf_daily", sql)

    def test_health_detects_new_code_even_when_global_factor_date_is_fresh(self):
        conn = Mock()
        conn.execute.side_effect = [
            [("158078",)],
            [],
            [(1000, date(2026, 10, 28), date(2026, 10, 27))],
        ]
        with patch.object(etf_factors, "get_conn", return_value=conn),              patch.object(etf_factors, "put_conn"):
            missing, codes = etf_factors._factor_health()

        self.assertTrue(missing)
        self.assertEqual(codes, ["158078"])

    def test_health_includes_codes_whose_factor_coverage_lags(self):
        """全表 max(date) 被单只补刷拉新时，仍要发现其余落后的代码。"""
        conn = Mock()
        conn.execute.side_effect = [
            [],
            [("510300",), ("159915",)],
            [(1000, date(2026, 11, 20), date(2026, 11, 17))],
        ]
        with patch.object(etf_factors, "get_conn", return_value=conn), \
             patch.object(etf_factors, "put_conn"):
            missing, codes = etf_factors._factor_health()

        self.assertTrue(missing)
        self.assertEqual(codes, ["159915", "510300"])
        lagging_sql = conn.execute.call_args_list[1].args[0]
        self.assertIn("dateDiff('day'", lagging_sql)
        self.assertIn("GROUP BY code", lagging_sql)

    def test_health_is_clean_when_all_codes_cover_the_latest_day(self):
        conn = Mock()
        conn.execute.side_effect = [
            [],
            [],
            [(1000, date(2026, 11, 20), date(2026, 11, 20))],
        ]
        with patch.object(etf_factors, "get_conn", return_value=conn), \
             patch.object(etf_factors, "put_conn"):
            self.assertEqual(etf_factors._factor_health(), (False, []))

    def test_empty_factor_table_requests_full_refresh(self):
        conn = Mock()
        conn.execute.side_effect = [
            [],
            [],
            [(0, date(2026, 11, 20), None)],
        ]
        with patch.object(etf_factors, "get_conn", return_value=conn), \
             patch.object(etf_factors, "put_conn"):
            self.assertEqual(etf_factors._factor_health(), (True, []))

    def test_weekday_job_refreshes_only_missing_codes(self):
        with patch.object(etf_factors, "datetime", _Wednesday),              patch.object(etf_factors, "_factor_health",
                          return_value=(True, ["158078"])),              patch.object(etf_factors, "refresh_factors",
                          return_value={"started": True, "codes": 1, "rows": 1, "failed": 0}) as refresh:
            outcome = etf_factors.etf_factor_sync_job()

        refresh.assert_called_once_with(codes=["158078"])
        self.assertIn("1 只", outcome)


class EtfFactorJobTests(SimpleTestCase):
    def test_skips_on_weekday_when_fresh(self):
        with patch.object(etf_factors, 'datetime', _Wednesday), \
             patch.object(etf_factors, '_factor_health', return_value=(False, [])), \
             patch.object(etf_factors, 'refresh_factors') as refresh:
            outcome = etf_factors.etf_factor_sync_job()
        self.assertIn('skipped', outcome)
        refresh.assert_not_called()

    def test_runs_on_weekday_when_missing(self):
        with patch.object(etf_factors, 'datetime', _Wednesday), \
             patch.object(etf_factors, '_factor_health', return_value=(True, [])), \
             patch.object(etf_factors, 'refresh_factors',
                          return_value={'started': True, 'codes': 1, 'rows': 5, 'failed': 0}) as refresh:
            outcome = etf_factors.etf_factor_sync_job()
        self.assertIn('done', outcome)
        refresh.assert_called_once_with(codes=None)

    def test_runs_on_saturday(self):
        with patch.object(etf_factors, 'datetime', _Saturday), \
             patch.object(etf_factors, 'refresh_factors',
                          return_value={'started': True, 'codes': 2, 'rows': 8, 'failed': 0}) as refresh:
            outcome = etf_factors.etf_factor_sync_job()
        self.assertIn('2 只', outcome)
        refresh.assert_called_once_with(codes=None)

    def test_failure_is_reported(self):
        with patch.object(etf_factors, 'datetime', _Saturday), \
             patch.object(etf_factors, 'refresh_factors',
                          return_value={'started': True, 'codes': 2, 'rows': 0, 'failed': 1}):
            self.assertIn('failed', etf_factors.etf_factor_sync_job())

    def test_failed_load_is_reported_even_when_csv_generation_succeeded(self):
        with patch.object(etf_factors, 'datetime', _Saturday), \
             patch.object(etf_factors, 'refresh_factors',
                          return_value={'started': True, 'codes': 2, 'rows': 8,
                                        'failed': 0, 'load_status': 'failed',
                                        'loaded': False, 'load_error': 'Connection refused'}):
            outcome = etf_factors.etf_factor_sync_job()

        self.assertIn('failed', outcome)
        self.assertIn('装载', outcome)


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
        self.assertIn('FROM default.etf_daily AS s FINAL', qfq)
        self.assertIn('FROM default.etf_daily AS s FINAL', hfq)
        self.assertIn('ASOF INNER JOIN default.etf_fq_factor', qfq)
        self.assertIn('s.close / f.qfq', qfq)
        self.assertIn('ASOF INNER JOIN default.etf_fq_factor', hfq)
        self.assertIn('s.close * f.hfq', hfq)
