"""ETF 采集：字段映射、成交量口径、增量起点与任务返回值。"""

import json
import sys
from datetime import date, timedelta
from types import ModuleType
from unittest.mock import patch

from django.test import SimpleTestCase

from stocks.tasks import etf_update


class MappingTests(SimpleTestCase):
    def test_market_inference(self):
        self.assertEqual(etf_update._infer_market('510300'), 'SH')
        self.assertEqual(etf_update._infer_market('588000'), 'SH')
        self.assertEqual(etf_update._infer_market('159915'), 'SZ')
        self.assertEqual(etf_update._infer_market('161725'), 'SZ')

    def test_fetch_daily_maps_columns_and_scales_volume(self):
        # 东财兜底源：成交量「手」×100，列序 10 列（无 change/turnover）
        ak = ModuleType('akshare')

        class Frame:
            empty = False

            def iterrows(self):
                return iter([(0, {
                    '日期': '2026-10-19', '开盘': '3.9', '收盘': '4.0', '最高': '4.1',
                    '最低': '3.8', '成交量': '1234', '成交额': '5000000',
                    '振幅': '1.2', '涨跌幅': '0.5',
                })])

        calls = {}

        def fund_etf_hist_em(**kwargs):
            calls.update(kwargs)
            return Frame()

        ak.fund_etf_hist_em = fund_etf_hist_em
        with patch.dict(sys.modules, {'akshare': ak}):
            rows = etf_update.fetch_etf_daily('510300', date(2026, 10, 1), date(2026, 10, 19))

        self.assertEqual(calls, {
            'symbol': '510300', 'period': 'daily',
            'start_date': '20261001', 'end_date': '20261019', 'adjust': '',
        })
        self.assertEqual(len(rows), 1)
        # 列序：code, date, open, close, high, low, volume, amount, amplitude,
        #       pct_change（change/turnover 已于 2026-10-24 移除）
        self.assertEqual(len(rows[0]), len(etf_update.DAILY_COLUMNS))
        self.assertEqual(rows[0][0], '510300')
        self.assertEqual(rows[0][1], date(2026, 10, 19))
        self.assertEqual(rows[0][2], 3.9)
        self.assertEqual(rows[0][3], 4.0)
        # 东财成交量单位是「手」，×100 换成「份」与 stock_daily 对齐
        self.assertEqual(rows[0][6], 123400)

    def test_fetch_daily_returns_empty_frame_as_no_rows(self):
        ak = ModuleType('akshare')

        class Frame:
            empty = True

        ak.fund_etf_hist_em = lambda **kwargs: Frame()
        with patch.dict(sys.modules, {'akshare': ak}):
            self.assertEqual(etf_update.fetch_etf_daily('510300', date(2026, 1, 1), date(2026, 1, 2)), [])

    def test_sina_symbol_prefixes_market(self):
        self.assertEqual(etf_update._etf_sina_symbol('510300'), 'sh510300')
        self.assertEqual(etf_update._etf_sina_symbol('588000'), 'sh588000')
        self.assertEqual(etf_update._etf_sina_symbol('159915'), 'sz159915')
        self.assertIsNone(etf_update._etf_sina_symbol('abc123'))
        self.assertIsNone(etf_update._etf_sina_symbol(''))

    def test_sina_primary_maps_and_filters_range(self):
        # 新浪是主源：一次返回全部历史，两行旧数据 + 两行区间内，只保留区间内的
        ak = ModuleType('akshare')

        class Frame:
            empty = False

            def iterrows(self):
                return iter([
                    (0, {'date': '2026-09-30', 'open': '9.0', 'close': '10.0',
                         'high': '10.5', 'low': '8.8', 'volume': '1000000',
                         'amount': '9800000', 'postVol': '100', 'postAmt': '990'}),
                    (1, {'date': '2026-10-19', 'open': '3.9', 'close': '4.0',
                         'high': '4.1', 'low': '3.8', 'volume': '123456',
                         'amount': '5000000', 'postVol': '0', 'postAmt': '0'}),
                    (2, {'date': '2026-10-20', 'open': '4.0', 'close': '4.2',
                         'high': '4.3', 'low': '3.95', 'volume': '223456',
                         'amount': '9000000', 'postVol': '0', 'postAmt': '0'}),
                ])

        ak.fund_etf_hist_sina = lambda symbol: Frame()
        with patch.dict(sys.modules, {'akshare': ak}):
            rows = etf_update.fetch_etf_daily_sina('510300', date(2026, 10, 19), date(2026, 10, 20))

        self.assertEqual(len(rows), 2)
        first, second = rows
        # 列序同 DAILY_COLUMNS（10 列）；volume 已是「份」，不再 ×100
        self.assertEqual(len(first), len(etf_update.DAILY_COLUMNS))
        self.assertEqual(first[0], '510300')
        self.assertEqual(first[1], date(2026, 10, 19))
        self.assertEqual(first[6], 123456)
        self.assertEqual(first[7], 5000000.0)
        # 区间外的 09-30 不入库，但它的收盘价 10.0 作为 10-19 的前收盘
        # 参与涨跌计算：(4.0-10.0)/10.0*100 = -60
        self.assertAlmostEqual(first[9], -60.0, places=2)
        self.assertAlmostEqual(first[8], (4.1-3.8)/10.0*100, places=2)
        # 第二天以前一天真实收盘 4.0 为基准
        self.assertEqual(second[3], 4.2)
        self.assertAlmostEqual(second[9], 5.0, places=2)   # (4.2-4.0)/4.0*100
        self.assertAlmostEqual(second[8], 8.75, places=2)  # (4.3-3.95)/4.0*100

    def test_fetch_with_retry_uses_sina_first_and_em_fallback(self):
        # 主源新浪失败满 3 次才转东财兜底
        ak = ModuleType('akshare')
        sina_calls = []

        def fund_etf_hist_sina(symbol):
            sina_calls.append(symbol)
            raise ConnectionError('Remote end closed connection without response')

        em_rows = [('510300', date(2026, 10, 19), 3.9, 4.0, 4.1, 3.8,
                    123400, 5000000.0, 1.2, 0.5)]

        def fund_etf_hist_em(**kwargs):
            assert kwargs['symbol'] == '510300'
            class Frame:
                empty = False
                def iterrows(self):
                    return iter([(0, {
                        '日期': '2026-10-19', '开盘': '3.9', '收盘': '4.0', '最高': '4.1',
                        '最低': '3.8', '成交量': '1234', '成交额': '5000000',
                        '振幅': '1.2', '涨跌幅': '0.5',
                    })])
            return Frame()

        ak.fund_etf_hist_sina = fund_etf_hist_sina
        ak.fund_etf_hist_em = fund_etf_hist_em
        with patch.dict(sys.modules, {'akshare': ak}), \
             patch.object(etf_update.time, 'sleep'):
            rows = etf_update._fetch_with_retry('510300', date(2026, 10, 19), date(2026, 10, 19))

        # 新浪重试满 3 次才转东财
        self.assertEqual(len(sina_calls), etf_update.FETCH_ATTEMPTS)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][0], '510300')
        self.assertEqual(rows[0][1], date(2026, 10, 19))
        self.assertEqual(rows[0][6], 123400)

    def test_fetch_with_retry_raises_sina_error_when_em_also_fails(self):
        ak = ModuleType('akshare')
        original_error = ConnectionError('sina down')

        def fund_etf_hist_sina(symbol):
            raise original_error

        def fund_etf_hist_em(**kwargs):
            raise ConnectionError('em down too')

        ak.fund_etf_hist_sina = fund_etf_hist_sina
        ak.fund_etf_hist_em = fund_etf_hist_em
        with patch.dict(sys.modules, {'akshare': ak}), \
             patch.object(etf_update.time, 'sleep'):
            with self.assertRaises(ConnectionError) as ctx:
                etf_update._fetch_with_retry('510300', date(2026, 10, 19), date(2026, 10, 19))
        # 抛的是新浪（主源）的原始异常：告警与重试分类都能看到根因
        self.assertIs(ctx.exception, original_error)

    def test_fetch_list_skips_invalid_codes(self):
        ak = ModuleType('akshare')

        class Frame:
            empty = False

            def iterrows(self):
                return iter([
                    (0, {'代码': '510300', '名称': '沪深300ETF', '最新价': '4.0',
                         '成交额': '1000', '总市值': '2000', '流通市值': '1500',
                         '数据日期': '2026-10-19'}),
                    (1, {'代码': 'ABC', '名称': '坏数据'}),
                ])

        ak.fund_etf_spot_em = lambda: Frame()
        with patch.dict(sys.modules, {'akshare': ak}), \
             patch.object(etf_update, '_fetch_etf_list_em_dc', return_value=[]):
            rows = etf_update.fetch_etf_list()

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['code'], '510300')
        self.assertEqual(rows[0]['market'], 'SH')
        self.assertEqual(rows[0]['data_date'], date(2026, 10, 19))

    def test_list_falls_back_to_sina_when_em_fails(self):
        ak = ModuleType('akshare')

        class Frame:
            empty = False

            def iterrows(self):
                return iter([(0, {
                    '代码': 'sz159998', '名称': '计算机ETF天弘',
                    '最新价': 0.853, '成交额': 81575038,
                })])

        def broken_em():
            raise RuntimeError('proxy down')

        ak.fund_etf_spot_em = broken_em
        ak.fund_etf_category_sina = lambda symbol: Frame()
        with patch.dict(sys.modules, {'akshare': ak}), \
             patch.object(etf_update, '_fetch_etf_list_em_dc', return_value=[]):
            rows = etf_update.fetch_etf_list()

        self.assertEqual(rows[0]['code'], '159998')
        self.assertEqual(rows[0]['market'], 'SZ')
        self.assertEqual(rows[0]['total_mv'], 0.0)
        self.assertEqual(rows[0]['price'], 0.853)


class LatestDateTests(SimpleTestCase):
    def test_builds_in_clause_and_parses_dates(self):
        class Connection:
            def execute(self, sql, params=None):
                self.sql = sql
                return [('510300', date(2026, 10, 17)), ('159915', '2026-10-16')]

        conn = Connection()
        result = etf_update.latest_dates(conn, ['510300', '159915', 'bad'])

        self.assertIn("IN ('510300', '159915')", conn.sql)
        self.assertEqual(result['510300'], date(2026, 10, 17))
        self.assertEqual(result['159915'], date(2026, 10, 16))

    def test_empty_codes_skip_query(self):
        class Connection:
            def execute(self, sql, params=None):
                raise AssertionError("不应查询")

        self.assertEqual(etf_update.latest_dates(Connection(), []), {})


class RunUpdateTests(SimpleTestCase):
    def setUp(self):
        # 这些用例只验证区间计算与统计；装载由队列 finalize 负责，
        # 这里必须挡掉，否则会真的起装载线程、往仓库目录写文件。
        patcher = patch.object(etf_update, '_trigger_etf_load')
        self.trigger_load = patcher.start()
        self.addCleanup(patcher.stop)

    def test_incremental_start_is_last_date_plus_one(self):
        class Connection:
            def execute(self, sql, params=None):
                return [('510300', date(2026, 10, 17))]

        captured = {}

        def fake_update_one(code, start, end):
            captured['args'] = (code, start, end)
            return 3, None

        with patch.object(etf_update, 'get_conn', return_value=Connection()), \
             patch.object(etf_update, 'put_conn'), \
             patch.object(etf_update, '_update_one', side_effect=fake_update_one):
            stats = etf_update.run_update(end=date(2026, 10, 19), codes=['510300'])

        self.assertEqual(captured['args'], ('510300', date(2026, 10, 18), date(2026, 10, 19)))
        self.assertEqual(stats['rows'], 3)
        self.assertEqual(stats['updated'], 1)
        self.assertEqual(stats['failed'], [])
        # 有新增行才触发装载
        self.trigger_load.assert_called_once()

    def test_sync_load_is_forwarded_for_cli(self):
        # 命令行回填必须等装载完成再返回，否则「完成」时数据还不在库里
        class Connection:
            def execute(self, sql, params=None):
                return []

        with patch.object(etf_update, 'get_conn', return_value=Connection()), \
             patch.object(etf_update, 'put_conn'), \
             patch.object(etf_update, '_update_one', return_value=(1, None)):
            etf_update.run_update(end=date(2026, 10, 19), codes=['510300'], sync_load=True)

        self.trigger_load.assert_called_once()
        self.assertTrue(self.trigger_load.call_args.kwargs.get('sync'))

    def test_backfill_starts_from_given_date_for_codes_without_history(self):
        class Connection:
            def execute(self, sql, params=None):
                return []  # 完全没有历史日线

        captured = {}

        def fake_update_one(code, start, end):
            captured[code] = start
            return 1, None

        with patch.object(etf_update, 'get_conn', return_value=Connection()), \
             patch.object(etf_update, 'put_conn'), \
             patch.object(etf_update, '_update_one', side_effect=fake_update_one):
            etf_update.run_update(start=date(2020, 1, 1), end=date(2026, 10, 19), codes=['510300'])

        self.assertEqual(captured['510300'], date(2020, 1, 1))

    def test_backfill_does_not_refetch_existing_range(self):
        # 回填起点只用来兜底「没有历史」的代码；已有数据的仍从下一天继续
        class Connection:
            def execute(self, sql, params=None):
                return [('510300', date(2026, 10, 17))]

        captured = {}

        def fake_update_one(code, start, end):
            captured[code] = start
            return 1, None

        with patch.object(etf_update, 'get_conn', return_value=Connection()), \
             patch.object(etf_update, 'put_conn'), \
             patch.object(etf_update, '_update_one', side_effect=fake_update_one):
            etf_update.run_update(start=date(2015, 1, 1), end=date(2026, 10, 19), codes=['510300'])

        self.assertEqual(captured['510300'], date(2026, 10, 18))

    def test_run_update_backfill_mode_refetches_from_start(self):
        # backfill=True 是真全量：已有数据的 ETF 也从起点重拉（同日覆盖幂等）
        class Connection:
            def execute(self, sql, params=None):
                return [('510300', date(2026, 10, 17))]

        captured = {}

        def fake_update_one(code, start, end):
            captured[code] = start
            return 1, None

        with patch.object(etf_update, 'get_conn', return_value=Connection()), \
             patch.object(etf_update, 'put_conn'), \
             patch.object(etf_update, '_update_one', side_effect=fake_update_one):
            etf_update.run_update(start=date(2015, 1, 1), end=date(2026, 10, 19),
                                  codes=['510300'], backfill=True)

        self.assertEqual(captured['510300'], date(2015, 1, 1))

    def test_up_to_date_etf_is_skipped_without_request(self):
        class Connection:
            def execute(self, sql, params=None):
                return [('510300', date(2026, 10, 19))]

        with patch.object(etf_update, 'get_conn', return_value=Connection()), \
             patch.object(etf_update, 'put_conn'), \
             patch.object(etf_update, '_update_one') as update_one:
            stats = etf_update.run_update(end=date(2026, 10, 19), codes=['510300'])

        update_one.assert_not_called()
        self.assertEqual(stats['skipped'], 1)
        self.assertEqual(stats['rows'], 0)
        self.trigger_load.assert_not_called()

    def test_failure_is_collected_not_raised(self):
        class Connection:
            def execute(self, sql, params=None):
                return []

        with patch.object(etf_update, 'get_conn', return_value=Connection()), \
             patch.object(etf_update, 'put_conn'), \
             patch.object(etf_update, '_update_one', return_value=(0, 'boom')):
            stats = etf_update.run_update(end=date(2026, 10, 19), codes=['510300'])

        self.assertEqual(stats['failed'], [('510300', 'boom')])
        self.assertEqual(stats['updated'], 0)

    def test_list_failure_falls_back_to_known_codes(self):
        # 东财列表接口（push2delay）偶发代理失败时，仍按 etf_info 已有代码更新日线
        class Connection:
            def execute(self, sql, params=None):
                if 'DISTINCT code' in sql:
                    return [('510300',)]
                if 'max(date)' in sql:
                    return []
                return []

        with patch.object(etf_update, 'get_conn', return_value=Connection()), \
             patch.object(etf_update, 'put_conn'), \
             patch.object(etf_update, 'fetch_etf_list', side_effect=RuntimeError('proxy down')), \
             patch.object(etf_update, '_update_one', return_value=(2, None)) as update_one:
            stats = etf_update.run_update(end=date(2026, 10, 19))

        self.assertEqual(stats['etfs'], 1)
        self.assertEqual(stats['rows'], 2)
        update_one.assert_called_once()

    def test_list_failure_with_empty_info_raises(self):
        class Connection:
            def execute(self, sql, params=None):
                return []

        with patch.object(etf_update, 'get_conn', return_value=Connection()), \
             patch.object(etf_update, 'put_conn'), \
             patch.object(etf_update, 'fetch_etf_list', side_effect=RuntimeError('proxy down')):
            with self.assertRaises(RuntimeError):
                etf_update.run_update(end=date(2026, 10, 19))


class JobOutcomeTests(SimpleTestCase):
    def tearDown(self):
        with etf_update._lock:
            etf_update._running = False

    def test_done_when_no_failures(self):
        with patch('stocks.trading_calendar.is_trading_day', return_value=True), \
             patch.object(etf_update, 'run_update', return_value={
                'etfs': 2, 'updated': 1, 'skipped': 1, 'rows': 5, 'failed': []}):
            outcome = etf_update.etf_daily_job()
        self.assertTrue(outcome.startswith('done:'), outcome)

    def test_failed_when_any_etf_failed(self):
        with patch('stocks.trading_calendar.is_trading_day', return_value=True), \
             patch.object(etf_update, 'run_update', return_value={
                'etfs': 2, 'updated': 1, 'skipped': 0, 'rows': 5,
                'failed': [('510300', 'timeout')]}):
            outcome = etf_update.etf_daily_job()
        self.assertTrue(outcome.startswith('failed:'), outcome)
        self.assertIn('failed=1', outcome)

    def test_skipped_when_already_running(self):
        with etf_update._lock:
            etf_update._running = True
        self.assertTrue(etf_update.etf_daily_job().startswith('skipped:'))

    def test_noop_on_non_trading_day(self):
        with patch('stocks.trading_calendar.is_trading_day', return_value=False), \
             patch.object(etf_update, 'run_update') as run_update:
            outcome = etf_update.etf_daily_job()
        self.assertTrue(outcome.startswith('noop:'), outcome)
        run_update.assert_not_called()

    def test_runs_when_calendar_unavailable(self):
        # 日历不可用时按交易日处理：宁可多请求，也不能漏掉当天数据
        with patch('stocks.trading_calendar.is_trading_day', side_effect=RuntimeError('no calendar')), \
             patch.object(etf_update, 'run_update', return_value={
                 'etfs': 1, 'updated': 1, 'skipped': 0, 'rows': 1, 'failed': []}) as run_update:
            outcome = etf_update.etf_daily_job()
        self.assertTrue(outcome.startswith('done:'), outcome)
        run_update.assert_called_once()

    def test_backfill_ignores_trading_day_gate(self):
        # 回填经常在周末做：给了起点就不该因为「今天不是交易日」直接 noop
        with patch('stocks.trading_calendar.is_trading_day', return_value=False), \
             patch.object(etf_update, 'run_update', return_value={
                 'etfs': 1, 'updated': 1, 'skipped': 0, 'rows': 10, 'failed': []}) as run_update:
            outcome = etf_update.etf_daily_job('2020-01-01')

        self.assertTrue(outcome.startswith('done:'), outcome)
        run_update.assert_called_once_with(start=date(2020, 1, 1))

    def test_progress_phase_is_set_while_running(self):
        seen = {}

        def fake_run_update(start=None):
            seen.update(etf_update.get_progress())
            return {'etfs': 1, 'updated': 1, 'skipped': 0, 'rows': 1, 'failed': []}

        with patch('stocks.trading_calendar.is_trading_day', return_value=True), \
             patch.object(etf_update, 'run_update', side_effect=fake_run_update):
            etf_update.etf_daily_job()

        self.assertEqual(seen['phase'], 'running')
        self.assertEqual(etf_update.get_progress()['phase'], 'done')


class FetchListFallbackTests(SimpleTestCase):
    """列表接口返回空也要回退，不能当成功。"""

    def test_empty_eastmoney_falls_back_to_sina(self):
        with patch.object(etf_update, '_fetch_etf_list_em', return_value=[]), \
             patch.object(etf_update, '_fetch_etf_list_em_dc', return_value=[]), \
             patch.object(etf_update, '_fetch_etf_list_sina',
                          return_value=[{'code': '510300'}]) as sina:
            rows = etf_update.fetch_etf_list()
        self.assertEqual(rows, [{'code': '510300'}])
        sina.assert_called_once()

    def test_exception_falls_back_to_sina(self):
        with patch.object(etf_update, '_fetch_etf_list_em',
                          side_effect=RuntimeError('rate limited')), \
             patch.object(etf_update, '_fetch_etf_list_em_dc',
                          side_effect=RuntimeError('rate limited')), \
             patch.object(etf_update, '_fetch_etf_list_sina',
                          return_value=[{'code': '510300'}]):
            self.assertEqual(etf_update.fetch_etf_list(), [{'code': '510300'}])

    def test_both_empty_raises(self):
        with patch.object(etf_update, '_fetch_etf_list_em', return_value=[]), \
             patch.object(etf_update, '_fetch_etf_list_em_dc', return_value=[]), \
             patch.object(etf_update, '_fetch_etf_list_sina', return_value=[]):
            with self.assertRaises(RuntimeError):
                etf_update.fetch_etf_list()


class TaskFailureReasonTests(SimpleTestCase):
    """ETF 任务失败必须把原因写进 last_error。

    2026-11-18 那批 ETF 158xxx 失败只写了日志，队列兜底记成
    「返回失败但未记录原因」，界面与熔断文案都看不出是 DNS 抖动。
    """

    def _task(self):
        return etf_update.EtfUpdateTask()

    def test_fetch_failure_records_reason(self):
        task = self._task()
        params = json.dumps({'code': '158000', 'start_date': '2026-11-18',
                             'end_date': '2026-11-18'})
        with patch.object(etf_update, '_fetch_with_retry',
                          side_effect=RuntimeError('nodename nor servname provided')):
            ok = task.run(params_str=params)
        self.assertFalse(ok)
        self.assertIn('158000', task.last_error)
        self.assertIn('nodename nor servname', task.last_error)

    def test_incomplete_params_records_reason(self):
        task = self._task()
        ok = task.run(params_str=json.dumps({'code': '158000'}))
        self.assertFalse(ok)
        self.assertIn('参数不完整', task.last_error)

    def test_no_new_data_is_not_a_failure(self):
        task = self._task()
        params = json.dumps({'code': '158000', 'start_date': '2026-11-18',
                             'end_date': '2026-11-18'})
        with patch.object(etf_update, '_fetch_with_retry', return_value=[]):
            ok = task.run(params_str=params)
        self.assertTrue(ok)
        self.assertTrue(task.no_new_data)
        self.assertEqual(task.last_error, '')

    def test_csv_write_failure_records_reason(self):
        task = self._task()
        params = json.dumps({'code': '158000', 'start_date': '2026-11-18',
                             'end_date': '2026-11-18'})
        rows = [('158000', date(2026, 11, 18), 1.0, 1.0, 1.0, 1.0, 1, 1.0, 0.0, 0.0)]
        with patch.object(etf_update, '_fetch_with_retry', return_value=rows), \
             patch.object(etf_update, 'write_etf_daily_csv',
                          side_effect=OSError('磁盘已满')):
            ok = task.run(params_str=params)
        self.assertFalse(ok)
        self.assertIn('写入待装载 CSV 失败', task.last_error)


class ListCompletenessTests(SimpleTestCase):
    """列表源被截断时不能只入队一半 ETF。

    2026-11-18 实测：东财行情列表接口被掐断（RemoteDisconnected），代码退回
    新浪列表。新浪只返回 927 只且整片缺失 158xxx 系列，本地 etf_info 有 1738 只。
    代码照单全收地入队，当天 1720 只 ETF 只采到 908 只。
    """

    def _row(self, code):
        return {'code': code, 'name': 'x', 'market': 'SH', 'price': 0.0,
                'amount': 0.0, 'total_mv': 0.0, 'float_mv': 0.0,
                'data_date': date(2026, 11, 18)}

    def _known(self, count):
        return [f'{158000 + i:06d}' for i in range(count)]

    def test_truncated_remote_list_falls_back_to_local_pool(self):
        known = self._known(1738)
        sina = [self._row(code) for code in known[:927]]

        with patch.object(etf_update, '_fetch_etf_list_em',
                          side_effect=RuntimeError('em down')), \
             patch.object(etf_update, '_fetch_etf_list_em_dc',
                          side_effect=RuntimeError('dc down')), \
             patch.object(etf_update, '_fetch_etf_list_sina', return_value=sina):
            rows = etf_update.fetch_etf_list(known_codes=known)

        self.assertEqual(len(rows), len(known))
        self.assertEqual({row['code'] for row in rows}, set(known))

    def test_datacenter_source_fills_sina_gap(self):
        known = self._known(1000)
        sina = [self._row(code) for code in known[:927]]
        dc = [self._row(code) for code in known]

        with patch.object(etf_update, '_fetch_etf_list_em',
                          side_effect=RuntimeError('em down')), \
             patch.object(etf_update, '_fetch_etf_list_em_dc', return_value=dc), \
             patch.object(etf_update, '_fetch_etf_list_sina', return_value=sina):
            rows = etf_update.fetch_etf_list(known_codes=known)

        self.assertEqual(len(rows), len(known))

    def test_all_sources_failing_raises(self):
        with patch.object(etf_update, '_fetch_etf_list_em',
                          side_effect=RuntimeError('em down')), \
             patch.object(etf_update, '_fetch_etf_list_em_dc',
                          side_effect=RuntimeError('dc down')), \
             patch.object(etf_update, '_fetch_etf_list_sina',
                          side_effect=RuntimeError('sina down')):
            with self.assertRaises(RuntimeError):
                etf_update.fetch_etf_list(known_codes=self._known(10))

    def test_fallback_rows_are_not_written_to_etf_info(self):
        """兜底行的 name 为空，写回 etf_info 会把真实名称冲成空值。"""
        class Connection:
            def execute(self, sql, params=None):
                self.calls = getattr(self, 'calls', [])
                self.calls.append(sql)
                return []

        conn = Connection()
        rows = etf_update._list_rows_from_codes(['510300'])
        self.assertEqual(rows[0]['name'], '')
        self.assertEqual(etf_update.save_etf_info(conn, rows), 0)
        self.assertEqual(getattr(conn, 'calls', []), [])

    def test_named_rows_are_written_to_etf_info(self):
        class Connection:
            def execute(self, sql, params=None):
                self.sql = sql
                self.params = params
                return []

        conn = Connection()
        rows = etf_update._list_rows_from_codes(['510300'])
        rows[0]['name'] = '沪深300ETF'
        self.assertEqual(etf_update.save_etf_info(conn, rows), 1)
        self.assertIn('INSERT INTO etf_info', conn.sql)

    def test_datacenter_source_parses_codes_and_pages(self):
        class Response:
            def __init__(self, payload):
                self._payload = payload

            def raise_for_status(self):
                return None

            def json(self):
                return self._payload

        pages = {
            1: {'result': {'pages': 2, 'data': [
                {'SECURITY_CODE': '158000', 'SECURITY_NAME_ABBR': '港股通金融ETF鹏华'},
                {'SECURITY_CODE': 'BAD', 'SECURITY_NAME_ABBR': '坏数据'},
            ]}},
            2: {'result': {'pages': 2, 'data': [
                {'SECURITY_CODE': '510300', 'SECURITY_NAME_ABBR': '沪深300ETF'},
            ]}},
        }

        class FakeRequests:
            @staticmethod
            def get(url, params=None, timeout=None, headers=None):
                return Response(pages[params['pageNumber']])

        with patch.dict(sys.modules, {'requests': FakeRequests}):
            rows = etf_update._fetch_etf_list_em_dc()

        self.assertEqual([row['code'] for row in rows], ['158000', '510300'])
        self.assertEqual(rows[0]['name'], '港股通金融ETF鹏华')
        self.assertEqual(rows[0]['market'], 'SZ')
        self.assertEqual(rows[1]['market'], 'SH')
