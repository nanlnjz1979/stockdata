"""停牌判定与采集。

2026-11-06 实测：6 只停牌股（688121/002717/688496/002623/000831/002129）
在任务表里产生了 78 条重复失败任务——新浪/腾讯返空、东财报错，
任务被判失败、重试、再失败。本模块负责把这些票识别为「当日停牌」，
让下载链路直接跳过。

这里锁死三条规则：
1. 新浪实时行情里「成交量 0 + 成交额 0 + 买一卖一全 0」判为停牌；
2. 任何一项非零（含正常成交的股票）都不判停牌；
3. 采集失败时**不覆盖**既有停牌名单（宁可空着，也不能把在市股票标停牌）。
"""

from datetime import date
import multiprocessing
from unittest.mock import patch

import pandas as pd
from django.test import SimpleTestCase, TestCase

from stocks import suspension
from stocks.models import StockDailyGap, StockSuspension, StockSuspensionSyncRun
from stocks.tasks.stock_suspension import collect_suspensions, sync_stock_suspension_job


def _read_cached_codes_in_child(conn, trade_date):
    """Exercise the real cache read in an isolated process with a hard timeout."""
    try:
        conn.send(sorted(suspension.get_suspended_codes(
            trade_date=trade_date,
            use_cache=True,
        )))
    except BaseException as exc:  # pragma: no cover - only reports child failures
        conn.send(('error', repr(exc)))
    finally:
        conn.close()


def _spot_frame(rows):
    """构造 akshare.stock_zh_a_spot() 形状的表。"""
    return pd.DataFrame(rows)


def _row(symbol, name, price, prev_close, volume, amount, bid, ask,
         quote_time='15:35:00'):
    return {
        '代码': symbol,
        '名称': name,
        '最新价': price,
        '涨跌额': 0.0,
        '涨跌幅': 0.0,
        '买入': bid,
        '卖出': ask,
        '昨收': prev_close,
        '今开': prev_close,
        '最高': prev_close,
        '最低': prev_close,
        '成交量': volume,
        '成交额': amount,
        '时间戳': quote_time,
    }


class ParseSinaSpotTests(SimpleTestCase):
    def test_prefix_is_stripped(self):
        frame = _spot_frame([_row('sh600000', '浦发银行', 10.0, 9.9, 100.0, 990.0, 9.99, 10.01)])
        quotes = suspension.parse_sina_spot(frame)

        self.assertIn('600000', quotes)
        self.assertEqual(quotes['600000']['name'], '浦发银行')
        self.assertEqual(quotes['600000']['volume'], 100.0)

    def test_empty_frame(self):
        self.assertEqual(suspension.parse_sina_spot(pd.DataFrame()), {})
        self.assertEqual(suspension.parse_sina_spot(None), {})


class SuspendedQuoteTests(SimpleTestCase):
    def test_zero_volume_zero_amount_zero_quote_is_suspended(self):
        quote = {
            'volume': 0.0, 'amount': 0.0, 'bid': 0.0, 'ask': 0.0,
            'quote_time': '15:35:00',
        }
        self.assertTrue(suspension.is_suspended_quote(quote))

    def test_normal_trading_stock_is_not_suspended(self):
        quote = {
            'volume': 164027639.0, 'amount': 1927307591.0,
            'bid': 11.81, 'ask': 11.82, 'quote_time': '15:36:00',
        }
        self.assertFalse(suspension.is_suspended_quote(quote))

    def test_any_nonzero_dimension_blocks_suspension(self):
        base = {'volume': 0.0, 'amount': 0.0, 'bid': 0.0, 'ask': 0.0,
                'quote_time': '15:35:00'}
        for field, value in (('volume', 100.0), ('amount', 990.0),
                             ('bid', 9.99), ('ask', 10.01)):
            with self.subTest(field=field):
                quote = dict(base)
                quote[field] = value
                self.assertFalse(suspension.is_suspended_quote(quote))

    def test_missing_dimension_is_not_suspicious(self):
        quote = {'volume': 0.0, 'amount': 0.0, 'bid': None, 'ask': None,
                 'quote_time': '15:35:00'}
        self.assertFalse(suspension.is_suspended_quote(quote))

    def test_missing_quote_time_is_not_suspicious(self):
        """缺失时间戳是坏数据，不足以证明停牌。"""
        quote = {'volume': 0.0, 'amount': 0.0, 'bid': 0.0, 'ask': 0.0}
        self.assertFalse(suspension.is_suspended_quote(quote))

    def test_normal_stock_with_empty_order_book_is_not_suspended(self):
        """成交量非零已经足以证明当天有交易，盘口为空不能反向判停牌。"""
        quote = {
            'volume': 100.0, 'amount': 0.0, 'bid': None, 'ask': None,
            'quote_time': '15:35:00',
        }
        self.assertFalse(suspension.is_suspended_quote(quote))

    def test_detect_returns_codes(self):
        quotes = {
            '688121': {'volume': 0.0, 'amount': 0.0, 'bid': 0.0, 'ask': 0.0,
                       'quote_time': '15:35:39'},
            '000001': {'volume': 100.0, 'amount': 990.0, 'bid': 9.9, 'ask': 10.1,
                       'quote_time': '15:35:39'},
        }
        self.assertEqual(suspension.detect_suspended_codes(quotes), {'688121'})


class SuspensionRegistryTests(TestCase):
    """名单表是判定停牌的唯一依据（热路径不发网络请求）。"""

    def setUp(self):
        StockSuspension.objects.all().delete()
        self.day = date(2026, 11, 6)
        StockSuspension.objects.create(
            trade_date=self.day, market='sh', code='688121',
            name='*ST卓然', prev_close=0.40, source=StockSuspension.SOURCE_SINA,
        )

    def test_registry_lookup(self):
        self.assertTrue(suspension.is_suspended('688121', trade_date=self.day))
        self.assertFalse(suspension.is_suspended('000001', trade_date=self.day))

    def test_other_day_is_not_suspended(self):
        self.assertFalse(suspension.is_suspended('688121', trade_date=date(2026, 11, 5)))

    def test_code_set(self):
        codes = suspension.suspended_code_set(self.day)
        self.assertIn('688121', codes)
        self.assertNotIn('000001', codes)

    def test_weak_daily_gap_never_enters_download_skip_list(self):
        """StockDailyGap 只供巡检做弱解释，绝不能让下载链路跳过正常股票。"""
        StockDailyGap.objects.create(
            trade_date=self.day, market='sh', code='000001',
            evidence='中间缺一个交易日',
        )
        self.assertNotIn('000001', suspension.registry_codes(self.day))
        self.assertFalse(suspension.is_suspended('000001', trade_date=self.day))
        self.assertIn('688121', suspension.registry_codes(self.day))

    def test_eastmoney_tfp_is_a_confirmed_source(self):
        StockSuspension.objects.create(
            trade_date=self.day, market='sz', code='300237',
            name='东财事实', source=StockSuspension.SOURCE_EASTMONEY_TFP,
        )
        self.assertIn('300237', suspension.registry_codes(self.day))


class SuspensionCacheTests(SimpleTestCase):
    def tearDown(self):
        suspension.clear_cache()
        super().tearDown()

    def test_cached_lookup_returns_without_blocking(self):
        suspension.prime_cache(date(2026, 11, 6), {'688121'}, 'test')
        parent, child = multiprocessing.Pipe(False)
        process = multiprocessing.get_context('fork').Process(
            target=_read_cached_codes_in_child,
            args=(child, date(2026, 11, 6)),
        )
        process.start()
        child.close()
        try:
            self.assertTrue(
                parent.poll(2),
                'cached suspension lookup blocked instead of returning',
            )
            result = parent.recv()
        finally:
            if process.is_alive():
                process.terminate()
            process.join(timeout=2)
            parent.close()

        self.assertEqual(result, ['688121'])


class CollectSuspensionsTests(TestCase):
    """采集任务：识别停牌并落库。"""

    def setUp(self):
        StockSuspension.objects.all().delete()
        StockSuspensionSyncRun.objects.all().delete()
        suspension.clear_cache()
        self.day = date(2026, 11, 6)

    def _frame(self):
        return _spot_frame([
            _row('sh688121', '*ST卓然', 0.4, 0.4, 0.0, 0.0, 0.0, 0.0),
            _row('sz002717', '*ST岭南', 0.0, 0.45, 0.0, 0.0, 0.0, 0.0),
            _row('sz000001', '平安银行', 11.81, 11.64, 164027639.0,
                 1927307591.0, 11.81, 11.82),
        ])

    def test_collect_writes_suspended_only(self):
        with patch('stocks.tasks.stock_suspension.is_trading_day', return_value=True):
            result = collect_suspensions(trade_date=self.day, fetch=lambda: self._frame())

        self.assertEqual(result['status'], 'success')
        self.assertEqual(result['suspended_count'], 2)
        self.assertEqual(sorted(result['codes']), ['002717', '688121'])

        stored = set(StockSuspension.objects.filter(trade_date=self.day)
                     .values_list('code', flat=True))
        self.assertEqual(stored, {'688121', '002717'})

    def test_source_failure_keeps_existing_rows(self):
        """采集失败不能覆盖既有名单——否则会把在市股票标成停牌。"""
        StockSuspension.objects.create(
            trade_date=self.day, market='sh', code='600000',
            name='浦发银行', source=StockSuspension.SOURCE_SINA,
        )

        def boom():
            raise ConnectionError('sina unreachable')

        with patch('stocks.tasks.stock_suspension.is_trading_day', return_value=True):
            result = collect_suspensions(trade_date=self.day, fetch=boom)

        self.assertEqual(result['status'], 'failed')
        self.assertEqual(
            StockSuspension.objects.filter(trade_date=self.day).count(), 1
        )

    def test_empty_quotes_treated_as_failure(self):
        with patch('stocks.tasks.stock_suspension.is_trading_day', return_value=True):
            result = collect_suspensions(trade_date=self.day, fetch=lambda: pd.DataFrame())

        self.assertEqual(result['status'], 'failed')
        self.assertEqual(StockSuspension.objects.filter(trade_date=self.day).count(), 0)

    def test_all_zero_snapshot_keeps_existing_rows(self):
        """非空但全零的快照是数据源故障，不能清空当天停牌名单。"""
        StockSuspension.objects.create(
            trade_date=self.day, market='sh', code='600000',
            name='浦发银行', source=StockSuspension.SOURCE_SINA,
        )
        frame = _spot_frame([
            _row('sh600000', '浦发银行', 0.0, 10.0, 0.0, 0.0, 0.0, 0.0),
            _row('sz000001', '平安银行', 0.0, 11.0, 0.0, 0.0, 0.0, 0.0),
        ])

        with patch('stocks.tasks.stock_suspension.is_trading_day', return_value=True):
            result = collect_suspensions(trade_date=self.day, fetch=lambda: frame)

        self.assertEqual(result['status'], 'failed')
        self.assertEqual(result['error'], '新浪实时行情快照无有效成交')
        self.assertTrue(
            StockSuspension.objects.filter(trade_date=self.day, code='600000').exists()
        )

    def test_recollect_is_incremental_and_idempotent(self):
        """同一天重采只写变化：第二次没有新增，也不刷新已有行。"""
        with patch('stocks.tasks.stock_suspension.is_trading_day', return_value=True):
            first = collect_suspensions(trade_date=self.day, fetch=lambda: self._frame())
            created_at = {
                row.code: row.created_at
                for row in StockSuspension.objects.filter(trade_date=self.day)
            }
            second = collect_suspensions(trade_date=self.day, fetch=lambda: self._frame())

        self.assertEqual(first['added'], ['002717', '688121'])
        self.assertEqual(second['added'], [])
        self.assertEqual(second['removed'], [])
        self.assertEqual(
            {
                row.code: row.created_at
                for row in StockSuspension.objects.filter(trade_date=self.day)
            },
            created_at,
        )

        runs = StockSuspensionSyncRun.objects.filter(
            trade_date=self.day,
            source=StockSuspensionSyncRun.SOURCE_SINA,
        ).order_by('attempt_no')
        self.assertEqual([run.attempt_no for run in runs], [1, 2])
        self.assertEqual([run.status for run in runs], ['success', 'success'])

    def test_recollect_removes_resumed_code_only(self):
        """盘中停牌、收盘前复牌的代码要从当天名单删除，其他代码保留。"""
        resumed = _spot_frame([
            _row('sh688121', '*ST卓然', 0.4, 0.4, 0.0, 0.0, 0.0, 0.0),
            _row('sz002717', '*ST岭南', 10.0, 9.9, 100.0, 1000.0, 9.99, 10.01),
            _row('sz000001', '平安银行', 11.81, 11.64, 164027639.0,
                 1927307591.0, 11.81, 11.82),
        ])

        with patch('stocks.tasks.stock_suspension.is_trading_day', return_value=True):
            collect_suspensions(trade_date=self.day, fetch=lambda: self._frame())
            result = collect_suspensions(trade_date=self.day, fetch=lambda: resumed)

        self.assertEqual(result['removed'], ['002717'])
        stored = set(
            StockSuspension.objects.filter(trade_date=self.day)
            .values_list('code', flat=True)
        )
        self.assertEqual(stored, {'688121'})

    def test_other_dates_are_never_touched(self):
        previous = date(2026, 11, 5)
        StockSuspension.objects.create(
            trade_date=previous, market='sh', code='600000',
            name='浦发银行', source=StockSuspension.SOURCE_SINA,
        )

        with patch('stocks.tasks.stock_suspension.is_trading_day', return_value=True):
            collect_suspensions(trade_date=self.day, fetch=lambda: self._frame())

        self.assertTrue(
            StockSuspension.objects.filter(trade_date=previous, code='600000').exists()
        )

    def test_failure_records_coverage_marker(self):
        """采集失败要留一条覆盖记录，回填任务据此知道这天没采成。"""
        def boom():
            raise ConnectionError('sina unreachable')

        with patch('stocks.tasks.stock_suspension.is_trading_day', return_value=True):
            collect_suspensions(trade_date=self.day, fetch=boom)

        run = StockSuspensionSyncRun.objects.get(
            trade_date=self.day,
            source=StockSuspensionSyncRun.SOURCE_SINA,
        )
        self.assertEqual(run.status, StockSuspensionSyncRun.STATUS_FAILED)
        self.assertIn('sina unreachable', run.error_message)

    def test_live_fetch_refuses_to_backfill_history(self):
        """实时快照只能采当天；拿它回填历史日必须拒绝，避免写错停牌事实。"""
        with patch('stocks.tasks.stock_suspension.is_trading_day', return_value=True), \
                patch('stocks.tasks.stock_suspension._today',
                      return_value=date(2026, 11, 8)):
            result = collect_suspensions(trade_date=self.day)

        self.assertEqual(result['status'], 'skipped')
        self.assertEqual(result['reason'], 'stale_snapshot')
        self.assertEqual(
            StockSuspension.objects.filter(trade_date=self.day).count(), 0
        )


class SuspensionSchedulerEntryTests(TestCase):
    def setUp(self):
        self.day = date(2026, 11, 6)

    def test_scheduler_entry_alerts_and_returns_failure(self):
        failed = {
            'status': suspension.STATUS_FAILED,
            'trade_date': self.day.isoformat(),
            'suspended_count': 0,
            'codes': [],
            'error': '新浪连接失败',
        }
        with patch('stocks.tasks.stock_suspension.collect_suspensions',
                   return_value=failed), \
                patch('stocks.notifications.send_alert') as alert:
            result = sync_stock_suspension_job(trade_date=self.day)

        self.assertEqual(result, failed)
        alert.assert_called_once()
        self.assertEqual(alert.call_args.kwargs['level'], 'error')
