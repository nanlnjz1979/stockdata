"""东财停复牌公告链路测试。

重点：事件按交易日历展开成「一天一条」、盘中停牌不入库、CSV 对账列被忽略、
幂等写入不覆盖既有观测、东财交叉校验不改变当天判定、当天与历史职责分离。
所有网络入口都用注入数据，不发任何真实请求。
"""

import csv
import tempfile
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

import pandas as pd
from django.test import SimpleTestCase, TestCase

from stocks import eastmoney_suspension as em
from stocks import suspension
from stocks.models import StockSuspension, StockSuspensionSyncRun
from stocks.tasks.stock_suspension import collect_suspensions

DAY = date(2026, 11, 5)
TRADING_DAYS = [
    date(2026, 11, 2), date(2026, 11, 3), date(2026, 11, 4),
    date(2026, 11, 5), date(2026, 11, 6),
]


def event(code='600000', start=DAY, end=None, kind='连续停牌', **kwargs):
    return {
        'code': code,
        'name': kwargs.pop('name', '浦发银行'),
        'market': kwargs.pop('market', '上交所主板'),
        'suspend_start': start,
        'suspend_end': end or start,
        'suspend_kind': kind,
        'suspend_reason': kwargs.pop('reason', '拟筹划重大资产重组'),
        'expected_resume': kwargs.pop('resume', None),
        **kwargs,
    }


class ExpandEventsTests(SimpleTestCase):
    def test_event_expands_to_one_row_per_trading_day(self):
        records, stats = em.expand_events(
            [event(start=date(2026, 11, 3), end=date(2026, 11, 6))],
            TRADING_DAYS, date(2026, 11, 2), date(2026, 11, 6),
        )
        self.assertEqual(
            [r['trade_date'] for r in records],
            ['2026-11-03', '2026-11-04', '2026-11-05', '2026-11-06'],
        )
        self.assertEqual(stats['events_used'], 1)
        self.assertEqual(stats['rows'], 4)
        self.assertEqual(records[0]['market'], 'sh')
        self.assertEqual(records[0]['suspend_reason'], '拟筹划重大资产重组')

    def test_intraday_kinds_are_excluded_by_default(self):
        records, stats = em.expand_events(
            [event(code='600001', kind='盘中停牌')],
            TRADING_DAYS, date(2026, 11, 2), date(2026, 11, 6),
        )
        self.assertEqual(records, [])
        self.assertEqual(stats['skipped_intraday'], 1)

        records, _ = em.expand_events(
            [event(code='600001', kind='盘中停牌')],
            TRADING_DAYS, date(2026, 11, 2), date(2026, 11, 6),
            include_intraday=True,
        )
        self.assertEqual(len(records), 1)

    def test_duplicate_day_code_is_merged(self):
        records, stats = em.expand_events(
            [event(), event(name='浦发银行A')],
            TRADING_DAYS, date(2026, 11, 2), date(2026, 11, 6),
        )
        self.assertEqual(len(records), 1)
        self.assertEqual(stats['duplicate_day_code'], 1)

    def test_weekend_start_rolls_to_first_trading_day(self):
        records, _ = em.expand_events(
            [event(code='300237', start=date(2026, 11, 1), kind='停牌一天')],
            TRADING_DAYS, date(2026, 11, 2), date(2026, 11, 6),
        )
        self.assertEqual([r['trade_date'] for r in records], ['2026-11-02'])

    def test_b_share_codes_are_accepted(self):
        for code, label, market in (
            ('200706', '深交所主板', 'sz'),
            ('900924', '上交所主板', 'sh'),
        ):
            records, _ = em.expand_events(
                [event(code=code, market=label)],
                TRADING_DAYS, date(2026, 11, 2), date(2026, 11, 6),
            )
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0]['market'], market)


class ReadFactCsvTests(SimpleTestCase):
    def _write(self, rows, columns=None):
        tmp = tempfile.NamedTemporaryFile(
            mode='w', suffix='.csv', delete=False, encoding='utf-8-sig', newline='',
        )
        cols = columns or list(em.CSV_FACT_COLUMNS) + [
            'db_status', 'db_source', 'db_evidence',
        ]
        writer = csv.DictWriter(tmp, fieldnames=cols)
        writer.writeheader()
        writer.writerows(rows)
        tmp.close()
        self.addCleanup(lambda: Path(tmp.name).unlink(missing_ok=True))
        return tmp.name

    def test_reconcile_columns_are_ignored_and_intraday_excluded(self):
        path = self._write([
            {
                'trade_date': '2026-11-05', 'code': '600000', 'name': '浦发银行',
                'market': '上交所主板', 'suspend_start': '2026-11-05',
                'suspend_end': '2026-11-06', 'expanded_until': '2026-11-06',
                'suspend_kind': '连续停牌', 'suspend_reason': '重大事项',
                'expected_resume': '2026-11-09', 'evidence_source': 'eastmoney_tfp',
                'db_status': 'inferred_gap', 'db_source': 'inferred_gap',
                'db_evidence': '{"prev_date": "2026-11-04"}',
            },
            {
                'trade_date': '2026-11-05', 'code': '600001', 'market': '上交所主板',
                'suspend_kind': '盘中停牌', 'evidence_source': 'eastmoney_tfp',
            },
        ])
        records, stats = em.read_fact_csv(path)
        self.assertEqual(len(records), 1)
        self.assertNotIn('db_status', records[0])
        self.assertEqual(records[0]['market'], 'sh')
        self.assertEqual(stats['skipped_intraday'], 1)


class UpsertRecordsTests(TestCase):
    def setUp(self):
        StockSuspension.objects.all().delete()

    def _record(self, code='600000', day='2026-11-05'):
        return {
            'trade_date': day, 'code': code, 'name': '浦发银行', 'market': 'sh',
            'suspend_start': '2026-11-05', 'suspend_end': '2026-11-06',
            'expanded_until': '2026-11-06', 'suspend_kind': '连续停牌',
            'suspend_reason': '重大事项', 'expected_resume': '2026-11-09',
            'evidence_source': 'eastmoney_tfp',
        }

    def test_new_row_uses_eastmoney_source(self):
        result = em.upsert_records([self._record()])
        self.assertEqual(result['inserted'], 1)
        row = StockSuspension.objects.get(code='600000', trade_date=DAY)
        self.assertEqual(row.source, StockSuspension.SOURCE_EASTMONEY_TFP)
        self.assertEqual(row.suspend_reason, '重大事项')
        self.assertEqual(row.expected_resume, date(2026, 11, 9))

    def test_existing_sina_observation_keeps_source_and_gains_event_fields(self):
        StockSuspension.objects.create(
            trade_date=DAY, market='sh', code='600000', name='浦发银行',
            source=StockSuspension.SOURCE_SINA,
        )
        result = em.upsert_records([self._record()])
        self.assertEqual(result['inserted'], 0)
        self.assertEqual(result['enriched'], 1)
        row = StockSuspension.objects.get(code='600000', trade_date=DAY)
        self.assertEqual(row.source, StockSuspension.SOURCE_SINA)
        self.assertEqual(row.suspend_reason, '重大事项')
        self.assertEqual(row.evidence_source, 'eastmoney_tfp')

    def test_repeat_import_is_a_noop(self):
        em.upsert_records([self._record()])
        result = em.upsert_records([self._record()])
        self.assertEqual(result['inserted'], 0)
        self.assertEqual(result['enriched'], 0)
        self.assertEqual(result['unchanged'], 1)

    def test_weak_source_is_rejected_by_db_check(self):
        from django.db import IntegrityError, transaction

        with self.assertRaises(IntegrityError):
            with transaction.atomic():
                StockSuspension.objects.create(
                    trade_date=DAY, market='sh', code='600000',
                    source=StockSuspension.SOURCE_INFERRED_GAP,
                )


class ActiveEventsTests(SimpleTestCase):
    def test_only_full_day_events_covering_the_day_are_returned(self):
        events = [
            event(code='600000', start=date(2026, 11, 3), end=date(2026, 11, 6)),
            event(code='600001', kind='盘中停牌'),
            event(code='600002', start=date(2026, 11, 6)),
        ]
        active = em.active_events_for_day(events, DAY)
        self.assertEqual(list(active), ['600000'])


class BackfillOfflineTests(TestCase):
    def test_injected_events_and_calendar_never_touch_network(self):
        yesterday = date.today() - timedelta(days=1)
        days = [yesterday - timedelta(days=1), yesterday]
        stats = em.backfill_suspensions(
            start=yesterday - timedelta(days=1),
            end=yesterday,
            events=[event(start=days[0], end=yesterday)],
            trading_days=days,
        )
        self.assertEqual(stats['status'], 'success')
        self.assertEqual(stats['rows'], 2)
        self.assertEqual(
            StockSuspension.objects.filter(
                source=StockSuspension.SOURCE_EASTMONEY_TFP,
            ).count(), 2,
        )
        self.assertTrue(
            StockSuspensionSyncRun.objects.filter(
                source=StockSuspensionSyncRun.SOURCE_EASTMONEY_TFP,
            ).exists()
        )

    def test_today_is_never_backfilled(self):
        """东财 T+1：窗口终点被夹到昨天，今天只归 15:20 新浪观测。"""
        stats = em.backfill_suspensions(
            end=date.today(),
            events=[event(start=date.today(), end=date.today())],
            trading_days=[date.today()],
        )
        self.assertEqual(stats['rows'], 0)
        self.assertEqual(stats['end'], (date.today() - timedelta(days=1)).isoformat())


class CrossCheckTests(TestCase):
    def setUp(self):
        StockSuspension.objects.all().delete()
        StockSuspensionSyncRun.objects.all().delete()
        suspension.clear_cache()
        self.day = DAY

    def _frame(self):
        return pd.DataFrame([
            {'代码': 'sh600000', '名称': '浦发银行', '最新价': 0.4, '昨收': 0.4,
             '今开': 0.0, '成交量': 0.0, '成交额': 0.0, '买入': 0.0, '卖出': 0.0,
             '时间戳': '2026-11-05 15:00:00'},
            {'代码': 'sz000001', '名称': '平安银行', '最新价': 11.81, '昨收': 11.64,
             '今开': 11.6, '成交量': 164027639.0, '成交额': 1927307591.0,
             '买入': 11.81, '卖出': 11.82, '时间戳': '2026-11-05 15:00:00'},
        ])

    def test_eastmoney_enriches_but_does_not_change_suspension_set(self):
        events = [
            event(code='600000'),
            event(code='000001', kind='连续停牌', reason='中国稀土重组'),
        ]
        with patch('stocks.tasks.stock_suspension.is_trading_day', return_value=True):
            result = collect_suspensions(
                trade_date=self.day,
                fetch=lambda: self._frame(),
                eastmoney_events=events,
            )

        self.assertEqual(result['status'], 'success')
        self.assertEqual(result['codes'], ['600000'])
        self.assertEqual(result['eastmoney']['only_eastmoney'], ['000001'])
        self.assertEqual(result['eastmoney']['only_sina'], [])
        self.assertEqual(result['eastmoney']['enriched'], 1)
        row = StockSuspension.objects.get(code='600000', trade_date=self.day)
        self.assertEqual(row.source, StockSuspension.SOURCE_SINA)
        self.assertEqual(row.suspend_reason, '拟筹划重大资产重组')
        # 东财独有的代码没有被写成停牌事实
        self.assertFalse(StockSuspension.objects.filter(code='000001').exists())
        self.assertTrue(
            StockSuspensionSyncRun.objects.filter(
                source=StockSuspensionSyncRun.SOURCE_EASTMONEY_TFP,
            ).exists()
        )

    def test_injected_fetch_does_not_hit_network(self):
        with patch.object(em, 'fetch_events_safe') as fetch, \
                patch('stocks.tasks.stock_suspension.is_trading_day',
                      return_value=True):
            collect_suspensions(
                trade_date=self.day, fetch=lambda: self._frame(),
            )
        fetch.assert_not_called()
        self.assertFalse(
            StockSuspensionSyncRun.objects.filter(
                source=StockSuspensionSyncRun.SOURCE_EASTMONEY_TFP,
            ).exists()
        )


class RegistryCodesTests(TestCase):
    def test_only_confirmed_sources_are_returned(self):
        StockSuspension.objects.create(
            trade_date=DAY, market='sh', code='600000',
            source=StockSuspension.SOURCE_MANUAL,
        )
        self.assertEqual(suspension.registry_codes(DAY), {'600000'})
