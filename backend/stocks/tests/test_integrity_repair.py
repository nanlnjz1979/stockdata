"""巡检修复（补数任务生成）测试。

重点：dry_run 不入队、去重生效、区间计算正确、数据集级 finding 不生成个股任务。

退市股过滤：已确认退市的股票不再交易，行情接口永远抓不到，巡检不能为它
生成补数任务。2026-10-29 巡检为 002680（长生退）生成了
``20200101~20261029`` 的补数任务，此后一直失败重试，把 STOCK_Update 队列
拖到熔断（2026-11-01）。
"""

import json
from datetime import date, datetime
from unittest.mock import patch

from django.test import TestCase

from stocks.models import (
    DelistedStock,
    IntegrityFinding,
    IntegrityRun,
    StockDailyGap,
    StockSuspension,
)
from stocks import integrity_repair


class BuildRepairTasksTests(TestCase):
    def setUp(self):
        self.run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_SUCCESS)
        self.universe_patcher = patch(
            'stocks.integrity_repair._load_known_stock_codes',
            return_value={'600000', '600001', '600010', '600011'},
        )
        self.universe_patcher.start()
        self.addCleanup(self.universe_patcher.stop)

    def _finding(self, code, last_date, severity='warning', status='partial'):
        IntegrityFinding.objects.create(
            run=self.run, code=code, name='X', status=status, severity=severity,
            total_records=1, last_date=last_date, issues='[]',
        )

    def _patch_orm(self, existing=None):
        """把 QtasksOrm 替换成内存记录版，避免测试真的往队列里写任务。"""
        created = []

        class FakeOrm:
            def list_tasks(self, status=None, task_type=None, limit=0):
                return existing or []

            def create_task(self, task_type, task_desc='', task_params='{}',
                            priority=0, status='待处理', task_id=None):
                created.append(json.loads(task_params))
                return 'tid'

        return FakeOrm(), created

    def test_dry_run_does_not_enqueue(self):
        self._finding('600000', '2026-09-20')
        fake, created = self._patch_orm()
        with patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=fake), \
             patch('stocks.trading_calendar.latest_trading_day', return_value=datetime(2026, 9, 30)):
            result = integrity_repair.build_repair_tasks(self.run, dry_run=True)
        self.assertTrue(result['dry_run'])
        self.assertEqual(result['generated'], 1)
        self.assertEqual(created, [])   # 预览不入队

    def test_enqueue_creates_task_with_next_day_start(self):
        self._finding('600000', '2026-09-20')
        fake, created = self._patch_orm()
        with patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=fake), \
             patch('stocks.trading_calendar.latest_trading_day', return_value=datetime(2026, 9, 30)):
            result = integrity_repair.build_repair_tasks(self.run, dry_run=False)
        self.assertEqual(result['generated'], 1)
        self.assertEqual(len(created), 1)
        self.assertEqual(created[0]['code'], '600000')
        self.assertEqual(created[0]['start_date'], '20260921')   # 最后日期 + 1
        self.assertEqual(created[0]['end_date'], '20260930')
        # 补数任务必须让东财优先取数：待补的常是新浪源漏采的历史日线
        self.assertEqual(created[0]['prefer_source'], 'stock_zh_a_hist')

    def test_missing_stock_starts_from_default(self):
        self._finding('600001', '', status='missing', severity='failed')
        fake, created = self._patch_orm()
        with patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=fake), \
             patch('stocks.trading_calendar.latest_trading_day', return_value=datetime(2026, 9, 30)):
            integrity_repair.build_repair_tasks(self.run, dry_run=False)
        self.assertEqual(created[0]['start_date'], integrity_repair._DEFAULT_START)

    def test_duplicate_is_skipped(self):
        self._finding('600000', '2026-09-20')
        # 已存在同 code 同区间的待处理任务
        existing = [{'task_params': json.dumps({
            'code': '600000', 'start_date': '20260921', 'end_date': '20260930',
            'adjust': '', 'prefer_source': 'stock_zh_a_hist',
        })}]
        fake, created = self._patch_orm(existing=existing)
        with patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=fake), \
             patch('stocks.trading_calendar.latest_trading_day', return_value=datetime(2026, 9, 30)):
            result = integrity_repair.build_repair_tasks(self.run, dry_run=False)
        self.assertEqual(result['generated'], 0)
        self.assertEqual(result['skipped_duplicate'], 1)
        self.assertEqual(created, [])

    def test_legacy_task_without_prefer_source_is_not_duplicate(self):
        """旧的重下任务走默认多源，不能挡住新的东财优先补数任务。

        prefer_source 会进入 task_params_key，因此旧任务与新任务被视为不同，
        这正是想要的：旧任务重下大概率又拿新浪空结果，必须再生成一条东财的。
        """
        self._finding('600000', '2026-09-20')
        existing = [{'task_params': json.dumps({
            'code': '600000', 'start_date': '20260921', 'end_date': '20260930',
            'adjust': '',
        })}]
        fake, created = self._patch_orm(existing=existing)
        with patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=fake), \
             patch('stocks.trading_calendar.latest_trading_day', return_value=datetime(2026, 9, 30)):
            result = integrity_repair.build_repair_tasks(self.run, dry_run=False)
        self.assertEqual(result['generated'], 1)
        self.assertEqual(result['skipped_duplicate'], 0)
        self.assertEqual(created[0]['prefer_source'], 'stock_zh_a_hist')

    def test_dataset_finding_not_enqueued(self):
        self._finding('__dataset__', '', status='partial', severity='warning')
        self._finding('600000', '2026-09-20')
        fake, created = self._patch_orm()
        with patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=fake), \
             patch('stocks.trading_calendar.latest_trading_day', return_value=datetime(2026, 9, 30)):
            result = integrity_repair.build_repair_tasks(self.run, dry_run=False)
        self.assertEqual(result['skipped_dataset'], 1)
        self.assertEqual(result['generated'], 1)   # 只有个股被生成

    def test_sw_index_finding_is_not_enqueued(self):
        finding = IntegrityFinding.objects.create(
            run=self.run, code='__dataset__', name='数据集一致性', status='partial',
            severity='warning', total_records=0, last_date='',
            issues=json.dumps([{
                'code': 'sw_index_missing_date',
                'dates': ['2026-11-12', '2026-10-15', '2026-11-12'],
            }]),
        )
        fake, created = self._patch_orm()
        with patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=fake), \
             patch('stocks.trading_calendar.latest_trading_day', return_value=datetime(2026, 11, 20)):
            result = integrity_repair.build_repair_tasks(self.run, dry_run=False)

        self.assertEqual(result['generated'], 0)
        self.assertEqual(created, [])
        self.assertTrue(result['sw_index_repair_required'])
        self.assertEqual(result['sw_index_missing_dates'], ['2026-10-15', '2026-11-12'])

    def test_dataset_codes_outside_stock_universe_are_skipped(self):
        self._finding('__dataset__', '', status='partial', severity='warning')
        finding = self.run.findings.get(code='__dataset__')
        finding.issues = json.dumps([
            {
                'code': 'industry_missing_data',
                'message': '混合代码',
                'codes': ['600010', '110075', '019018'],
            },
        ])
        finding.save(update_fields=['issues'])
        fake, created = self._patch_orm()

        with patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=fake), \
             patch('stocks.trading_calendar.latest_trading_day', return_value=datetime(2026, 9, 30)):
            result = integrity_repair.build_repair_tasks(self.run, dry_run=False)

        self.assertEqual(result['generated'], 1)
        self.assertEqual(result['skipped_non_stock'], 2)
        self.assertEqual([task['code'] for task in created], ['600010'])

    def test_codes_filter(self):
        self._finding('600000', '2026-09-20')
        self._finding('600001', '2026-09-20')
        fake, created = self._patch_orm()
        with patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=fake), \
             patch('stocks.trading_calendar.latest_trading_day', return_value=datetime(2026, 9, 30)):
            result = integrity_repair.build_repair_tasks(self.run, dry_run=False, codes=['600001'])
        self.assertEqual(result['generated'], 1)
        self.assertEqual(created[0]['code'], '600001')

    def test_no_range_skipped(self):
        # 最后日期已是最近交易日 -> 无区间可补
        self._finding('600000', '2026-09-30')
        fake, created = self._patch_orm()
        with patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=fake), \
             patch('stocks.trading_calendar.latest_trading_day', return_value=datetime(2026, 9, 30)):
            result = integrity_repair.build_repair_tasks(self.run, dry_run=False)
        self.assertEqual(result['skipped_no_range'], 1)
        self.assertEqual(result['generated'], 0)


class DatasetFindingRepairTests(TestCase):
    """数据集级 finding 带回的缺失代码也应生成补数任务。"""

    def test_dataset_codes_are_enqueued(self):
        run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_SUCCESS)
        IntegrityFinding.objects.create(
            run=run, code='__dataset__', name='数据集一致性', status='partial',
            severity='warning', total_records=0, last_date='',
            issues=json.dumps([
                {'code': 'industry_missing_data', 'message': '2 只', 'count': 2,
                 'codes': ['600010', '600011']},
            ], ensure_ascii=False),
        )
        created = []

        class FakeOrm:
            def list_tasks(self, status=None, task_type=None, limit=0):
                return []

            def create_task(self, task_type, task_desc='', task_params='{}',
                            priority=0, status='待处理', task_id=None):
                created.append(json.loads(task_params))
                return 'tid'

        with patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=FakeOrm()), \
             patch('stocks.integrity_repair._load_known_stock_codes',
                   return_value={'600010', '600011'}), \
             patch('stocks.trading_calendar.latest_trading_day', return_value=datetime(2026, 9, 30)):
            result = integrity_repair.build_repair_tasks(run, dry_run=False)

        self.assertEqual(result['generated'], 2)
        self.assertEqual({c['code'] for c in created}, {'600010', '600011'})
        # 无历史数据 -> 从默认起点补
        self.assertEqual(created[0]['start_date'], integrity_repair._DEFAULT_START)


class StartForFindingTests(TestCase):
    """补数起始日：中段缺口从缺口起点重下，否则取最后日期次日。"""

    def test_gap_uses_earliest_missing_date(self):
        run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_SUCCESS)
        f = IntegrityFinding.objects.create(
            run=run, code='600000', name='A', status='partial', severity='warning',
            total_records=1, last_date='2026-09-30',
            issues=json.dumps([{'code': 'date_gap', 'message': 'x',
                                'dates': ['2026-09-10', '2026-09-11']}]),
        )
        self.assertEqual(integrity_repair._start_for_finding(f), '20260910')

    def test_no_gap_uses_next_day(self):
        run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_SUCCESS)
        f = IntegrityFinding.objects.create(
            run=run, code='600000', name='A', status='partial', severity='warning',
            total_records=1, last_date='2026-09-20', issues='[]',
        )
        self.assertEqual(integrity_repair._start_for_finding(f), '20260921')

    def test_suspended_gap_is_also_a_start_candidate(self):
        """弱推断的「停牌日」可能其实是数据缺口，修复要从那里开始。"""
        run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_SUCCESS)
        f = IntegrityFinding.objects.create(
            run=run, code='600000', name='A', status='suspended', severity='warning',
            total_records=1, last_date='2026-09-30',
            issues=json.dumps([{'code': 'suspended_gap', 'message': 'x',
                                'dates': ['2026-09-10', '2026-09-11']}]),
        )
        self.assertEqual(integrity_repair._start_for_finding(f), '20260910')

    def test_no_history_uses_default(self):
        run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_SUCCESS)
        f = IntegrityFinding.objects.create(
            run=run, code='600000', name='A', status='missing', severity='failed',
            total_records=0, last_date='', issues='[]',
        )
        self.assertEqual(integrity_repair._start_for_finding(f), integrity_repair._DEFAULT_START)


class RecommendationsTests(TestCase):
    """数据集级里非个股可修的问题，应给出人工操作建议。"""

    def test_adjustment_and_future_recommendations(self):
        run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_SUCCESS)
        IntegrityFinding.objects.create(
            run=run, code='__dataset__', name='数据集一致性', status='partial',
            severity='failed', total_records=0, last_date='',
            issues=json.dumps([
                {'code': 'adjustment_coverage_short', 'message': 'x'},
                {'code': 'future_data', 'message': 'y'},
            ]),
        )

        class FakeOrm:
            def list_tasks(self, status=None, task_type=None, limit=0):
                return []

            def create_task(self, *a, **k):
                return 'tid'

        with patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=FakeOrm()), \
             patch('stocks.trading_calendar.latest_trading_day', return_value=datetime(2026, 9, 30)):
            result = integrity_repair.build_repair_tasks(run, dry_run=True)

        self.assertIn('update_adjust_factors', result['recommendations'])
        self.assertIn('drop_future_data', result['recommendations'])


class DelistedStockSkippedTests(TestCase):
    """巡检不能为已确认退市的股票生成补数任务。

    退市股不再交易，东财/腾讯/新浪都不再返回它们的行情，补数任务永远抓不到，
    只会失败并被重试机制捡回来重入队，把队列拖到熔断。2026-10-29 巡检为
    002680（长生退）生成了 20200101~20261029 的补数任务，此后一直失败重试。
    """

    def setUp(self):
        self.run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_SUCCESS)
        self.delisted = DelistedStock.objects.create(
            code='600000',
            name='退市样本',
            market='sh',
            status=DelistedStock.STATUS_CONFIRMED,
            last_trade_date=date(2026, 8, 20),
            delist_date=date(2026, 8, 28),
            reason=DelistedStock.REASON_OTHER,
            note='交易所终止上市',
            evidence_url='https://www.sse.com.cn/assortment/stock/list/delisting/',
            created_by='tester',
            updated_by='tester',
        )

    def _finding(self, code, last_date='2026-09-20'):
        IntegrityFinding.objects.create(
            run=self.run, code=code, name='X', status='partial', severity='warning',
            total_records=1, last_date=last_date, issues='[]',
        )

    def _patch_orm(self):
        created = []

        class FakeOrm:
            def list_tasks(self, status=None, task_type=None, limit=0):
                return []

            def create_task(self, task_type, task_desc='', task_params='{}',
                            priority=0, status='待处理', task_id=None):
                created.append(json.loads(task_params))
                return 'tid'

        return FakeOrm(), created

    def _run(self, fake, dry_run=False):
        with patch('stocks.integrity_repair._load_known_stock_codes',
                   return_value={'600000', '600001'}), \
             patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=fake), \
             patch('stocks.trading_calendar.latest_trading_day',
                   return_value=datetime(2026, 9, 30)):
            return integrity_repair.build_repair_tasks(self.run, dry_run=dry_run)

    def test_confirmed_delisted_stock_is_not_repaired(self):
        self._finding('600000')
        fake, created = self._patch_orm()

        result = self._run(fake)

        self.assertEqual(result['generated'], 0)
        self.assertEqual(created, [])
        self.assertEqual(result['skipped_delisted'], 1)

    def test_pending_delisted_status_is_still_repaired(self):
        """待核验（pending）不排除：可能误登记，误排除会漏掉真实缺口。"""
        DelistedStock.objects.filter(code='600000').update(
            status=DelistedStock.STATUS_PENDING)
        self._finding('600000')
        fake, created = self._patch_orm()

        result = self._run(fake)

        self.assertEqual(result['generated'], 1)
        self.assertEqual(len(created), 1)
        self.assertEqual(created[0]['code'], '600000')

    def test_normal_stock_is_still_repaired(self):
        self._finding('600001')
        fake, created = self._patch_orm()

        result = self._run(fake)

        self.assertEqual(result['generated'], 1)
        self.assertEqual(len(created), 1)
        self.assertEqual(created[0]['code'], '600001')


class SuspendedStockSkippedTests(TestCase):
    """停牌股补数任务必然抓不到数据，不能入队。

    当前仍停牌的股票要等复牌后下一轮巡检再报、再修；区间内缺失日全为停牌的
    同样没有可补的交易日。部分停牌则从第一个非停牌缺失日开始。
    """

    D1 = date(2026, 9, 21)
    D2 = date(2026, 9, 22)
    D3 = date(2026, 9, 23)

    def setUp(self):
        self.run = IntegrityRun.objects.create(
            trigger='manual', status=IntegrityRun.STATUS_SUCCESS,
        )
        IntegrityFinding.objects.create(
            run=self.run, code='600000', name='X', status='partial',
            severity='warning', total_records=1, last_date='2026-09-20',
            issues='[]',
        )

    def _suspend(self, *days, code='600000'):
        for day in days:
            StockSuspension.objects.create(
                trade_date=day, market='sh', code=code,
                source=StockSuspension.SOURCE_SINA,
            )

    def _patch_orm(self):
        created = []

        class FakeOrm:
            def list_tasks(self, status=None, task_type=None, limit=0):
                return []

            def create_task(self, task_type, task_desc='', task_params='{}',
                            priority=0, status='待处理', task_id=None):
                created.append(json.loads(task_params))
                return 'tid'

        return FakeOrm(), created

    def _run(self, fake, trading_days):
        with patch('stocks.integrity_repair._load_known_stock_codes',
                   return_value={'600000'}), \
             patch('stocks.tasks.tasksOrm.QtasksOrm.get_instance', return_value=fake), \
             patch('stocks.integrity_repair._trading_days_between',
                   return_value=list(trading_days)), \
             patch('stocks.trading_calendar.latest_trading_day',
                   return_value=datetime(2026, 9, 30)):
            return integrity_repair.build_repair_tasks(self.run, dry_run=False)

    def test_all_missing_days_suspended_is_skipped(self):
        self._suspend(self.D1, self.D2)
        fake, created = self._patch_orm()

        result = self._run(fake, [self.D1, self.D2])

        self.assertEqual(result['skipped_suspended'], 1)
        self.assertEqual(result['generated'], 0)
        self.assertEqual(created, [])

    def test_currently_suspended_is_skipped(self):
        self._suspend(date(2026, 9, 30))
        fake, created = self._patch_orm()

        result = self._run(fake, [self.D1, self.D2])

        self.assertEqual(result['skipped_suspended'], 1)
        self.assertEqual(created, [])

    def test_partial_suspension_starts_from_first_clean_day(self):
        self._suspend(self.D1, self.D2)
        fake, created = self._patch_orm()

        result = self._run(fake, [self.D1, self.D2, self.D3])

        self.assertEqual(result['skipped_suspended'], 0)
        self.assertEqual(result['generated'], 1)
        self.assertEqual(created[0]['start_date'], '20260923')

    def test_stock_without_suspension_keeps_original_start(self):
        fake, created = self._patch_orm()

        result = self._run(fake, [self.D1, self.D2, self.D3])

        self.assertEqual(result['generated'], 1)
        self.assertEqual(created[0]['start_date'], '20260921')

    def test_weak_gap_inference_does_not_block_repair(self):
        """行情缺口（弱证据）分不清停牌与数据缺口，不能挡住修复。

        2026-11-08 起这类行只存在于 ``StockDailyGap``，停牌事实表已不再收它。
        """
        for day in (self.D1, self.D2):
            StockDailyGap.objects.create(
                trade_date=day, market='sh', code='600000',
                evidence='{"kind": "gap"}',
            )
        fake, created = self._patch_orm()

        result = self._run(fake, [self.D1, self.D2, self.D3])

        self.assertEqual(result['skipped_suspended'], 0)
        self.assertEqual(result['generated'], 1)
        self.assertEqual(created[0]['start_date'], '20260921')
