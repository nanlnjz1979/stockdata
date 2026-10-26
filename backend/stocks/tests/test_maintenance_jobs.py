"""维护任务调度入口：申万分类。

财务数据与指数成分已改成队列任务（见 test_csv_update_tasks.py），这里只剩申万
分类。重点验证两件事：任务内部只在周六真跑、失败如实返回 ``failed: ...``
（否则调度器会把它记成成功）。
"""

from datetime import datetime
from unittest.mock import patch

from django.test import SimpleTestCase

from stocks.tasks import maintenance_jobs


class _Response:
    """最小化的 DRF Response 替身：任务只读 status_code 与 data。"""

    def __init__(self, status_code=200, data=None):
        self.status_code = status_code
        self.data = data or {}


class _FakeView:
    def __init__(self, response):
        self._response = response

    def post(self, request):
        return self._response


class SwClassificationJobTests(SimpleTestCase):
    def test_skips_on_weekday(self):
        with patch.object(maintenance_jobs, '_is_saturday', return_value=False):
            outcome = maintenance_jobs.sw_classification_job()
        self.assertIn('skipped', outcome)

    def test_reports_done(self):
        generate = _FakeView(_Response(200, {'success': True}))
        sync = _FakeView(_Response(200, {'success': True, 'data': {
            'stock_count': 4800, 'empty_count': 2,
        }}))
        with patch.object(maintenance_jobs, '_is_saturday', return_value=True), \
             patch('views.sw_industry_api.SWIndustryDataAPI', return_value=generate), \
             patch('views.sw_industry_api.SWIndustryStocksSyncAPI', return_value=sync):
            outcome = maintenance_jobs.sw_classification_job()
        self.assertTrue(outcome.startswith('done'))
        self.assertIn('4800', outcome)

    def test_stops_when_generate_fails(self):
        generate = _FakeView(_Response(500, {'message': '抓取失败'}))
        sync = _FakeView(_Response(200, {}))
        with patch.object(maintenance_jobs, '_is_saturday', return_value=True), \
             patch('views.sw_industry_api.SWIndustryDataAPI', return_value=generate), \
             patch('views.sw_industry_api.SWIndustryStocksSyncAPI', return_value=sync) as sync_cls:
            outcome = maintenance_jobs.sw_classification_job()
        self.assertTrue(outcome.startswith('failed'))
        # 分类没更新成功就不该继续同步成分股（会拿旧行业清单去抓）
        sync_cls.assert_not_called()

    def test_reports_sync_failure(self):
        generate = _FakeView(_Response(200, {'success': True}))
        sync = _FakeView(_Response(500, {'message': '同步失败'}))
        with patch.object(maintenance_jobs, '_is_saturday', return_value=True), \
             patch('views.sw_industry_api.SWIndustryDataAPI', return_value=generate), \
             patch('views.sw_industry_api.SWIndustryStocksSyncAPI', return_value=sync):
            outcome = maintenance_jobs.sw_classification_job()
        self.assertTrue(outcome.startswith('failed'))


class ScheduleRegistrationTests(SimpleTestCase):
    """申万分类必须真的登记进调度表，否则等于没加。"""

    def test_builtin_schedules_contain_maintenance_jobs(self):
        from stocks.tasks.scheduler import BUILTIN_SCHEDULES

        entries = {name: func for name, func, _ in BUILTIN_SCHEDULES}
        self.assertEqual(
            entries.get('SW_CLASSIFICATION_SYNC'),
            'stocks.tasks.maintenance_jobs:sw_classification_job',
        )

    def test_csv_pipelines_are_config_jobs_not_builtin(self):
        # 复权因子 / 财务数据 / 指数成分已改成「生成任务入队」，不能再有内置计划
        # 直接跑线程，否则两套链路会重复抓同一批数据。
        from stocks.tasks.scheduler import BUILTIN_SCHEDULES
        from stocks.schedule_configs import DEFAULT_CONFIGS

        names = {name for name, _, _ in BUILTIN_SCHEDULES}
        for obsolete in ('ADJUST_FACTOR_SYNC', 'FINANCIAL_DATA_SYNC', 'INDEX_COMPONENTS_SYNC'):
            self.assertNotIn(obsolete, names)
        for config_id in ('ADJUST_FACTOR_Update', 'FINANCIAL_DATA_Update', 'INDEX_COMPONENTS_Update'):
            self.assertIn(config_id, DEFAULT_CONFIGS)

    def test_saturday_gate(self):
        self.assertTrue(maintenance_jobs._is_saturday(datetime(2026, 10, 24, 9, 0)))
        self.assertFalse(maintenance_jobs._is_saturday(datetime(2026, 10, 21, 9, 0)))
