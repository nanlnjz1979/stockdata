"""停牌名单在数据更新页的可见契约。"""

from datetime import date
from pathlib import Path
from unittest.mock import patch

from django.conf import settings
from django.test import SimpleTestCase, TestCase
from rest_framework.test import APIRequestFactory

from stocks.models import StockSuspension
from views.views import UpdateStatusView, _suspension_status_summary


FRONTEND_DIR = Path(settings.BASE_DIR).parent / 'frontend'


class SuspensionStatusPanelTests(SimpleTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.html = (FRONTEND_DIR / 'index.html').read_text(encoding='utf-8')
        cls.js = (FRONTEND_DIR / 'js' / 'status-update.js').read_text(encoding='utf-8')

    def test_panel_exposes_suspension_evidence(self):
        for element_id in (
            'suspensionStatusCard',
            'suspensionStatusDate',
            'suspensionStatusCount',
            'suspensionStatusCodes',
            'suspensionStatusSync',
        ):
            with self.subTest(element_id=element_id):
                self.assertIn(f'id="{element_id}"', self.html)
        self.assertIn('下载任务将跳过', self.html)

    def test_renderer_reads_status_and_supports_manual_sync(self):
        for token in (
            'function renderSuspensionStatus',
            'data.suspension',
            'd.suspension',
            'api/stocks/suspension/sync',
            'api/stocks/suspension${query}',
            'trade_date=${encodeURIComponent(tradeDate)}',
            'suspensionSyncBtn.addEventListener',
        ):
            with self.subTest(token=token):
                self.assertIn(token, self.js)

    def test_incremental_preview_shows_suspended_skip_count(self):
        """网页确认框必须展示生成时实际跳过的停牌股数量。"""
        self.assertIn('跳过·停牌', self.js)
        self.assertIn('preview.skipped_suspended', self.js)


class UpdateStatusSuspensionTests(TestCase):
    def test_summary_returns_latest_registered_suspensions(self):
        day = date(2026, 11, 6)
        StockSuspension.objects.create(
            trade_date=day, market='sh', code='688121',
            name='*ST卓然', source=StockSuspension.SOURCE_SINA,
        )

        with patch('stocks.trading_calendar.latest_trading_day',
                   return_value=day):
            summary = _suspension_status_summary()

        self.assertEqual(summary['tradeDate'], day.isoformat())
        self.assertEqual(summary['count'], 1)
        self.assertEqual(summary['codes'], ['688121'])

    def test_status_response_includes_latest_trading_day_suspensions(self):
        day = date(2026, 11, 6)
        StockSuspension.objects.create(
            trade_date=day, market='sh', code='688121',
            name='*ST卓然', source=StockSuspension.SOURCE_SINA,
        )
        request = APIRequestFactory().get('/api/stocks/update/status')

        with patch('db.db_pool.get_conn', return_value=None), \
                patch('db.db_pool.put_conn'), \
                patch('db.db_pool.get_pool_stats', return_value={}), \
                patch('global_config.stock_info.StockInfo.get_stock_count',
                      return_value=5578), \
                patch('views.restore_backup.latest_load_job', return_value={}), \
                patch('views.restore_backup.pending_load_summary', return_value={}), \
                patch('stocks.trading_calendar.latest_trading_day',
                      return_value=day):
            response = UpdateStatusView.as_view()(request)

        self.assertEqual(response.status_code, 200)
        suspension = response.data['suspension']
        self.assertEqual(suspension['tradeDate'], day.isoformat())
        self.assertEqual(suspension['count'], 1)
        self.assertEqual(suspension['codes'], ['688121'])
