"""申万指数更新接口（sw_index_api）测试。

薄封装 `stocks/tasks/sw_akshare_update`，这里只验证路由行为与参数透传，
真实抓取逻辑不在本层测试范围。
"""

from datetime import date
from unittest.mock import patch

from django.test import SimpleTestCase
from rest_framework.test import APIRequestFactory

from views.sw_index_api import (
    SWIndexUpdateStartView,
    SWIndexUpdateStatusView,
    SWIndexUpdateStopView,
)


class SWIndexApiTests(SimpleTestCase):
    def setUp(self):
        self.factory = APIRequestFactory()

    def test_start_returns_started_flag(self):
        request = self.factory.post('/stocks/sw/index/update', {}, format='json')
        with patch('views.sw_index_api.sw_akshare_update.start_update',
                   return_value={'started': True, 'message': '已启动'}) as start:
            response = SWIndexUpdateStartView.as_view()(request)

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data['success'])
        self.assertTrue(response.data['started'])
        start.assert_called_once_with(None, None)

    def test_start_passes_explicit_range(self):
        request = self.factory.post(
            '/stocks/sw/index/update',
            {'start': '2021-01-01', 'end': '2021-01-31'},
            format='json',
        )
        with patch('views.sw_index_api.sw_akshare_update.start_update',
                   return_value={'started': True}) as start:
            SWIndexUpdateStartView.as_view()(request)

        start.assert_called_once_with(date(2021, 1, 1), date(2021, 1, 31))

    def test_start_accepts_start_in_query_string(self):
        # 前端用不带请求体的「简单请求」提交，起点只能放查询串（避免 CORS 预检）
        request = self.factory.post('/stocks/sw/index/update?start=2020-05-01')
        with patch('views.sw_index_api.sw_akshare_update.start_update',
                   return_value={'started': True}) as start:
            SWIndexUpdateStartView.as_view()(request)

        start.assert_called_once_with(date(2020, 5, 1), None)

    def test_start_reports_not_started(self):
        request = self.factory.post('/stocks/sw/index/update', {}, format='json')
        with patch('views.sw_index_api.sw_akshare_update.start_update',
                   return_value={'started': False, 'message': '已有更新在进行中'}):
            response = SWIndexUpdateStartView.as_view()(request)

        self.assertEqual(response.status_code, 200)
        self.assertFalse(response.data['success'])
        self.assertEqual(response.data['message'], '已有更新在进行中')

    def test_status_returns_state(self):
        request = self.factory.get('/stocks/sw/index/status')
        with patch('views.sw_index_api.sw_akshare_update.get_state',
                   return_value={'running': True, 'rows': 10}):
            response = SWIndexUpdateStatusView.as_view()(request)

        self.assertTrue(response.data['success'])
        self.assertEqual(response.data['data']['rows'], 10)

    def test_stop(self):
        request = self.factory.post('/stocks/sw/index/stop')
        with patch('views.sw_index_api.sw_akshare_update.stop_update',
                   return_value={'stopped': True, 'message': '已请求停止'}):
            response = SWIndexUpdateStopView.as_view()(request)

        self.assertTrue(response.data['success'])
        self.assertTrue(response.data['stopped'])
