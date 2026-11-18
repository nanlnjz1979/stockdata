"""数据源重试退避。

``RemoteDisconnected`` 基本是并发触发的限流，固定 1 秒重试等于继续压同一个
目标；这里锁住「退避时间随重试次数递增」的行为。
"""

import pandas as pd
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase

from global_config.data_fetch import AkshareFetcher


class RetryBackoffTests(SimpleTestCase):
    def test_retry_delays_grow_exponentially(self):
        fetcher = AkshareFetcher(max_retries=3, retry_delay=1.0, ak=MagicMock())
        failing = MagicMock(side_effect=RuntimeError("RemoteDisconnected"))

        with patch("global_config.data_fetch.time.sleep") as sleep:
            with self.assertRaises(Exception):
                fetcher._retry_wrapper(failing, _log_final=False)

        delays = [call.args[0] for call in sleep.call_args_list]
        self.assertEqual(len(delays), 3)
        self.assertLess(delays[0], delays[1])
        self.assertLess(delays[1], delays[2])
        # 退避封顶 8 秒（网络类为 12 秒），外加最多 0.4 秒抖动
        self.assertLessEqual(max(delays), 8.4)

    def test_network_faults_start_with_longer_backoff(self):
        """SSL 断连/限流类错误从 2 秒起步，普通解析错误仍按 retry_delay。"""
        for message, expected in (
            ("SSLEOFError(8, 'EOF occurred in violation of protocol')", 2.0),
            ("plain parse error", 1.0),
        ):
            with self.subTest(message=message):
                fetcher = AkshareFetcher(max_retries=1, retry_delay=1.0, ak=MagicMock())
                failing = MagicMock(side_effect=RuntimeError(message))

                with patch("global_config.data_fetch.time.sleep") as sleep, \
                        patch("global_config.data_fetch.random.uniform", return_value=0):
                    with self.assertRaises(Exception):
                        fetcher._retry_wrapper(failing, _log_final=False)

                self.assertEqual(sleep.call_args_list[0].args[0], expected)


class IndexComponentsSourceStatusTests(SimpleTestCase):
    """区分「该指数确实没有成份」与「数据源故障」，避免把有效指数误跳过。"""

    def _fetcher(self, primary, fallback):
        ak = MagicMock()
        ak.index_stock_cons_csindex.side_effect = primary
        ak.index_stock_cons.side_effect = fallback
        return AkshareFetcher(max_retries=0, ak=ak)

    def test_empty_primary_falls_back_to_sina(self):
        frame = pd.DataFrame({'品种代码': ['000001'], '品种名称': ['平安银行']})
        fetcher = self._fetcher(lambda symbol: pd.DataFrame(), lambda symbol: frame)

        rows, failure_kind, error = fetcher.fetch_index_stock_cons_with_status('000300')

        self.assertEqual([row['code'] for row in rows], ['000001'])
        self.assertIsNone(failure_kind)
        self.assertEqual(error, '')
        fetcher.ak.index_stock_cons.assert_called_once_with(symbol='000300')

    def test_both_sources_empty_is_no_components(self):
        fetcher = self._fetcher(
            lambda symbol: pd.DataFrame(),
            lambda symbol: pd.DataFrame(),
        )

        rows, failure_kind, error = fetcher.fetch_index_stock_cons_with_status('480003')

        self.assertEqual(rows, [])
        self.assertEqual(failure_kind, 'NO_COMPONENTS')
        self.assertIn('480003', error)

    def test_both_sources_raise_is_source_error_with_real_code(self):
        fetcher = self._fetcher(
            lambda symbol: (_ for _ in ()).throw(RuntimeError('csindex 不可用')),
            lambda symbol: (_ for _ in ()).throw(RuntimeError('sina 不可用')),
        )

        rows, failure_kind, error = fetcher.fetch_index_stock_cons_with_status('480003')

        self.assertEqual(rows, [])
        self.assertEqual(failure_kind, 'SOURCE_ERROR')
        self.assertIn('480003', error)
        self.assertIn('csindex 不可用', error)
        self.assertIn('sina 不可用', error)

    def test_unsupported_index_parse_errors_are_no_components(self):
        fetcher = self._fetcher(
            lambda symbol: (_ for _ in ()).throw(ValueError(
                'Excel file format cannot be determined, you must specify an engine manually.')),
            lambda symbol: (_ for _ in ()).throw(AttributeError(
                "'NoneType' object has no attribute 'find'")),
        )

        rows, failure_kind, error = fetcher.fetch_index_stock_cons_with_status('399416')

        self.assertEqual(rows, [])
        self.assertEqual(failure_kind, 'NO_COMPONENTS')
        self.assertIn('399416', error)
