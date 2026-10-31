"""数据源重试退避。

``RemoteDisconnected`` 基本是并发触发的限流，固定 1 秒重试等于继续压同一个
目标；这里锁住「退避时间随重试次数递增」的行为。
"""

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
        # 退避封顶 8 秒，外加最多 0.4 秒抖动
        self.assertLessEqual(max(delays), 8.4)
