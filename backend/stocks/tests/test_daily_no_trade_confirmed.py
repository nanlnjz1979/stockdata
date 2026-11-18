"""抓取器「可信源确认无成交」语义测试。

2026-11-02 事故：东财 push2his 整体不可达时，停牌股呈现
「新浪空 + 腾讯空 + 东财报错」，任务被误判成失败；而若不加区分地放行
所有空表，又会重演 2026-10-29 事故（正常在市股票被新浪返空后静默漏数）。

这里锁定三条规则：
1. 可信源（腾讯）确认空 + 其它源报错 → 按无成交处理，并置 no_trade_confirmed；
2. 可信源确认空 + 无任何源报错 → 同样按无成交处理（原有行为不变）；
3. 只有非可信源返空、其余源报错 → 维持报错，不得静默放行（防 10-29 事故）。
"""

import json
from contextlib import ExitStack
from unittest.mock import MagicMock, patch

import pandas as pd
from django.test import SimpleTestCase

from global_config.data_fetch import AkshareFetcher, DataFetchError

SOURCE_SINA = "stock_zh_a_daily"
SOURCE_HIST = "stock_zh_a_hist"
SOURCE_TX = "stock_zh_a_hist_tx"


def _empty_frame():
    """空结果。各源统一用带列名的空表，避免归一化阶段因缺列报错。"""
    return pd.DataFrame(columns=["date", "open", "close", "high", "low", "volume"])


def _tencent_frame():
    """腾讯源的非空结果：规范列名。"""
    return pd.DataFrame({
        "date": [pd.Timestamp("2026-10-28").date()],
        "open": [51.0],
        "close": [51.8],
        "high": [52.1],
        "low": [50.9],
        "volume": [130731.0],
    })


class NoTradeConfirmedTests(SimpleTestCase):
    """fetch_stock_daily 的空/错组合判定。"""

    def _run(self, source_results):
        """按 source_results 依次驱动三个源。

        source_results 为 {源名: DataFrame 或 Exception}。返回
        (异常或 None, 结果或 None, fetcher, 被调用过的源名列表)。
        """
        calls = []

        def make_source(name):
            def source(**kwargs):
                calls.append(name)
                outcome = source_results[name]
                if isinstance(outcome, Exception):
                    raise outcome
                return outcome
            return source

        ak = MagicMock()

        def fake_hist(**kwargs):
            calls.append(SOURCE_HIST)
            outcome = source_results[SOURCE_HIST]
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

        ak.stock_zh_a_hist = fake_hist
        fetcher = AkshareFetcher(ak=ak)

        def fake_order(sources):
            """固定源顺序，避免随机权重导致用例不确定。源是三元组。"""
            by_name = {item[0]: item for item in sources}
            return [by_name[name] for name in (SOURCE_SINA, SOURCE_HIST, SOURCE_TX)]

        with ExitStack() as stack:
            stack.enter_context(
                patch("global_config.data_fetch.weighted_source_order", side_effect=fake_order)
            )
            # 绕开重试退避，让测试直接观察单次调用结果
            stack.enter_context(
                patch.object(
                    AkshareFetcher, "_retry_wrapper",
                    side_effect=lambda func, **kw: func(**kw),
                )
            )
            stack.enter_context(
                patch("global_config.data_fetch._fetch_sina_daily_isolated",
                      side_effect=make_source(SOURCE_SINA))
            )
            stack.enter_context(
                patch("global_config.data_fetch._fetch_tencent_daily",
                      side_effect=make_source(SOURCE_TX))
            )
            stack.enter_context(
                patch.object(AkshareFetcher, "is_available", return_value=True)
            )
            try:
                result = fetcher.fetch_stock_daily(
                    code="002827",
                    start_date="20261024",
                    end_date="20261028",
                    adjust="",
                )
                return None, result, fetcher, calls
            except DataFetchError as exc:
                return exc, None, fetcher, calls

    def test_trusted_source_empty_with_other_error_is_no_trade(self):
        """腾讯空 + 东财报错 + 新浪空 → 判无成交，不抛错。"""
        err, result, fetcher, calls = self._run({
            SOURCE_SINA: _empty_frame(),
            SOURCE_HIST: ConnectionError("Connection aborted"),
            SOURCE_TX: _empty_frame(),
        })

        self.assertIsNone(err, f"不应抛错，实际 {err}")
        self.assertTrue(result.empty)
        self.assertTrue(fetcher.no_trade_confirmed)
        # 三个源都要尝试过，不能因为前两个失败就跳过可信源
        self.assertIn(SOURCE_TX, calls)

    def test_trusted_source_empty_without_any_error_stays_no_trade(self):
        """所有源都返回空（无报错）→ 判无成交，不抛错。

        可信源（腾讯）明确返回空就足以认定「区间内确实零成交」，与其它源
        是否报错无关。2026-11-06 起统一按此判定：停牌股在新浪/东财同时
        不可达时呈现「腾讯空 + 其余源报错」，若仍按报错处理，这些票会
        每天生成一条注定失败的任务并反复重试。
        """
        err, result, fetcher, _ = self._run({
            SOURCE_SINA: _empty_frame(),
            SOURCE_HIST: _empty_frame(),
            SOURCE_TX: _empty_frame(),
        })

        self.assertIsNone(err)
        self.assertTrue(result.empty)
        # 腾讯明确返空 → 确认无成交
        self.assertTrue(fetcher.no_trade_confirmed)

    def test_only_untrusted_source_empty_keeps_error(self):
        """只有非可信源返空、其余报错 → 必须继续报错（防 2026-10-29 静默漏数）。"""
        err, result, fetcher, calls = self._run({
            SOURCE_SINA: _empty_frame(),
            SOURCE_HIST: ConnectionError("Connection aborted"),
            SOURCE_TX: ConnectionError("Connection aborted"),
        })

        self.assertIsNotNone(err, "可信源不可用时必须报错，不得静默放行")
        self.assertFalse(fetcher.no_trade_confirmed)

    def test_trusted_source_data_wins_over_error(self):
        """腾讯返回数据 → 正常返回数据，不受其它源报错影响。"""
        err, result, fetcher, _ = self._run({
            SOURCE_SINA: ConnectionError("Connection aborted"),
            SOURCE_HIST: ConnectionError("Connection aborted"),
            SOURCE_TX: _tencent_frame(),
        })

        self.assertIsNone(err)
        self.assertFalse(result.empty)
        self.assertFalse(fetcher.no_trade_confirmed)


class CallerGuardTests(SimpleTestCase):
    """调用方护栏：可信源确认无成交时不得再判成失败。

    ``_empty_result_is_suspicious`` 依赖「无成交名单」判断，而该名单表
    2026-11-02 实测几乎是空的（仅 1 行），靠名单识别不出停牌。因此抓取器
    给出 no_trade_confirmed 后，调用方必须直接放行，否则停牌股仍会被判失败。
    """

    def _run_task(self, no_trade_confirmed):
        """跑一次增量任务执行，返回 (返回值, 护栏是否被调用, 记录的失败原因)。"""
        from stocks.tasks.incremental_update import IncrementalUpdateTask

        # run() 内部自行实例化 AkshareFetcher，这里替换类本身来控制返回值。
        fetcher = MagicMock()
        fetcher.no_trade_confirmed = no_trade_confirmed
        # 抓取器返回空表（停牌：无任何成交）
        fetcher.fetch_stock_daily.return_value = pd.DataFrame(
            columns=["date", "open", "close", "high", "low", "volume"]
        )

        task = IncrementalUpdateTask(MagicMock())
        errors = []
        task.record_error = lambda message: errors.append(message)

        with patch(
            "stocks.tasks.incremental_update._empty_result_is_suspicious",
            return_value=True,
        ) as guard:
            with patch(
                "stocks.tasks.incremental_update.is_a_share_code", return_value=True
            ):
                with patch(
                    "stocks.tasks.incremental_update._previous_close", return_value=10.0
                ):
                    with patch(
                        "stocks.tasks.incremental_update.AkshareFetcher",
                        return_value=fetcher,
                    ):
                        result = task.run(
                            conn=None,
                            params_str=json.dumps({
                                "code": "002827",
                                "start_date": "20261024",
                                "end_date": "20261028",
                                "adjust": "",
                            }),
                        )

        return result, guard.called, errors

    def test_trusted_no_trade_is_not_treated_as_failure(self):
        """可信源确认无成交 → 不判失败，也不去查可疑护栏。"""
        result, guard_called, errors = self._run_task(no_trade_confirmed=True)

        self.assertTrue(result, "停牌应按「无新数据」正常跳过，而不是失败")
        self.assertFalse(guard_called, "可信源已确认无成交，不应再走可疑护栏")
        self.assertEqual(errors, [], f"不应记录失败原因，实际 {errors}")

    def test_guard_still_applies_without_confirmation(self):
        """没有 no_trade_confirmed 时，护栏仍生效（防漏数的老行为不变）。"""
        result, guard_called, errors = self._run_task(no_trade_confirmed=False)

        self.assertFalse(result, "护栏判定可疑时必须判失败")
        self.assertTrue(guard_called, "无确认标记时护栏必须被调用")
        self.assertTrue(errors, "失败原因应被记录")
