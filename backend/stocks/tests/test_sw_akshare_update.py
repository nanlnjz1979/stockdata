"""申万指数更新的空表增量范围与数据源请求保护。"""

import sys
import csv
import os
import tempfile
from datetime import date, datetime
from types import ModuleType
from unittest.mock import Mock, patch

from django.conf import settings
from django.test import SimpleTestCase

from stocks.tasks import sw_akshare_update


class EmptySwIndexRangeTests(SimpleTestCase):
    def test_empty_clickhouse_datetime_uses_default_backfill_start(self):
        class EmptyTable:
            def __init__(self):
                self.query = None

            def execute(self, query):
                self.query = query
                return [(None,)]

        conn = EmptyTable()
        with patch.object(sw_akshare_update, "get_conn", return_value=conn), \
             patch.object(sw_akshare_update, "put_conn"):
            start, end = sw_akshare_update._resolve_range(None, date(2026, 10, 6))

        self.assertEqual(start, date(2021, 1, 1))
        self.assertEqual(end, date(2026, 10, 6))
        # 按指数取 max，再取最小：落后的指数会把自己的缺口重新拉一遍
        self.assertIn("maxOrNull(date)", conn.query)
        self.assertIn("minOrNull(last_date)", conn.query)


class StartGapRepairTests(SimpleTestCase):
    def test_start_gap_repair_passes_explicit_dates_to_background_run(self):
        captured = {}

        def fake_run(start, end, repair_gaps=True, repair_dates=None):
            captured.update({
                'start': start,
                'end': end,
                'repair_gaps': repair_gaps,
                'repair_dates': repair_dates,
            })

        with sw_akshare_update._lock:
            sw_akshare_update._state.update({'running': False, 'stopping': False})
        with patch.object(sw_akshare_update, '_run', side_effect=fake_run):
            result = sw_akshare_update.start_gap_repair(['2026-10-15'])
            thread = sw_akshare_update._thread
            thread.join(timeout=1)

        self.assertTrue(result['started'])
        self.assertEqual(result['dates'], ['2026-10-15'])
        self.assertEqual(captured['start'], date(2026, 10, 15))
        self.assertEqual(captured['end'], date(2026, 10, 15))
        self.assertEqual(captured['repair_dates'], [date(2026, 10, 15)])

    def test_start_gap_repair_does_not_duplicate_running_update(self):
        with sw_akshare_update._lock:
            sw_akshare_update._state.update({'running': True, 'stopping': False})
        try:
            result = sw_akshare_update.start_gap_repair(['2026-10-15'])
        finally:
            with sw_akshare_update._lock:
                sw_akshare_update._state.update({'running': False, 'stopping': False})

        self.assertFalse(result['started'])
        self.assertIn('已有更新', result['message'])

    def test_start_follows_most_lagging_index(self):
        class Lagging:
            def execute(self, query):
                return [(datetime(2026, 9, 1),)]

        with patch.object(sw_akshare_update, "get_conn", return_value=Lagging()), \
             patch.object(sw_akshare_update, "put_conn"):
            start, _ = sw_akshare_update._resolve_range(None, date(2026, 10, 6))

        self.assertEqual(start, date(2026, 9, 2))


class SwIndexFetchTimeoutTests(SimpleTestCase):
    def test_fetch_uses_large_pages_and_shared_request_timeout(self):
        ak = ModuleType("akshare")
        calls = []
        progress = []

        class Response:
            status_code = 200

            def __init__(self, page):
                self.page = page

            def raise_for_status(self):
                pass

            def json(self):
                return {"data": {
                    "count": 1001,
                    "results": [{
                        "swindexcode": f"80101{self.page}",
                        "bargaindate": "2026-10-06",
                        "closeindex": "1200.5",
                    }],
                }}

        def get(url, params, **kwargs):
            calls.append((dict(params), kwargs))
            return Response(int(params["page"]))

        with patch.dict(sys.modules, {"akshare": ak}), \
             patch.object(sw_akshare_update.requests, "get", side_effect=get):
            rows = sw_akshare_update._fetch_symbol(
                "一级行业", date(2026, 1, 1), date(2026, 10, 6),
                on_progress=lambda page, total, start, end: progress.append(
                    (page, total, start, end)
                ),
            )

        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["指数代码"], "801011")
        self.assertEqual(rows[1]["指数代码"], "801012")
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0][0]["page_size"], 1000)
        self.assertTrue(all(call[1]["timeout"] == 12 for call in calls))
        self.assertEqual(progress, [
            (1, 0, "2026-01-01", "2026-10-06"),
            (1, 2, "2026-01-01", "2026-10-06"),
            (2, 2, "2026-01-01", "2026-10-06"),
        ])

    def test_fetch_retries_transient_read_timeout(self):
        ak = ModuleType("akshare")
        attempts = 0

        class Response:
            def raise_for_status(self):
                pass

            def json(self):
                return {"data": {
                    "count": 1,
                    "results": [{
                        "swindexcode": "801010",
                        "bargaindate": "2026-10-06",
                        "closeindex": "1200.5",
                    }],
                }}

        def get(*args, **kwargs):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise sw_akshare_update.requests.Timeout("read timed out")
            return Response()

        with patch.dict(sys.modules, {"akshare": ak}), \
             patch.object(sw_akshare_update.requests, "get", side_effect=get), \
             patch.object(sw_akshare_update.time, "sleep"):
            rows = sw_akshare_update._fetch_symbol(
                "二级行业", date(2026, 1, 1), date(2026, 10, 6)
            )

        self.assertEqual(attempts, 2)
        self.assertEqual(len(rows), 1)

    def test_fetch_splits_a_range_at_calendar_year_boundaries(self):
        ak = ModuleType("akshare")
        calls = []

        class Response:
            def raise_for_status(self):
                pass

            def json(self):
                return {"data": {
                    "count": 1,
                    "results": [{
                        "swindexcode": "801010",
                        "bargaindate": "2021-12-31",
                        "closeindex": "1200.5",
                    }],
                }}

        def get(url, params, **kwargs):
            calls.append(dict(params))
            return Response()

        with patch.dict(sys.modules, {"akshare": ak}), \
             patch.object(sw_akshare_update.requests, "get", side_effect=get):
            rows = sw_akshare_update._fetch_symbol(
                "三级行业", date(2021, 12, 31), date(2022, 1, 1)
            )

        self.assertEqual(len(rows), 2)
        self.assertEqual(
            [(call["start_date"], call["end_date"]) for call in calls],
            [("2021-12-31", "2021-12-31"), ("2022-01-01", "2022-01-01")],
        )


class SwIndexAppendTests(SimpleTestCase):
    """按指数落盘：抓取结果写 sw_index_append/<code>.csv，再复用装载链路。"""

    RECORD = {
        "指数代码": "801010",
        "发布日期": "2021-01-04",
        "收盘指数": "1200.5",
        "成交量": "10",
        "涨跌幅": "1.2",
        "换手率": "0.5",
        "市盈率": "15",
        "市净率": "2",
        "均价": "1200",
        "成交额占比": "3",
        "流通市值": "1000",
        "平均流通市值": "900",
        "股息率": "1.5",
    }

    def test_append_writes_per_index_file_with_header(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(settings, "BASE_DIR", directory):
            written = sw_akshare_update._append_records_by_code(
                [self.RECORD, dict(self.RECORD)]
            )
            path = os.path.join(directory, "data", "sw_index_append", "801010.csv")
            with open(path, newline="", encoding="utf-8") as fh:
                rows = list(csv.reader(fh))
        self.assertEqual(written, 2)
        self.assertEqual(rows[0], sw_akshare_update.INSERT_COLUMNS)
        self.assertEqual(len(rows), 3)  # 表头 + 2 行
        self.assertEqual(rows[1][0], "801010")

    def test_record_without_code_is_skipped_with_warning(self):
        """缺指数代码的记录会被跳过，但必须告警。

        2026-10-15 整表少一天且没有任何报错，最可能就是这类「数据源返回了行、
        但字段不全」——静默丢弃会让整天的数据凭空消失。
        """
        bad = {k: v for k, v in self.RECORD.items() if k != "指数代码"}
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(settings, "BASE_DIR", directory):
            with self.assertLogs("stocks.tasks.sw_akshare_update", level="WARNING") as logs:
                written = sw_akshare_update._append_records_by_code(
                    [self.RECORD, bad]
                )
        self.assertEqual(written, 1)
        self.assertTrue(any("缺指数代码" in line for line in logs.output))

    def test_run_loads_via_pipeline_then_clears_append(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(settings, "BASE_DIR", directory), \
             patch.object(sw_akshare_update, "SYMBOLS", ["一级行业"]), \
             patch.object(sw_akshare_update, "_fetch_symbol", return_value=[self.RECORD]), \
             patch.object(sw_akshare_update.time, "sleep"):
            captured = {}

            def fake_pipeline(main_path, append_path, table_name):
                captured["append_exists"] = os.path.isfile(
                    os.path.join(directory, "data", "sw_index_append", "801010.csv")
                )
                captured["args"] = (main_path, append_path, table_name)
                return {"status": "completed", "failed_count": 0}

            with patch("views.restore_backup.run_load_pipeline_sync", side_effect=fake_pipeline) as pipe:
                sw_akshare_update._run(date(2021, 1, 1), date(2021, 1, 4))

            captured["append_after"] = os.listdir(
                os.path.join(directory, "data", "sw_index_append")
            )

        self.assertEqual(pipe.call_count, 1)
        self.assertTrue(captured["append_exists"])
        self.assertEqual(
            captured["args"], ("data/sw_index_download", "data/sw_index_append", "sw_index")
        )
        self.assertEqual(sw_akshare_update.get_state()["rows"], 1)
        # 装载成功 → 增量目录被清空
        self.assertEqual(captured["append_after"], [])

    def test_run_keeps_append_when_pipeline_busy(self):
        from views.restore_backup import PipelineBusy

        with tempfile.TemporaryDirectory() as directory, \
             patch.object(settings, "BASE_DIR", directory), \
             patch.object(sw_akshare_update, "SYMBOLS", ["一级行业"]), \
             patch.object(sw_akshare_update, "_fetch_symbol", return_value=[self.RECORD]), \
             patch.object(sw_akshare_update.time, "sleep"):
            with patch("views.restore_backup.run_load_pipeline_sync", side_effect=PipelineBusy("busy")):
                sw_akshare_update._run(date(2021, 1, 1), date(2021, 1, 4))
            append_after = os.listdir(os.path.join(directory, "data", "sw_index_append"))

        # 装载未完成 → 增量文件保留，且记入失败项
        self.assertEqual(append_after, ["801010.csv"])
        self.assertIn("装载", sw_akshare_update.get_state()["failed"])


class JobOutcomeTests(SimpleTestCase):
    """sw_akshare_job 的返回值决定调度器记成功还是失败。

    部分层级失败时若仍返回 ``done:``，任务监控页会把「3 个层级成功、1 个层级
    失败」记成成功——这正是本次要堵住的口子。零写入（非交易日）不算失败。
    """

    def setUp(self):
        with sw_akshare_update._lock:
            sw_akshare_update._state.update({'running': False, 'rows': 0, 'failed': []})

    def tearDown(self):
        with sw_akshare_update._lock:
            sw_akshare_update._state.update({
                'running': False, 'stopping': False, 'rows': 0, 'failed': [],
            })

    def _run_job(self, rows, failed):
        def fake_run(start, end):
            with sw_akshare_update._lock:
                sw_akshare_update._state['rows'] = rows
                sw_akshare_update._state['failed'] = list(failed)

        with patch.object(sw_akshare_update, "_resolve_range",
                          return_value=(date(2026, 10, 15), date(2026, 10, 19))), \
             patch.object(sw_akshare_update, "_run", side_effect=fake_run), \
             patch.object(sw_akshare_update, "_alert_failure") as alert:
            outcome = sw_akshare_update.sw_akshare_job()
        return outcome, alert

    def test_all_layers_succeed_returns_done(self):
        outcome, alert = self._run_job(1030, [])
        self.assertTrue(outcome.startswith("done:"), outcome)
        alert.assert_not_called()

    def test_layer_failure_returns_failed(self):
        outcome, alert = self._run_job(900, ["三级行业"])
        self.assertTrue(outcome.startswith("failed:"), outcome)
        self.assertIn("三级行业", outcome)
        self.assertIn("rows=900", outcome)
        alert.assert_called_once()

    def test_load_failure_returns_failed(self):
        outcome, _ = self._run_job(1030, ["装载"])
        self.assertTrue(outcome.startswith("failed:"), outcome)
        self.assertIn("装载", outcome)

    def test_zero_rows_without_failure_stays_done(self):
        # 非交易日没有新数据属正常，只告警，不记失败
        outcome, alert = self._run_job(0, [])
        self.assertTrue(outcome.startswith("done:"), outcome)
        alert.assert_called_once()

    def test_failed_outcome_is_read_as_failure_by_scheduler(self):
        from stocks.scheduler_light import _outcome_is_success

        outcome, _ = self._run_job(900, ["三级行业"])
        self.assertFalse(_outcome_is_success(outcome))


class StoppingFlagTests(SimpleTestCase):
    """_is_stopping 加锁读取，与写入方持同一把 _lock。"""

    def tearDown(self):
        with sw_akshare_update._lock:
            sw_akshare_update._state.update({'running': False, 'stopping': False})

    def test_is_stopping_reflects_stop_update(self):
        with sw_akshare_update._lock:
            sw_akshare_update._state.update({'running': True, 'stopping': False})
        self.assertFalse(sw_akshare_update._is_stopping())
        self.assertTrue(sw_akshare_update.stop_update()['stopped'])
        self.assertTrue(sw_akshare_update._is_stopping())


class MissingDayDetectionTests(SimpleTestCase):
    """漏日检测：常规增量只会往后补，中间的洞必须单独定位。"""

    def test_missing_trading_day_is_detected(self):
        """日历判为开市、表里没有的那一天要能被列出来。

        2026-10-15 就是这个形态：整表缺失，而当周其余各天都有数据。
        """
        calendar = {
            date(2026, 10, 13): True,
            date(2026, 10, 14): True,
            date(2026, 10, 15): True,   # 缺失
            date(2026, 10, 16): True,
            date(2026, 10, 17): False,  # 周末
        }

        class Conn:
            def execute(self, query, params=None):
                # 表里有 10-13/10-14/10-16，没有 10-15
                return [(date(2026, 10, 13),), (date(2026, 10, 14),),
                        (date(2026, 10, 16),)]

        with patch.object(sw_akshare_update, "get_published_calendar",
                          return_value=calendar, create=True), \
             patch("stocks.trading_calendar.get_published_calendar",
                   return_value=calendar), \
             patch("stocks.trading_calendar.get_projected_days", return_value=set()):
            missing = sw_akshare_update._missing_trading_days(
                Conn(), date(2026, 10, 1), date(2026, 10, 31),
            )

        self.assertEqual(missing, [date(2026, 10, 15)])

    def test_calendar_unavailable_returns_empty(self):
        """日历不可用时不据工作日瞎猜，返回空让调用方跳过补洞。"""
        from stocks.trading_calendar import CalendarSyncError

        with patch("stocks.trading_calendar.get_published_calendar",
                   side_effect=CalendarSyncError("日历快照不可用")):
            missing = sw_akshare_update._missing_trading_days(
                Mock(), date(2026, 10, 1), date(2026, 10, 31),
            )

        self.assertEqual(missing, [])

    def test_missing_days_are_grouped_by_proximity(self):
        """相隔很远的缺失日要分开抓，避免为补一天重抓中间几年。"""
        missing = [
            date(2021, 8, 6),
            date(2022, 5, 5),
            date(2022, 5, 9),
            date(2026, 10, 15),
        ]

        groups = sw_akshare_update._group_missing_days(missing)

        self.assertEqual(groups, [
            (date(2021, 8, 6), date(2021, 8, 6)),
            (date(2022, 5, 5), date(2022, 5, 9)),
            (date(2026, 10, 15), date(2026, 10, 15)),
        ])


class GapRepairTests(SimpleTestCase):
    """补洞：漏掉的交易日要能被重新抓回来。"""

    def test_repair_refetches_only_missing_days(self):
        missing = [date(2026, 10, 15)]

        with patch.object(sw_akshare_update, "get_conn") as get_conn, \
             patch.object(sw_akshare_update, "put_conn"), \
             patch.object(sw_akshare_update, "_missing_trading_days",
                          return_value=missing), \
             patch.object(sw_akshare_update, "_fetch_symbol",
                          return_value=[{"指数代码": "801010"}]) as fetch, \
             patch.object(sw_akshare_update, "_append_records_by_code",
                          return_value=1) as append:
            get_conn.return_value.execute.side_effect = [
                [(date(2026, 1, 1), date(2026, 11, 20))],  # 表的起止
                [],                                          # 缺失日检测
            ]
            written = sw_akshare_update._repair_missing_days(
                date(2026, 7, 2), date(2026, 11, 20),
            )

        self.assertGreater(written, 0)
        # 抓取范围必须只覆盖缺失日，不能把整个区间重抓一遍
        for call in fetch.call_args_list:
            self.assertEqual(call.args[1], date(2026, 10, 15))
            self.assertEqual(call.args[2], date(2026, 10, 15))
        append.assert_called()

    def test_repair_skips_when_no_missing_days(self):
        with patch.object(sw_akshare_update, "get_conn") as get_conn, \
             patch.object(sw_akshare_update, "put_conn"), \
             patch.object(sw_akshare_update, "_missing_trading_days",
                          return_value=[]), \
             patch.object(sw_akshare_update, "_fetch_symbol") as fetch:
            get_conn.return_value.execute.side_effect = [
                [(date(2026, 1, 1), date(2026, 11, 20))],
                [],
            ]
            written = sw_akshare_update._repair_missing_days(
                date(2026, 7, 2), date(2026, 11, 20),
            )

        self.assertEqual(written, 0)
        fetch.assert_not_called()


class PostRepairVerificationTests(SimpleTestCase):
    """补洞后复核：抓过还缺 = 数据源没返回，必须报出来而不是假装补上了。"""

    def test_verify_reports_days_still_missing_after_repair(self):
        with patch.object(sw_akshare_update, "get_conn") as get_conn, \
             patch.object(sw_akshare_update, "put_conn"), \
             patch.object(sw_akshare_update, "_missing_trading_days",
                          return_value=[date(2026, 10, 15)]):
            get_conn.return_value.execute.return_value = [
                (date(2026, 1, 1), date(2026, 11, 20)),
            ]
            still_missing = sw_akshare_update._verify_sw_index_gaps()

        self.assertEqual(still_missing, ["2026-10-15"])

    def test_verify_returns_empty_when_table_is_complete(self):
        with patch.object(sw_akshare_update, "get_conn") as get_conn, \
             patch.object(sw_akshare_update, "put_conn"), \
             patch.object(sw_akshare_update, "_missing_trading_days",
                          return_value=[]):
            get_conn.return_value.execute.return_value = [
                (date(2026, 1, 1), date(2026, 11, 20)),
            ]
            still_missing = sw_akshare_update._verify_sw_index_gaps()

        self.assertEqual(still_missing, [])

    def test_verify_failure_does_not_raise(self):
        """复核失败不应把整次更新记成失败（它只是个告警信号）。"""
        with patch.object(sw_akshare_update, "get_conn") as get_conn, \
             patch.object(sw_akshare_update, "put_conn"):
            get_conn.return_value.execute.side_effect = RuntimeError("ClickHouse 不可用")
            still_missing = sw_akshare_update._verify_sw_index_gaps()

        self.assertEqual(still_missing, [])

    def test_job_result_mentions_still_missing(self):
        """结果串里要能看出「补了但还缺」，否则缺口在任务记录里彻底消失。"""
        def fake_run(start, end):
            # _run 会在结束时把结果写进 _state；这里模拟「补完仍缺」的情况。
            with sw_akshare_update._lock:
                sw_akshare_update._state.update({
                    'running': False, 'rows': 100, 'failed': [],
                    'still_missing': ['2026-10-15'],
                })

        with patch.object(sw_akshare_update, "_resolve_range",
                          return_value=(date(2026, 7, 2), date(2026, 11, 20))), \
             patch.object(sw_akshare_update, "_run", side_effect=fake_run), \
             patch.object(sw_akshare_update, "_alert_failure"):
            outcome = sw_akshare_update.sw_akshare_job()

        self.assertTrue(outcome.startswith("done:"), outcome)
        self.assertIn("still_missing=1", outcome)

    def test_repair_only_empty_source_keeps_still_missing_state(self):
        with sw_akshare_update._lock:
            sw_akshare_update._state.update({
                'running': True, 'stopping': False, 'failed': [],
                'still_missing': [], 'rows': 0,
            })
        with patch.object(sw_akshare_update, '_repair_missing_days', return_value=0), \
             patch.object(sw_akshare_update, '_load_into_clickhouse', return_value=True), \
             patch.object(sw_akshare_update, '_verify_sw_index_gaps',
                          return_value=['2026-10-15']):
            sw_akshare_update._run(
                date(2026, 10, 15), date(2026, 10, 15),
                repair_dates=[date(2026, 10, 15)],
            )

        state = sw_akshare_update.get_state()
        self.assertEqual(state['still_missing'], ['2026-10-15'])
        self.assertIn('仍缺 1 个交易日', state['message'])
