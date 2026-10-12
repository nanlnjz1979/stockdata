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
                if "maxOrNull" in query:
                    return [(None,)]
                return [(datetime(1970, 1, 1),)]

        conn = EmptyTable()
        with patch.object(sw_akshare_update, "get_conn", return_value=conn), \
             patch.object(sw_akshare_update, "put_conn"):
            start, end = sw_akshare_update._resolve_range(None, date(2026, 10, 6))

        self.assertEqual(start, date(2021, 1, 1))
        self.assertEqual(end, date(2026, 10, 6))
        self.assertIn("maxOrNull(date)", conn.query)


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
