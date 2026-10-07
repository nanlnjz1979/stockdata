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


class SwIndexCsvLoadTests(SimpleTestCase):
    def test_run_stages_downloaded_rows_before_loading_clickhouse(self):
        record = {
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
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(settings, "BASE_DIR", directory), \
             patch.object(sw_akshare_update, "SYMBOLS", ["一级行业"]), \
             patch.object(sw_akshare_update, "_fetch_symbol", return_value=[record]), \
             patch.object(sw_akshare_update.time, "sleep"):
            def import_csv(csv_file_path, **kwargs):
                self.assertTrue(os.path.isfile(csv_file_path))
                with open(csv_file_path, newline="", encoding="utf-8") as staged:
                    rows = list(csv.DictReader(staged))
                self.assertEqual(rows[0]["IndustryCode"], "801010")
                return True, "loaded", {"rows": len(rows)}

            with patch("views.restore_import.import_csv_to_database", side_effect=import_csv) as load:
                sw_akshare_update._run(date(2021, 1, 1), date(2021, 1, 4))

        self.assertEqual(load.call_count, 1)
        self.assertEqual(sw_akshare_update.get_state()["rows"], 1)
