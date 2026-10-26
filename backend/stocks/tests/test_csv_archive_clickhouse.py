import csv
import gzip
import io
import tempfile
from datetime import date, datetime
from decimal import Decimal
from http.client import HTTPResponse as SocketHTTPResponse
from pathlib import Path
from unittest.mock import Mock, patch

from urllib3.response import HTTPResponse

from django.test import SimpleTestCase

from stocks.csv_archive import get_dataset_spec
from stocks.csv_archive_clickhouse import (
    build_export_query,
    build_current_rows_batch_query,
    build_shadow_ddl,
    build_delta_rows,
    export_dataset,
    load_delta_dataset,
    load_shadow_dataset,
    pack_merged_files,
    shadow_table_name,
)


class ClickHouseArchiveSqlTests(SimpleTestCase):
    def test_current_rows_batch_query_uses_file_key_in_clause(self):
        spec = get_dataset_spec("stock_index")

        query = build_current_rows_batch_query(spec, ["000300", "000905"])

        self.assertIn("FROM default.stock_index FINAL", query)
        self.assertIn("WHERE index_code IN ('000300', '000905')", query)
        self.assertIn("ORDER BY code, index_code", query)

    def test_current_rows_batch_query_escapes_file_keys(self):
        spec = get_dataset_spec("stock_daily")

        query = build_current_rows_batch_query(spec, ["a'b"])

        self.assertIn("WHERE code IN ('a''b')", query)

    def test_export_reads_to_eof_when_http_body_closes_after_content_length(self):
        spec = get_dataset_spec("stock_daily")
        payload = (
            b"code,date,open,close,high,low,volume,amount,turnover\n"
            b"000001,2026-10-24,1,2,3,0.5,10,20,0.1\n"
            b"000002,2026-10-24,1,2,3,0.5,10,20,0.1\n"
        )
        for compressed in (False, True):
            with self.subTest(compressed=compressed):
                body = gzip.compress(payload) if compressed else payload
                headers = f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n"
                if compressed:
                    headers += "Content-Encoding: gzip\r\n"
                wire = io.BytesIO(headers.encode() + b"\r\n" + body)
                socket = Mock()
                socket.makefile.return_value = wire
                http_response = SocketHTTPResponse(socket)
                http_response.begin()
                response = Mock(status_code=200)
                response.raw = HTTPResponse(
                    body=http_response,
                    headers=dict(http_response.getheaders()),
                    original_response=http_response,
                    preload_content=False,
                    decode_content=False,
                )
                response.close.side_effect = response.raw.close
                with tempfile.TemporaryDirectory() as temporary_dir:
                    result = export_dataset(spec, temporary_dir, request_post=lambda *a, **kw: response)
                    self.assertEqual(result["rows"], 2)
                    self.assertEqual(result["files"], 2)
                    self.assertTrue((Path(temporary_dir) / "000002.csv").exists())
                self.assertTrue(response.raw.closed)
                self.assertTrue(http_response.isclosed())

    def test_export_groups_by_file_key_before_business_key(self):
        query = build_export_query(get_dataset_spec("stock_index"))

        self.assertIn("ORDER BY index_code, code", query)

    def test_export_closes_each_csv_before_opening_the_next(self):
        spec = get_dataset_spec("stock_daily")
        payload = "code,date,open,close,high,low,volume,amount,turnover\n" + "".join(
            f"{code:06d},2026-10-24,1,2,3,0.5,10,20,0.1\n"
            for code in range(40)
        )
        response = type("FakeResponse", (), {})()
        response.status_code = 200
        response.raw = io.BytesIO(payload.encode("utf-8"))
        response.close = response.raw.close
        opened = []
        peak = 0
        real_open = Path.open

        def tracked_open(path, mode="r", *args, **kwargs):
            nonlocal peak
            handle = real_open(path, mode, *args, **kwargs)
            if mode == "w":
                opened.append(handle)
                peak = max(peak, sum(not item.closed for item in opened))
            return handle

        with tempfile.TemporaryDirectory() as temporary_dir:
            with patch.object(Path, "open", tracked_open):
                result = export_dataset(spec, temporary_dir, request_post=lambda *a, **kw: response)

            self.assertEqual(result["files"], 40)
            self.assertEqual(result["rows"], 40)
            self.assertLessEqual(peak, 1)
            self.assertTrue(all(handle.closed for handle in opened))
            self.assertEqual(len(list(Path(temporary_dir).glob("*.csv"))), 40)
            self.assertFalse(list(Path(temporary_dir).glob(".*.tmp")))
        self.assertTrue(response.raw.closed)

    def test_export_failure_closes_output_and_response_and_removes_temporary_file(self):
        spec = get_dataset_spec("stock_daily")
        response = type("FakeResponse", (), {})()
        response.status_code = 200
        response.raw = io.BytesIO(
            b"code,date,open,close,high,low,volume,amount,turnover\n"
            b"000001,2026-10-24,1,2,3,0.5,10,20,0.1\n"
            b"000001,invalid-date,1,2,3,0.5,10,20,0.1\n"
        )
        response.close = response.raw.close
        with tempfile.TemporaryDirectory() as temporary_dir:
            with self.assertRaisesRegex(ValueError, "invalid-date"):
                export_dataset(spec, temporary_dir, request_post=lambda *a, **kw: response)
            self.assertFalse(list(Path(temporary_dir).iterdir()))
        self.assertTrue(response.raw.closed)

    def test_export_query_uses_contract_columns_final_and_stable_order(self):
        spec = get_dataset_spec("stock_daily")

        query = build_export_query(spec)

        self.assertIn("SELECT code, date, open, close, high, low, volume, amount, turnover", query)
        self.assertIn("FROM default.stock_daily FINAL", query)
        self.assertIn("ORDER BY code, date", query)
        self.assertIn("max_threads = 1", query)
        self.assertIn("FORMAT CSVWithNames", query)
        self.assertNotIn("_version", query)

    def test_export_query_can_limit_to_file_keys(self):
        spec = get_dataset_spec("stock_daily")

        query = build_export_query(spec, file_keys=["000001", "a'b"])

        self.assertIn("WHERE code IN ('000001', 'a''b')", query)

    def test_export_passes_file_key_filter_to_clickhouse_request(self):
        spec = get_dataset_spec("stock_daily")
        payload = (
            b"code,date,open,close,high,low,volume,amount,turnover\n"
            b"000001,2026-10-24,1,2,3,0.5,10,20,0.1\n"
        )
        response = type("FakeResponse", (), {})()
        response.status_code = 200
        response.raw = io.BytesIO(payload)
        response.close = response.raw.close
        request = Mock(return_value=response)

        with tempfile.TemporaryDirectory() as temporary_dir:
            export_dataset(
                spec,
                temporary_dir,
                request_post=request,
                file_keys=["000001"],
            )

        self.assertIn("WHERE code IN ('000001')", request.call_args.kwargs["params"]["query"])

    def test_shadow_table_name_rejects_identifier_injection(self):
        self.assertEqual(
            shadow_table_name("stock_daily", "abc123"),
            "stock_daily__archive_abc123",
        )
        with self.assertRaises(ValueError):
            shadow_table_name("stock_daily; DROP TABLE x", "abc123")
        with self.assertRaises(ValueError):
            shadow_table_name("stock_daily", "../abc")

    def test_shadow_ddl_replaces_only_the_declared_table_name(self):
        ddl = """CREATE TABLE default.stock_daily
        (code String, date Date)
        ENGINE = ReplacingMergeTree(_version)
        ORDER BY (code, date)"""

        shadow = build_shadow_ddl(ddl, "stock_daily", "stock_daily__archive_abc123")

        self.assertIn("CREATE TABLE default.stock_daily__archive_abc123", shadow)
        self.assertNotIn("CREATE TABLE default.stock_daily\n", shadow)
        self.assertIn("ReplacingMergeTree", shadow)

    def test_export_dataset_decompresses_gzip_http_response(self):
        spec = get_dataset_spec("stock_daily")
        payload = (
            "code,date,open,close,high,low,volume,amount,turnover\n"
            "000001,2026-10-24,1,2,3,0.5,10,20,0.1\n"
        ).encode("utf-8")
        response = type("FakeResponse", (), {})()
        response.status_code = 200
        response.raw = HTTPResponse(
            body=io.BytesIO(gzip.compress(payload)),
            headers={"Content-Encoding": "gzip"},
            preload_content=False,
            decode_content=False,
        )
        response.close = response.raw.close

        with tempfile.TemporaryDirectory() as temporary_dir:
            result = export_dataset(
                spec,
                Path(temporary_dir),
                request_post=lambda *args, **kwargs: response,
                database_config={"host": "localhost", "httpport": 8123, "database": "default"},
            )

            self.assertEqual(result["rows"], 1)
            self.assertEqual(result["files"], 1)
            self.assertEqual(
                (Path(temporary_dir) / "000001.csv").read_text(encoding="utf-8"),
                "code,date,open,close,high,low,volume,amount,turnover\n"
                "000001,2026-10-24,1,2,3,0.5,10,20,0.1\n",
            )


class DeltaSelectionTests(SimpleTestCase):
    def test_native_clickhouse_values_match_csv_without_losing_zero(self):
        spec = get_dataset_spec("stock_daily")
        csv_row = dict(zip(spec.columns, [
            "000001", "2026-01-01", "1.25", "2", "3", "0", "0", "0", "0",
        ]))
        for native_date in (date(2026, 1, 1), datetime(2026, 1, 1)):
            with self.subTest(native_date=native_date):
                current = dict(zip(spec.columns, [
                    "000001", native_date, Decimal("1.2500"), 2.0, 3, 0,
                    Decimal("0.000"), 0.0, 0,
                ]))
                self.assertEqual(build_delta_rows(spec, [csv_row], [current]), [])
                changed = dict(csv_row, close="2.5")
                self.assertEqual(build_delta_rows(spec, [changed], [current]), [changed])

    def test_native_optional_null_stays_empty_and_zero_stays_zero(self):
        spec = get_dataset_spec("etf_daily")
        current = dict(zip(spec.columns, [
            "510300", datetime(2026, 1, 1), Decimal("1.25"), 2.0, 3, 0,
            0, Decimal("0.00"), None, 0.0,
        ]))
        csv_row = dict(zip(spec.columns, [
            "510300", "2026-01-01", "1.25", "2", "3", "0", "0", "0", "", "0",
        ]))

        self.assertEqual(build_delta_rows(spec, [csv_row], [current]), [])

    def test_only_missing_or_changed_logical_rows_are_loaded(self):
        spec = get_dataset_spec("stock_daily")
        current = [
            {"code": "000001", "date": "2026-01-01", "open": "1", "close": "1", "high": "1", "low": "1", "volume": "1", "amount": "1", "turnover": "1"},
            {"code": "000001", "date": "2026-01-02", "open": "2", "close": "2", "high": "2", "low": "2", "volume": "2", "amount": "4", "turnover": "2"},
        ]
        merged = [
            current[0],
            {"code": "000001", "date": "2026-01-02", "open": "2", "close": "2.2", "high": "2", "low": "2", "volume": "2", "amount": "4", "turnover": "2"},
            {"code": "000001", "date": "2026-01-03", "open": "3", "close": "3", "high": "3", "low": "3", "volume": "3", "amount": "9", "turnover": "3"},
        ]

        delta = build_delta_rows(spec, merged, current)

        self.assertEqual([(row["date"], row["close"]) for row in delta], [
            ("2026-01-02", "2.2"), ("2026-01-03", "3"),
        ])


class StreamingLoadTests(SimpleTestCase):
    def _run_streaming_test(self, delta):
        spec = get_dataset_spec("stock_daily")
        with tempfile.TemporaryDirectory() as temporary_dir:
            root = Path(temporary_dir)
            merged = root / "merged" / spec.dataset_id
            merged.mkdir(parents=True)
            for code in ("000001", "000002"):
                with (merged / f"{code}.csv").open("w", newline="") as fh:
                    writer = csv.DictWriter(fh, fieldnames=spec.columns)
                    writer.writeheader()
                    writer.writerow(dict(zip(spec.columns, [code, "2026-01-01", "1", "1", "1", "1", "1", "1", "1"])))
            name = f"{spec.dataset_id}-delta.csv" if delta else f"{spec.dataset_id}.csv"
            real_open = Path.open

            def tracked_open(path, mode="r", *args, **kwargs):
                if path == merged / "000002.csv" and mode == "r":
                    self.assertTrue((root / "load" / f".{name}.tmp").exists())
                return real_open(path, mode, *args, **kwargs)

            importer = Mock(return_value=(True, "ok", None))
            connection = Mock()
            connection.execute.return_value = []
            with patch.object(Path, "open", tracked_open):
                if delta:
                    result = load_delta_dataset(
                        spec, {"datasets": {spec.dataset_id: {"files": {"000001.csv": {}, "000002.csv": {}}}}},
                        root, connection, importer, "",
                    )
                else:
                    result = pack_merged_files(spec, root)
            self.assertEqual(result["rows"], 2)
            with Path(result["path"]).open(newline="") as fh:
                self.assertEqual([row["code"] for row in csv.DictReader(fh)], ["000001", "000002"])
            if delta:
                importer.assert_called_once()
                self.assertEqual(connection.execute.call_count, 1)

    def test_pack_streams_files_into_output_without_collecting_all_rows(self):
        self._run_streaming_test(delta=False)

    def test_delta_streams_files_into_output_and_imports_only_once(self):
        self._run_streaming_test(delta=True)


class ShadowLoadCleanupTests(SimpleTestCase):
    def test_packing_failure_drops_created_shadow_table(self):
        spec = get_dataset_spec("stock_daily")
        manifest = {
            "job_id": "job123",
            "datasets": {
                "stock_daily": {"summary": {"output_rows": 1}},
            },
        }

        class FakeConnection:
            def __init__(self):
                self.queries = []

            def execute(self, query, params=None):
                self.queries.append((query, params))
                if query.startswith("SELECT engine"):
                    return [("Atomic",)]
                if query.startswith("SHOW CREATE TABLE"):
                    return [("CREATE TABLE default.stock_daily (code String) ENGINE = MergeTree ORDER BY code",)]
                return []

        connection = FakeConnection()
        with patch(
            "stocks.csv_archive_clickhouse.pack_merged_files",
            side_effect=RuntimeError("pack failed"),
        ):
            with self.assertRaisesRegex(RuntimeError, "pack failed"):
                load_shadow_dataset(
                    spec,
                    manifest,
                    "/tmp/archive-job123",
                    connection,
                    lambda **kwargs: (True, "ok", None),
                    "(code, date, open, close, high, low, volume, amount, turnover)",
                )

        drop_queries = [
            query for query, _params in connection.queries
            if query == "DROP TABLE IF EXISTS default.stock_daily__archive_job123"
        ]
        self.assertEqual(len(drop_queries), 2)
