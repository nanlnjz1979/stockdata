import csv
import json
import os
import tempfile
from pathlib import Path
from unittest.mock import patch

from django.test import SimpleTestCase

from stocks.csv_archive import (
    DATASET_REGISTRY,
    _normalise_row,
    merge_dataset,
    snapshot_pending_directory,
)


class CsvArchiveMergeTests(SimpleTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="csv-archive-")
        self.root = Path(self.tmp.name)
        self.formal = self.root / "formal"
        self.pending = self.root / "pending"
        self.clickhouse = self.root / "clickhouse"
        for path in (self.formal, self.pending, self.clickhouse):
            path.mkdir()

    def tearDown(self):
        self.tmp.cleanup()

    def _write(self, directory, name, rows, header=None):
        path = Path(directory) / name
        with path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(
                fh,
                fieldnames=header or [
                    "code", "date", "open", "close", "high", "low",
                    "volume", "amount", "turnover",
                ],
            )
            writer.writeheader()
            writer.writerows(rows)
        return path

    def _sources(self):
        return {
            "formal": str(self.formal),
            "clickhouse": str(self.clickhouse),
            "pending": str(self.pending),
        }

    def test_merge_uses_pending_then_clickhouse_then_formal_for_same_business_key(self):
        self._write(self.formal, "000001.csv", [
            {"code": "000001", "date": "2026-01-01", "open": "10.0", "close": "10.0", "high": "10", "low": "9", "volume": "10", "amount": "100", "turnover": "1"},
            {"code": "000001", "date": "2026-01-02", "open": "20", "close": "20", "high": "20", "low": "19", "volume": "20", "amount": "400", "turnover": "2"},
        ])
        self._write(self.clickhouse, "000001.csv", [
            {"code": "000001", "date": "2026-01-02", "open": "21", "close": "21", "high": "21", "low": "20", "volume": "21", "amount": "441", "turnover": "2.1"},
            {"code": "000001", "date": "2026-01-03", "open": "30", "close": "30", "high": "30", "low": "29", "volume": "30", "amount": "900", "turnover": "3"},
        ])
        self._write(self.pending, "000001.csv", [
            {"code": "000001", "date": "2026-01-02", "open": "22", "close": "22", "high": "22", "low": "21", "volume": "22", "amount": "484", "turnover": "2.2"},
            {"code": "000001", "date": "2026-01-04", "open": "40", "close": "40", "high": "40", "low": "39", "volume": "40", "amount": "1600", "turnover": "4"},
        ])

        job_dir = self.root / "job"
        manifest = merge_dataset("stock_daily", self._sources(), job_dir)

        merged = job_dir / "merged" / "stock_daily" / "000001.csv"
        with merged.open(encoding="utf-8", newline="") as fh:
            rows = list(csv.DictReader(fh))

        self.assertEqual([row["date"] for row in rows], [
            "2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04",
        ])
        self.assertEqual(rows[1]["close"], "22")
        self.assertEqual(manifest["datasets"]["stock_daily"]["files"]["000001.csv"]["output_rows"], 4)
        self.assertEqual(manifest["datasets"]["stock_daily"]["summary"]["conflict_rows"], 2)
        self.assertEqual(manifest["datasets"]["stock_daily"]["files"]["000001.csv"]["source_rows"], {
            "formal": 2, "clickhouse": 2, "pending": 2,
        })

        with (job_dir / "files.jsonl").open(encoding="utf-8") as fh:
            file_events = [json.loads(line) for line in fh if line.strip()]
        self.assertEqual(len(file_events), 1)
        self.assertEqual(file_events[0]["file_key"], "000001.csv")

    def test_normalized_numeric_text_does_not_create_a_conflict(self):
        header = ["code", "date", "open", "close", "high", "low", "volume", "amount", "turnover"]
        row_formal = {key: value for key, value in zip(header, [
            "000001", "2026-01-01", "1.0", "2.000", "2", "1", "10", "20.00", "0.10",
        ])}
        row_clickhouse = {key: value for key, value in zip(header, [
            "000001", "2026-01-01", "1.000", "2.0", "2.0000", "1.000", "10.0", "20", "0.1000",
        ])}
        self._write(self.formal, "000001.csv", [row_formal], header)
        self._write(self.clickhouse, "000001.csv", [row_clickhouse], header)

        manifest = merge_dataset("stock_daily", self._sources(), self.root / "job")

        self.assertEqual(manifest["datasets"]["stock_daily"]["summary"]["conflict_rows"], 0)
        self.assertEqual(manifest["datasets"]["stock_daily"]["summary"]["duplicate_rows"], 1)

    def test_filename_and_row_code_mismatch_fails_before_writing_output(self):
        self._write(self.formal, "000001.csv", [{
            "code": "000002", "date": "2026-01-01", "open": "1", "close": "1",
            "high": "1", "low": "1", "volume": "1", "amount": "1", "turnover": "1",
        }])

        with self.assertRaises(ValueError) as ctx:
            merge_dataset("stock_daily", self._sources(), self.root / "job")

        self.assertIn("000001.csv", str(ctx.exception))
        self.assertIn("code", str(ctx.exception))
        self.assertFalse((self.root / "job" / "merged").exists())

    def test_merge_finishes_one_file_before_reading_the_next(self):
        for code in ("000001", "000002"):
            self._write(self.formal, f"{code}.csv", [{
                "code": code, "date": "2026-01-01", "open": "1", "close": "1",
                "high": "1", "low": "1", "volume": "1", "amount": "1", "turnover": "1",
            }])
        job_dir = self.root / "job"

        def normalise(spec, raw, filename):
            if filename == "000002.csv":
                self.assertTrue((job_dir / ".staging" / "stock_daily" / "000001.csv").exists())
            return _normalise_row(spec, raw, filename)

        with patch("stocks.csv_archive._normalise_row", side_effect=normalise):
            manifest = merge_dataset("stock_daily", self._sources(), job_dir)
        self.assertEqual(manifest["datasets"]["stock_daily"]["summary"]["file_count"], 2)

    def test_merge_can_limit_to_affected_file_keys(self):
        for code in ("000001", "000002"):
            self._write(self.formal, f"{code}.csv", [{
                "code": code, "date": "2026-01-01", "open": "1", "close": "1",
                "high": "1", "low": "1", "volume": "1", "amount": "1", "turnover": "1",
            }])

        manifest = merge_dataset(
            "stock_daily",
            self._sources(),
            self.root / "filtered-job",
            file_keys=["000001"],
        )

        dataset = manifest["datasets"]["stock_daily"]
        self.assertEqual(set(dataset["files"]), {"000001.csv"})
        self.assertFalse((self.root / "filtered-job" / "merged" / "stock_daily" / "000002.csv").exists())

    def test_stock_index_sources_group_by_logical_index_code_not_source_filename(self):
        columns = DATASET_REGISTRY["stock_index"].columns
        self._write(self.formal, "沪深300成分.csv", [{
            "code": "000001", "name": "平安银行",
            "index_code": "000300", "index_name": "沪深300",
        }], columns)
        self._write(self.clickhouse, "000300.csv", [{
            "code": "000001", "name": "平安银行",
            "index_code": "000300", "index_name": "沪深300指数",
        }], columns)

        job_dir = self.root / "stock-index-job"
        manifest = merge_dataset("stock_index", self._sources(), job_dir)

        dataset = manifest["datasets"]["stock_index"]
        self.assertEqual(set(dataset["files"]), {"000300.csv"})
        self.assertEqual(dataset["summary"]["input_rows"], 2)
        self.assertEqual(dataset["summary"]["output_rows"], 1)
        self.assertEqual(dataset["summary"]["conflict_rows"], 1)
        with (job_dir / "merged" / "stock_index" / "000300.csv").open(
            encoding="utf-8", newline=""
        ) as fh:
            rows = list(csv.DictReader(fh))
        self.assertEqual(rows[0]["index_name"], "沪深300指数")

    def test_pending_snapshot_copies_only_stable_csv_files_and_returns_hashes(self):
        self._write(self.pending, "000001.csv", [{
            "code": "000001", "date": "2026-01-01", "open": "1", "close": "1",
            "high": "1", "low": "1", "volume": "1", "amount": "1", "turnover": "1",
        }])
        (self.pending / "not-data.tmp").write_text("ignore", encoding="utf-8")

        destination = self.root / "snapshot"
        files = snapshot_pending_directory(self.pending, destination)

        self.assertEqual([item["name"] for item in files], ["000001.csv"])
        self.assertTrue((destination / "000001.csv").exists())
        self.assertEqual(len(files[0]["sha256"]), 64)


class CsvArchiveRegistryTests(SimpleTestCase):
    def test_registry_contains_all_supported_csv_datasets(self):
        expected = {
            "stock_daily", "etf_daily", "index_daily", "fq_factor",
            "etf_fq_factor", "stock_fin", "stock_index", "sw_index",
        }
        self.assertEqual(set(DATASET_REGISTRY), expected)

    def test_registry_paths_and_business_keys_are_explicit(self):
        for spec in DATASET_REGISTRY.values():
            with self.subTest(dataset=spec.dataset_id):
                self.assertTrue(spec.formal_dir.startswith("data/"))
                self.assertTrue(spec.table_name)
                self.assertTrue(spec.file_key_columns)
                self.assertTrue(spec.business_key_columns)
                self.assertTrue(spec.columns)

    def test_index_components_use_index_code_as_file_key(self):
        spec = DATASET_REGISTRY["stock_index"]

        self.assertEqual(spec.file_key_columns, ("index_code",))
        self.assertEqual(spec.business_key_columns, ("code", "index_code"))


class StockFinPitColumnTests(SimpleTestCase):
    """财务 PIT 列的装载：日期列与文本列不能被当成数值列。"""

    def _row(self):
        return {
            "code": "600519", "date": "2026-09-30", "CM_TOR": "133283652508.95",
            "CM_NP": "66717143218.04", "CM_ROE": "24.47",
            "visible_date": "2026-10-30", "pit_status": "verified",
            "source_updated_at": "2026-10-30 10:40:05",
            "source_publish_date": "2026-10-31",
        }

    def test_pit_columns_normalise_without_error(self):
        from stocks.csv_archive import DATASET_REGISTRY, _normalise_row

        spec = DATASET_REGISTRY["stock_fin"]
        result = _normalise_row(spec, self._row(), "600519.csv")
        self.assertEqual(result["visible_date"], "2026-10-30")
        self.assertEqual(result["pit_status"], "verified")
        self.assertEqual(result["source_publish_date"], "2026-10-31")
        self.assertEqual(result["CM_TOR"], "133283652508.95")

    def test_empty_numeric_cell_stays_empty(self):
        """缺失指标必须是空串（入库为 NULL），不能变成 0。"""
        from stocks.csv_archive import DATASET_REGISTRY, _normalise_row

        spec = DATASET_REGISTRY["stock_fin"]
        row = self._row()
        row["CM_ROE"] = ""
        result = _normalise_row(spec, row, "600519.csv")
        self.assertEqual(result["CM_ROE"], "")

    def test_optional_date_column_may_be_empty(self):
        """可选日期列（如 source_publish_date）缺失时留空，不能让整份文件装载失败。"""
        from stocks.csv_archive import DATASET_REGISTRY, _normalise_row

        spec = DATASET_REGISTRY["stock_fin"]
        row = {
            "code": "000026", "date": "2026-09-30", "CM_TOR": "133283652508.95",
            "visible_date": "2026-10-30", "pit_status": "verified",
            "source_updated_at": "2026-10-30 10:40:05", "source_publish_date": "",
        }
        result = _normalise_row(spec, row, "000026.csv")
        self.assertEqual(result["source_publish_date"], "")
        self.assertEqual(result["visible_date"], "2026-10-30")

    def test_primary_date_column_is_still_required(self):
        from stocks.csv_archive import DATASET_REGISTRY, _normalise_row

        spec = DATASET_REGISTRY["stock_fin"]
        row = {"code": "000026", "date": "", "CM_TOR": "1.0"}
        with self.assertRaises(ValueError):
            _normalise_row(spec, row, "000026.csv")
