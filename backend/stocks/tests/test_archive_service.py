import csv
import hashlib
import tempfile
from pathlib import Path

from django.test import SimpleTestCase

from stocks.archive_service import (
    clear_snapshotted_pending,
    commit_merged_files,
    prepare_archive_dataset,
)


class ArchiveServiceTests(SimpleTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="archive-service-")
        self.root = Path(self.tmp.name)
        self.formal = self.root / "formal"
        self.pending = self.root / "pending"
        self.formal.mkdir()
        self.pending.mkdir()

    def tearDown(self):
        self.tmp.cleanup()

    def _write(self, path, rows):
        with Path(path).open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(
                fh,
                fieldnames=["code", "date", "open", "close", "high", "low", "volume", "amount", "turnover"],
            )
            writer.writeheader()
            writer.writerows(rows)

    def _row(self, date, close):
        return {
            "code": "000001", "date": date, "open": close, "close": close,
            "high": close, "low": close, "volume": "1", "amount": close, "turnover": "1",
        }

    def test_prepare_snapshots_pending_before_merge_and_new_write_survives_cleanup(self):
        self._write(self.formal / "000001.csv", [self._row("2026-01-01", "1")])
        self._write(self.pending / "000001.csv", [self._row("2026-01-02", "2")])
        job_dir = self.root / "backup_exports" / "job-1"

        result = prepare_archive_dataset(
            "stock_daily", self.formal, self.pending, None, job_dir
        )

        self._write(self.pending / "000001.csv", [
            self._row("2026-01-02", "2"), self._row("2026-01-03", "3"),
        ])
        committed = commit_merged_files("stock_daily", result["manifest"], job_dir, self.formal)
        removed = clear_snapshotted_pending(self.pending, result["pending_snapshot"])

        self.assertEqual(committed["replaced_files"], 1)
        self.assertEqual(removed, 0)
        self.assertTrue((self.pending / "000001.csv").exists())
        with (self.formal / "000001.csv").open(encoding="utf-8", newline="") as fh:
            rows = list(csv.DictReader(fh))
        self.assertEqual([row["date"] for row in rows], ["2026-01-01", "2026-01-02"])

    def test_cleanup_removes_unchanged_snapshot_after_success(self):
        self._write(self.pending / "000001.csv", [self._row("2026-01-02", "2")])
        job_dir = self.root / "backup_exports" / "job-2"
        result = prepare_archive_dataset(
            "stock_daily", self.formal, self.pending, None, job_dir
        )

        self.assertEqual(clear_snapshotted_pending(self.pending, result["pending_snapshot"]), 1)
        self.assertFalse((self.pending / "000001.csv").exists())

    def test_commit_skips_formal_file_when_manifest_hash_is_unchanged(self):
        source = self.root / "job" / "merged" / "stock_daily" / "000001.csv"
        source.parent.mkdir(parents=True)
        self._write(source, [self._row("2026-01-01", "1")])
        target = self.formal / "000001.csv"
        target.write_bytes(source.read_bytes())
        digest = hashlib.sha256(source.read_bytes()).hexdigest()
        manifest = {
            "datasets": {
                "stock_daily": {
                    "files": {"000001.csv": {"sha256": digest}},
                },
            },
        }

        result = commit_merged_files("stock_daily", manifest, self.root / "job", self.formal)

        self.assertEqual(result["replaced_files"], 0)
        self.assertEqual(result["skipped_files"], 1)
        self.assertFalse((self.root / "job" / "rollback" / "stock_daily" / "000001.csv").exists())
