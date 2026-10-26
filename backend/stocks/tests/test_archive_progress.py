from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from django.test import SimpleTestCase

from stocks.archive_progress import ArchiveProgressReporter


class Clock:
    def __init__(self):
        self.value = datetime(2026, 10, 25, 12, 0, tzinfo=timezone.utc)

    def __call__(self):
        return self.value

    def advance(self, seconds):
        self.value += timedelta(seconds=seconds)


class ArchiveProgressReporterTests(SimpleTestCase):
    @patch("stocks.archive_progress.close_old_connections")
    def test_reports_rate_eta_and_keeps_global_progress_across_stages(self, _close):
        clock = Clock()
        writes = []
        with patch.object(ArchiveProgressReporter, "_persist", lambda self, fields: writes.append(fields.copy())):
            reporter = ArchiveProgressReporter(
                "job-progress",
                estimated_total_files=10,
                now_fn=clock,
                heartbeat_interval=999,
            )
            reporter.stage("merging", "merging", dataset_id="stock_daily", item_total=3)
            clock.advance(15)
            reporter.advance(current_file="000001.csv", item_index=1, item_total=3)
            reporter.finish_files(1)

            self.assertEqual(reporter.processed_files, 1)
            self.assertEqual(reporter.current_item_index, 1)
            self.assertIsNotNone(reporter._global_rate)
            self.assertIsNotNone(reporter._eta())

            reporter.stage("loading_delta", "loading", dataset_id="etf_daily", item_total=2)
            self.assertEqual(reporter.processed_files, 1)
            self.assertEqual(reporter.current_item_index, 0)
            self.assertIsNone(reporter._phase_rate)
            self.assertEqual(writes[-1]["phase_rate_unit"], "files")

    def test_heartbeat_only_updates_heartbeat_field(self):
        writes = []
        with patch.object(ArchiveProgressReporter, "_persist", lambda self, fields: writes.append(fields.copy())):
            reporter = ArchiveProgressReporter(
                "job-heartbeat",
                now_fn=Clock(),
                heartbeat_interval=999,
            )
            reporter.heartbeat()

        self.assertEqual(len(writes), 1)
        self.assertEqual(set(writes[0]), {"last_heartbeat_at"})

    def test_unknown_total_or_nonpositive_rate_has_no_eta(self):
        reporter = ArchiveProgressReporter("job-no-eta", estimated_total_files=0, now_fn=Clock())
        reporter.processed_files = 1
        reporter._global_rate = 10
        self.assertIsNone(reporter._eta())
        reporter.estimated_total_files = 10
        reporter._global_rate = 0
        self.assertIsNone(reporter._eta())

    def test_underflowed_rate_has_no_eta(self):
        reporter = ArchiveProgressReporter("job-underflow", estimated_total_files=10, now_fn=Clock())
        reporter.processed_files = 1
        reporter._global_rate = 1e-320

        self.assertIsNone(reporter._eta())

    def test_progress_write_is_throttled_until_time_or_fifty_units(self):
        clock = Clock()
        writes = []
        with patch.object(ArchiveProgressReporter, "_persist", lambda self, fields: writes.append(fields.copy())):
            reporter = ArchiveProgressReporter("job-throttle", now_fn=clock)
            reporter.stage("merging", "merging", item_total=100)
            initial = len(writes)
            reporter.advance(item_index=1)
            self.assertEqual(len(writes), initial)
            reporter.advance(item_index=51)
            self.assertEqual(len(writes), initial + 1)
            clock.advance(2)
            reporter.advance(item_index=52)
            self.assertEqual(len(writes), initial + 2)
