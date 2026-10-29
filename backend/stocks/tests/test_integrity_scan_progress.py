import json
from datetime import datetime, timedelta
from types import SimpleNamespace

from django.test import SimpleTestCase
from django.utils import timezone

from stocks.integrity_scan_progress import (
    STAGE_CROSS_TABLE,
    STAGE_DONE,
    STAGE_SCANNING,
    STAGE_UNKNOWN,
    eta_seconds,
    merge_run_summary,
    overall_progress,
    pass_rate,
    snapshot_from_run,
    stage_progress,
)


class ProgressMathTests(SimpleTestCase):
    def test_pass_rate_excludes_errors(self):
        self.assertEqual(pass_rate(100, 90, 10), 100.0)
        self.assertEqual(pass_rate(100, 90, 0), 90.0)

    def test_pass_rate_is_null_without_effective_checks(self):
        self.assertIsNone(pass_rate(10, 0, 10))
        self.assertIsNone(pass_rate(0, 0, 0))

    def test_scanning_progress_maps_into_overall_range(self):
        self.assertEqual(stage_progress(STAGE_SCANNING, 25, 100), 25.0)
        self.assertEqual(overall_progress(STAGE_SCANNING, 25, 100), 35.0)
        self.assertEqual(overall_progress(STAGE_CROSS_TABLE, 0, 100), 5.0)
        self.assertEqual(overall_progress(STAGE_DONE, 100, 100), 100.0)

    def test_eta_requires_samples_and_ten_seconds(self):
        now = timezone.make_aware(datetime(2026, 10, 29, 17, 0, 12))
        started = now - timedelta(seconds=12)
        self.assertEqual(
            eta_seconds(STAGE_SCANNING, 20, 100, started, now=now),
            48,
        )
        self.assertIsNone(
            eta_seconds(STAGE_SCANNING, 19, 100, started, now=now)
        )
        self.assertIsNone(
            eta_seconds(STAGE_SCANNING, 20, 100, now - timedelta(seconds=9), now=now)
        )
        self.assertIsNone(eta_seconds(STAGE_DONE, 100, 100, started, now=now))


class SummarySnapshotTests(SimpleTestCase):
    def test_merge_run_summary_preserves_existing_fields(self):
        merged = merge_run_summary(
            json.dumps({'calendar_available': True, 'existing': 'keep'}),
            {'final_stage': 'done'},
        )
        self.assertEqual(
            json.loads(merged),
            {'calendar_available': True, 'existing': 'keep', 'final_stage': 'done'},
        )

    def test_merge_run_summary_degrades_invalid_json(self):
        self.assertEqual(
            json.loads(merge_run_summary('not-json', {'final_stage': 'done'})),
            {'final_stage': 'done'},
        )

    def test_old_success_run_is_treated_as_complete(self):
        started = timezone.make_aware(datetime(2026, 10, 29, 17, 0, 0))
        run = SimpleNamespace(
            id=7,
            status='success',
            total=10,
            checked=10,
            passed=9,
            warning=1,
            failed=0,
            errors=0,
            started=started,
            finished=started + timedelta(seconds=90),
            summary='',
        )
        snapshot = snapshot_from_run(run, now=started + timedelta(seconds=90))
        self.assertEqual(snapshot['stage'], STAGE_DONE)
        self.assertEqual(snapshot['overall_progress'], 100.0)
        self.assertEqual(snapshot['elapsed_seconds'], 90)
        self.assertEqual(snapshot['display_status'], 'success')

    def test_old_stopped_run_uses_scanning_fallback(self):
        run = SimpleNamespace(
            id=8,
            status='stopped',
            total=10,
            checked=5,
            passed=4,
            warning=1,
            failed=0,
            errors=0,
            started=None,
            finished=None,
            summary='{}',
        )
        snapshot = snapshot_from_run(run)
        self.assertEqual(snapshot['stage'], STAGE_UNKNOWN)
        self.assertEqual(snapshot['overall_progress'], 55.0)
        self.assertEqual(snapshot['display_status'], 'stopped')

    def test_unfinished_database_run_without_worker_is_interrupted(self):
        run = SimpleNamespace(
            id=9,
            status='running',
            total=10,
            checked=3,
            passed=3,
            warning=0,
            failed=0,
            errors=0,
            started=None,
            finished=None,
            summary='{}',
        )
        snapshot = snapshot_from_run(run)
        self.assertEqual(snapshot['display_status'], 'interrupted')
        self.assertTrue(snapshot['stale'])
        self.assertIsNone(snapshot['eta_seconds'])
