import json

from django.test import TestCase

from stocks.models import DataArchiveJob
from views.data_archive_api import recover_archive_jobs


class DataArchiveJobTests(TestCase):
    def test_job_persists_dataset_selection_and_aggregate_progress(self):
        job = DataArchiveJob.objects.create(
            job_id="job-archive-1",
            dataset_ids=json.dumps(["stock_daily", "etf_daily"]),
            mode=DataArchiveJob.MODE_DELTA,
            status=DataArchiveJob.STATUS_QUEUED,
            phase=DataArchiveJob.PHASE_QUEUED,
        )

        job.status = DataArchiveJob.STATUS_MERGING
        job.phase = DataArchiveJob.PHASE_MERGING
        job.total_files = 4
        job.estimated_total_files = 6
        job.processed_files = 3
        job.completed_files = 2
        job.current_dataset_id = "stock_daily"
        job.current_file = "000001.csv"
        job.current_item_index = 3
        job.current_item_total = 4
        job.phase_started_at = job.created_at
        job.progress_updated_at = job.created_at
        job.progress_rate = 42.5
        job.phase_rate = 38.0
        job.phase_rate_unit = "files"
        job.eta_seconds = 120
        job.conflict_rows = 3
        job.manifest_path = "/tmp/job-archive-1/manifest.json"
        job.save()

        saved = DataArchiveJob.objects.get(job_id="job-archive-1")
        self.assertEqual(json.loads(saved.dataset_ids), ["stock_daily", "etf_daily"])
        self.assertEqual(saved.status, DataArchiveJob.STATUS_MERGING)
        self.assertEqual(saved.completed_files, 2)
        self.assertEqual(saved.estimated_total_files, 6)
        self.assertEqual(saved.processed_files, 3)
        self.assertEqual(saved.current_dataset_id, "stock_daily")
        self.assertEqual(saved.current_file, "000001.csv")
        self.assertEqual(saved.eta_seconds, 120)
        self.assertEqual(saved.conflict_rows, 3)
        self.assertEqual(saved.manifest_path, "/tmp/job-archive-1/manifest.json")

    def test_terminal_statuses_are_explicit(self):
        self.assertEqual(DataArchiveJob.STATUS_COMPLETED, "completed")
        self.assertEqual(DataArchiveJob.STATUS_NEEDS_RECOVERY, "needs_recovery")

    def test_recovery_marks_interrupted_commit_as_needs_recovery(self):
        DataArchiveJob.objects.create(
            job_id="job-archive-commit",
            status=DataArchiveJob.STATUS_COMMITTING_FILES,
            phase=DataArchiveJob.PHASE_COMMITTING,
        )

        result = recover_archive_jobs()

        job = DataArchiveJob.objects.get(job_id="job-archive-commit")
        self.assertEqual(job.status, DataArchiveJob.STATUS_NEEDS_RECOVERY)
        self.assertIn("提交", job.error_message)
        self.assertIsNone(job.ended_at)
        self.assertEqual(result["needs_recovery"], 1)

    def test_recovery_marks_other_active_jobs_failed_and_retryable(self):
        DataArchiveJob.objects.create(
            job_id="job-archive-merging",
            status=DataArchiveJob.STATUS_MERGING,
            phase=DataArchiveJob.PHASE_MERGING,
        )
        DataArchiveJob.objects.create(
            job_id="job-archive-queued",
            status=DataArchiveJob.STATUS_QUEUED,
            phase=DataArchiveJob.PHASE_QUEUED,
        )

        result = recover_archive_jobs()

        jobs = DataArchiveJob.objects.in_bulk(["job-archive-merging", "job-archive-queued"], field_name="job_id")
        for job in jobs.values():
            self.assertEqual(job.status, DataArchiveJob.STATUS_FAILED)
            self.assertIn("重试", job.error_message)
            self.assertIsNotNone(job.ended_at)
        self.assertEqual(result["failed"], 2)

    def test_recovery_leaves_terminal_jobs_unchanged(self):
        DataArchiveJob.objects.create(
            job_id="job-archive-complete",
            status=DataArchiveJob.STATUS_COMPLETED,
            phase=DataArchiveJob.PHASE_COMPLETED,
            error_message="existing result",
        )

        result = recover_archive_jobs()

        job = DataArchiveJob.objects.get(job_id="job-archive-complete")
        self.assertEqual(job.status, DataArchiveJob.STATUS_COMPLETED)
        self.assertEqual(job.error_message, "existing result")
        self.assertEqual(result, {"needs_recovery": 0, "failed": 0})
