import json
from types import SimpleNamespace
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase

from stocks.models import DataArchiveJob
from views import data_archive_api


class ArchiveImporterSelectionTests(SimpleTestCase):
    @patch("views.restore_import.import_csv_to_database_partitioned")
    def test_fq_factor_uses_partitioned_importer(self, partitioned_importer):
        expected = (True, "ok", {"batch_count": 1})
        partitioned_importer.return_value = expected

        importer = data_archive_api._build_importer("fq_factor")
        result = importer(
            csv_file_path="/tmp/fq-factor-delta.csv",
            table_name="fq_factor",
            schema="(code, date, hfq, qfq)",
            timestamp_col="date",
            partition_by="DAY",
            delimiter=",",
            force_header=True,
            atomic=True,
        )

        self.assertEqual(result, expected)
        partitioned_importer.assert_called_once_with(
            csv_file_path="/tmp/fq-factor-delta.csv",
            table_name="fq_factor",
            schema="(code, date, hfq, qfq)",
            timestamp_col="date",
            partition_column="code",
            batch_partition_limit=500,
        )


class DataArchiveApiTests(TestCase):
    def test_dataset_list_is_generated_from_registry(self):
        response = self.client.get('/api/data-archives/datasets')

        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertTrue(body['success'])
        ids = {item['dataset_id'] for item in body['items']}
        self.assertIn('stock_daily', ids)
        stock = next(item for item in body['items'] if item['dataset_id'] == 'stock_daily')
        self.assertEqual(stock['business_key_columns'], ['code', 'date'])

    @patch('views.data_archive_api._launch_archive_job')
    def test_create_job_returns_id_and_persists_selection(self, launch):
        response = self.client.post(
            '/api/data-archives/jobs',
            data=json.dumps({
                'dataset_ids': ['stock_daily', 'etf_daily'],
                'mode': 'merge_load_delta',
            }),
            content_type='application/json',
        )

        self.assertEqual(response.status_code, 202)
        body = response.json()
        self.assertTrue(body['success'])
        self.assertTrue(body['job']['job_id'])
        job = DataArchiveJob.objects.get(job_id=body['job']['job_id'])
        self.assertEqual(json.loads(job.dataset_ids), ['stock_daily', 'etf_daily'])
        self.assertEqual(job.mode, DataArchiveJob.MODE_DELTA)
        self.assertIn('estimated_total_files', body['job'])
        self.assertIn('processed_files', body['job'])
        self.assertEqual(job.processed_files, 0)
        launch.assert_called_once()

    def test_create_job_rejects_unknown_dataset_without_creating_record(self):
        response = self.client.post(
            '/api/data-archives/jobs',
            data=json.dumps({'dataset_ids': ['no_such_dataset']}),
            content_type='application/json',
        )

        self.assertEqual(response.status_code, 400)
        self.assertFalse(DataArchiveJob.objects.exists())

    @patch('views.data_archive_api._launch_archive_job')
    def test_retry_accepts_needs_recovery_job(self, launch):
        original = DataArchiveJob.objects.create(
            job_id='job-needs-recovery',
            dataset_ids=json.dumps(['stock_daily']),
            mode=DataArchiveJob.MODE_FULL,
            status=DataArchiveJob.STATUS_NEEDS_RECOVERY,
            phase=DataArchiveJob.PHASE_COMMITTING,
        )

        response = self.client.post(f'/api/data-archives/jobs/{original.job_id}/retry')

        self.assertEqual(response.status_code, 202)
        body = response.json()
        self.assertTrue(body['success'])
        self.assertNotEqual(body['job']['job_id'], original.job_id)
        self.assertEqual(body['job']['retry_of'], original.job_id)
        launch.assert_called_once()

    @patch('views.data_archive_api._launch_archive_job')
    def test_retry_rejects_when_same_dataset_has_active_job(self, launch):
        original = DataArchiveJob.objects.create(
            job_id='job-failed',
            dataset_ids=json.dumps(['stock_daily']),
            mode=DataArchiveJob.MODE_DELTA,
            status=DataArchiveJob.STATUS_FAILED,
            phase=DataArchiveJob.PHASE_COMPLETED,
        )
        DataArchiveJob.objects.create(
            job_id='job-active',
            dataset_ids=json.dumps(['stock_daily']),
            mode=DataArchiveJob.MODE_DELTA,
            status=DataArchiveJob.STATUS_MERGING,
            phase=DataArchiveJob.PHASE_MERGING,
        )

        response = self.client.post(f'/api/data-archives/jobs/{original.job_id}/retry')

        self.assertEqual(response.status_code, 409)
        self.assertFalse(response.json()['success'])
        self.assertEqual(DataArchiveJob.objects.count(), 2)
        launch.assert_not_called()

    @patch('views.data_archive_api.shutil.disk_usage', return_value=SimpleNamespace(free=1, total=1, used=0))
    def test_create_job_rejects_when_archive_workspace_is_full(self, _disk_usage):
        response = self.client.post(
            '/api/data-archives/jobs',
            data=json.dumps({'dataset_ids': ['stock_daily'], 'mode': DataArchiveJob.MODE_DELTA}),
            content_type='application/json',
        )

        self.assertEqual(response.status_code, 507)
        self.assertFalse(response.json()['success'])
        self.assertFalse(DataArchiveJob.objects.exists())
