from django.test import TestCase

from stocks.models import TaskRun


class TaskProgressModelTests(TestCase):
    def test_new_run_has_empty_progress(self):
        run = TaskRun.objects.create(
            name="数据集发布",
            func="stocks.dataset_auto_publish:auto_publish_job",
        )

        self.assertEqual(run.progress, "")
        self.assertIsNone(run.progress_updated_at)
