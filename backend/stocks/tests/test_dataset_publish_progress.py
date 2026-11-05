from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from django.test import SimpleTestCase

from stocks.dataset_auto_publish import AUTO_PUBLISH_DATASETS
from stocks.dataset_publish_progress import PublishProgressReporter


class PublishProgressReporterTests(SimpleTestCase):
    def test_reporter_initializes_all_datasets(self):
        reporter = PublishProgressReporter(
            None, AUTO_PUBLISH_DATASETS, persist=False,
        )

        snapshot = reporter.snapshot()

        self.assertEqual(len(snapshot["datasets"]), 6)
        self.assertEqual(snapshot["overall"]["totalDatasets"], 6)
        self.assertEqual(snapshot["overall"]["totalSteps"], 38)
        self.assertEqual(set(snapshot["steps"]), {"prepare", "structure_snapshot"})
        self.assertTrue(all(
            set(item["steps"]) == {
                "coverage", "version", "quality",
                "manifest", "helix_sync", "result",
            }
            for item in snapshot["datasets"]
        ))

    def test_concurrent_updates_do_not_lose_datasets(self):
        reporter = PublishProgressReporter(
            None, AUTO_PUBLISH_DATASETS, persist=False,
        )

        with ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(
                lambda item: reporter.finish_dataset(
                    item["dataset_id"], "coverage", message="ok",
                ),
                AUTO_PUBLISH_DATASETS,
            ))

        snapshot = reporter.snapshot()
        self.assertTrue(all(
            item["steps"]["coverage"]["status"] == "success"
            for item in snapshot["datasets"]
        ))

    @patch(
        "stocks.dataset_publish_progress.TaskRun.objects.filter",
        side_effect=RuntimeError("db down"),
    )
    def test_progress_persistence_failure_does_not_raise(self, _filter):
        reporter = PublishProgressReporter(10, AUTO_PUBLISH_DATASETS)

        reporter.start_global("prepare", "starting")

        self.assertEqual(
            reporter.snapshot()["steps"]["prepare"]["status"],
            "running",
        )

    def test_finish_marks_overall_at_one_hundred_percent(self):
        reporter = PublishProgressReporter(
            None, AUTO_PUBLISH_DATASETS, persist=False,
        )

        reporter.finish("success", "done")

        snapshot = reporter.snapshot()
        self.assertEqual(snapshot["overall"]["percent"], 100)
        self.assertEqual(snapshot["overall"]["status"], "success")

    def test_invalid_step_status_is_rejected(self):
        reporter = PublishProgressReporter(
            None, AUTO_PUBLISH_DATASETS, persist=False,
        )

        with self.assertRaises(ValueError):
            reporter.finish_global("prepare", status="done")


class CompositeProgressTests(SimpleTestCase):
    """组合数据包是本轮发布的第七个逻辑进度项，但不属于叶子发布配置。"""

    def test_composite_progress_spec_carries_catalog_identity(self):
        from stocks import dataset_publish_progress as progress_module

        spec = progress_module.composite_progress_spec()

        self.assertEqual(spec["dataset_id"], "cn-all-in-one")
        self.assertEqual(spec["label"], "全部数据集")
        self.assertEqual(spec["kind"], "composite")
        self.assertNotIn(
            spec["dataset_id"],
            {item["dataset_id"] for item in AUTO_PUBLISH_DATASETS},
        )

    def test_reporter_with_composite_counts_seven_datasets(self):
        from stocks import dataset_publish_progress as progress_module

        specs = list(AUTO_PUBLISH_DATASETS) + [
            progress_module.composite_progress_spec(),
        ]
        reporter = PublishProgressReporter(None, specs, persist=False)
        snapshot = reporter.snapshot()

        self.assertEqual(snapshot["overall"]["totalDatasets"], 7)
        self.assertEqual(snapshot["overall"]["totalSteps"], 44)
        self.assertEqual(snapshot["datasets"][-1]["label"], "全部数据集")

    def test_job_initializes_reporter_with_seventh_composite_dataset(self):
        from stocks import dataset_auto_publish as auto_publish_module

        seen = []
        original = auto_publish_module.PublishProgressReporter

        def capture(task_run_id, specs, **kwargs):
            seen.extend(specs)
            return original(task_run_id, specs, **kwargs)

        with patch("stocks.dataset_auto_publish.PublishProgressReporter",
                   side_effect=capture), \
             patch("stocks.dataset_auto_publish.auto_publish_all",
                   return_value={}):
            auto_publish_module.auto_publish_job()

        self.assertEqual(len(seen), 7)
        self.assertEqual(seen[-1]["dataset_id"], "cn-all-in-one")
        self.assertEqual(seen[-1]["label"], "全部数据集")
