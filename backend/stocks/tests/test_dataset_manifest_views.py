"""数据集 Manifest 只读接口测试。

覆盖正常读取与各类错误路径：版本不存在（404）、文件与登记不一致（409）、
非法复权方式（400）。
"""

import json
import os
import shutil
import tempfile
from datetime import date, datetime
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase
from rest_framework.test import APIClient, APIRequestFactory

from stocks.dataset_manifest import DatasetSpec, build_manifest
from stocks.dataset_publish import publish_manifest
from stocks.dataset_quality import PASSED, QualityReport
from stocks.tests.manifest_fixture_conn import ManifestFixtureConn
from views.dataset_manifest_views import (
    DatasetRegistrationView,
    DatasetVersionDetailView,
    DatasetVersionListView,
)

TABLES = {"none": "stock_daily", "qfq": "stock_daily_qfq_v", "hfq": "stock_daily_hfq_v"}
START, END = date(2024, 1, 1), date(2024, 12, 31)
FIXED_TIME = datetime(2026, 8, 11, 22, 0, 0)


BuildConn = ManifestFixtureConn


class MemoryConn:
    """内存版本表，供视图测试复用已发布数据。

    INSERT 存 10 列（含 manifest_json），而 SELECT 只投影 9 列
    （不含 manifest_json），与 dataset_publish 中的查询一致。
    """

    SELECT_COLUMNS = (0, 1, 2, 3, 4, 5, 6, 8, 9)

    def __init__(self):
        self.rows = []

    def execute(self, sql, params=None, *args, **kwargs):
        stripped = " ".join(sql.split())
        if stripped.startswith("CREATE TABLE"):
            return []
        if stripped.startswith("INSERT INTO"):
            self.rows.append(tuple(params[0]))
            return []
        if stripped.startswith("SELECT") and "dataset_manifest_versions" in stripped:
            dataset_id = (params or {}).get("dataset_id")
            version = (params or {}).get("version")
            matched = [r for r in self.rows
                       if (dataset_id is None or r[0] == dataset_id)
                       and (version is None or r[1] == version)]
            matched.reverse()
            return [tuple(r[i] for i in self.SELECT_COLUMNS) for r in matched]
        raise RuntimeError(f"unexpected SQL: {sql}")


def make_manifest(version="2026-08-11"):
    report = QualityReport(
        status=PASSED,
        issues=[],
        row_counts={table: 100 for table in TABLES.values()},
        date_ranges={},
    )
    return build_manifest(
        BuildConn(),
        DatasetSpec(dataset_id="cn-stock-daily", release_version=version,
                    tables=TABLES, coverage_start=START, coverage_end=END),
        quality_report=report, generated_at=FIXED_TIME,
    )


class ViewTestCase(SimpleTestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp(prefix="manifest-views-")
        self.conn = MemoryConn()
        self.factory = APIRequestFactory()
        manifest = make_manifest()
        self.record = publish_manifest(self.conn, manifest, base_dir=self.base)
        self.manifest = manifest
        # 视图通过 get_conn 取连接
        self.patcher = patch("views.dataset_manifest_views.get_conn",
                             return_value=self.conn)
        self.put_patcher = patch("views.dataset_manifest_views.put_conn")
        self.patcher.start()
        self.put_patcher.start()

    def tearDown(self):
        self.patcher.stop()
        self.put_patcher.stop()
        shutil.rmtree(self.base, ignore_errors=True)

    def body(self, response):
        # DRF Response 需先 render 才能读 .content；优先用 .data
        if hasattr(response, "data"):
            return response.data
        return json.loads(response.content.decode("utf-8"))


class VersionListViewTests(ViewTestCase):
    def test_lists_published_versions(self):
        response = DatasetVersionListView.as_view()(self.factory.get("/datasets/versions"))
        self.assertEqual(response.status_code, 200)
        body = self.body(response)
        self.assertTrue(body["success"])
        self.assertEqual(body["count"], 1)
        self.assertEqual(body["versions"][0]["datasetId"], "cn-stock-daily")

    def test_filters_by_dataset_id(self):
        response = DatasetVersionListView.as_view()(
            self.factory.get("/datasets/versions", {"dataset_id": "other"}))
        body = self.body(response)
        self.assertEqual(body["count"], 0)

    def test_empty_list_is_success(self):
        self.conn.rows.clear()
        response = DatasetVersionListView.as_view()(self.factory.get("/datasets/versions"))
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.body(response)["count"], 0)


class CompositeOverviewTests(ViewTestCase):
    """概览里的组合项要带出已发布 bundle 的冻结成员，供界面展示。"""

    # 概览会读 TaskRun（进度快照），需要真实数据库
    databases = {"default"}

    def test_overview_exposes_frozen_bundle_members(self):
        from stocks.dataset_publish import publish_dataset_bundle
        from stocks.tests.bundle_fixture import make_test_bundle
        from views.dataset_manifest_views import DatasetOverviewView

        bundle = make_test_bundle()
        publish_dataset_bundle(self.conn, bundle, base_dir=self.base)

        response = DatasetOverviewView.as_view()(self.factory.get("/x"))
        body = self.body(response)
        composite = next(
            item for item in body["datasets"]
            if item["dataset_id"] == "cn-all-in-one"
        )
        self.assertEqual(composite["kind"], "composite")
        self.assertEqual(len(composite["members"]), 7)
        self.assertEqual(composite["bundleHash"], bundle["bundleHash"])
        self.assertEqual(composite["coverageEnd"], bundle["coverage"]["end"])
        self.assertEqual(composite["members"][0]["version"],
                         bundle["members"][0]["version"])


class BundleArtifactViewTests(ViewTestCase):
    """组合包与 Manifest 共用版本表，接口必须按产物类型返回对应正文。"""

    def setUp(self):
        super().setUp()
        from stocks.dataset_publish import publish_dataset_bundle
        from stocks.tests.bundle_fixture import make_test_bundle
        self.bundle = make_test_bundle()
        self.bundle_record = publish_dataset_bundle(
            self.conn, self.bundle, base_dir=self.base)

    def test_bundle_version_detail_returns_bundle_payload(self):
        response = DatasetVersionDetailView.as_view()(
            self.factory.get("/x"),
            dataset_id=self.bundle_record.dataset_id,
            version=self.bundle_record.version,
        )
        self.assertEqual(response.status_code, 200)
        body = self.body(response)
        self.assertEqual(body["artifactType"], "dataset_bundle")
        self.assertEqual(body["bundle"]["bundleHash"], self.bundle["bundleHash"])
        self.assertEqual(body["bundle"]["members"],
                         self.bundle["members"])
        self.assertIsNone(body["manifest"])

    def test_manifest_version_detail_still_returns_manifest(self):
        response = DatasetVersionDetailView.as_view()(
            self.factory.get("/x"),
            dataset_id="cn-stock-daily", version="2026-08-11")
        body = self.body(response)
        self.assertEqual(body["artifactType"], "manifest")
        self.assertEqual(body["manifest"]["manifestHash"],
                         self.manifest["manifestHash"])
        self.assertIsNone(body["bundle"])

    def test_bundle_registration_endpoint_returns_bundle_hash(self):
        response = DatasetRegistrationView.as_view()(
            self.factory.get("/x"),
            dataset_id=self.bundle_record.dataset_id,
            version=self.bundle_record.version,
        )
        self.assertEqual(response.status_code, 200)
        body = self.body(response)
        self.assertEqual(body["request"]["manifestHash"],
                         self.bundle["bundleHash"])
        self.assertEqual(body["request"]["storageMode"], "bundle")
        self.assertEqual(body["request"]["schemaVersion"], "dataset-bundle-v1")


class VersionDetailViewTests(ViewTestCase):
    def test_returns_manifest(self):
        response = DatasetVersionDetailView.as_view()(
            self.factory.get("/x"), dataset_id="cn-stock-daily", version="2026-08-11")
        self.assertEqual(response.status_code, 200)
        body = self.body(response)
        self.assertTrue(body["success"])
        self.assertEqual(body["manifest"]["manifestHash"],
                         self.manifest["manifestHash"])
        self.assertEqual(body["version"]["version"], "2026-08-11")

    def test_unknown_version_returns_404(self):
        response = DatasetVersionDetailView.as_view()(
            self.factory.get("/x"), dataset_id="cn-stock-daily", version="nope")
        self.assertEqual(response.status_code, 404)
        self.assertFalse(self.body(response)["success"])

    def test_missing_file_returns_409(self):
        os.remove(self.record.manifest_path)
        response = DatasetVersionDetailView.as_view()(
            self.factory.get("/x"), dataset_id="cn-stock-daily", version="2026-08-11")
        self.assertEqual(response.status_code, 409)

    def test_tampered_file_returns_409(self):
        with open(self.record.manifest_path, "w", encoding="utf-8") as handle:
            json.dump({"manifestHash": "sha256:tampered"}, handle)
        response = DatasetVersionDetailView.as_view()(
            self.factory.get("/x"), dataset_id="cn-stock-daily", version="2026-08-11")
        self.assertEqual(response.status_code, 409)


class RegistrationViewTests(ViewTestCase):
    def test_returns_registration_payload(self):
        response = DatasetRegistrationView.as_view()(
            self.factory.get("/x"), dataset_id="cn-stock-daily", version="2026-08-11")
        self.assertEqual(response.status_code, 200)
        body = self.body(response)
        self.assertTrue(body["success"])
        request = body["request"]
        self.assertEqual(request["id"], "cn-stock-daily")
        self.assertEqual(request["manifestHash"], self.manifest["manifestHash"])
        self.assertEqual(request["adjustmentMode"], "hfq")
        self.assertEqual(request["displayName"], "A 股个股日线")
        self.assertEqual(body["endpoint"], "POST /api/v1/admin/datasets")

    def test_adjustment_mode_selectable(self):
        for mode in ("qfq", "hfq"):
            response = DatasetRegistrationView.as_view()(
                self.factory.get("/x", {"adjustment_mode": mode}),
                dataset_id="cn-stock-daily", version="2026-08-11")
            self.assertEqual(self.body(response)["request"]["adjustmentMode"], mode)

    def test_invalid_adjustment_mode_returns_400(self):
        response = DatasetRegistrationView.as_view()(
            self.factory.get("/x", {"adjustment_mode": "bogus"}),
            dataset_id="cn-stock-daily", version="2026-08-11")
        self.assertEqual(response.status_code, 400)

    def test_unknown_version_returns_404(self):
        response = DatasetRegistrationView.as_view()(
            self.factory.get("/x"), dataset_id="cn-stock-daily", version="nope")
        self.assertEqual(response.status_code, 404)

    def test_note_mentions_publish_step(self):
        response = DatasetRegistrationView.as_view()(
            self.factory.get("/x"), dataset_id="cn-stock-daily", version="2026-08-11")
        self.assertIn("ready", self.body(response)["note"])


class RouteWiringTests(SimpleTestCase):
    def test_routes_registered(self):
        from django.urls import get_resolver

        def walk(patterns, prefix=""):
            out = []
            for item in patterns:
                if hasattr(item, "url_patterns"):
                    out += walk(item.url_patterns, prefix + str(item.pattern))
                else:
                    out.append(prefix + str(item.pattern))
            return out

        urls = walk(get_resolver().url_patterns)
        self.assertTrue(any("datasets/versions" in u for u in urls))
        self.assertTrue(any(u.endswith("/registration") for u in urls))


class DatasetPublishTests(TestCase):
    """手动发布入口：提交、去重、最近一次记录。

    发布逻辑本身（版本号推导、质量门禁）在 test_dataset_publish / test_dataset_auto_publish
    覆盖，这里只管接口把请求正确接到调度器上。
    """

    def setUp(self):
        from views.dataset_manifest_views import PUBLISH_FUNCTION
        self.client = APIClient()
        self.func = PUBLISH_FUNCTION

    def _run(self, started=None, stopped=None, success=None,
             name="手动发布数据集", progress=""):
        from stocks.models import TaskRun
        return TaskRun.objects.create(
            name=name, func=self.func, started=started, stopped=stopped,
            success=success, progress=progress,
        )

    def test_post_triggers_publish(self):
        created = {}

        def fake_trigger(name, func, args=None, kwargs=None):
            created["run"] = self._run()
            return created["run"]

        with patch("stocks.scheduler_light.is_running", return_value=True), \
                patch("stocks.scheduler_light.trigger_now", side_effect=fake_trigger) as trigger:
            response = self.client.post("/api/datasets/publish")

        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.data["task_id"], str(created["run"].id))
        trigger.assert_called_once_with("手动发布数据集", self.func, [], {})

    def test_post_targets_selected_dataset(self):
        created = {}

        def fake_trigger(name, func, args=None, kwargs=None):
            created["run"] = self._run()
            return created["run"]

        with patch("stocks.scheduler_light.is_running", return_value=True), \
                patch("stocks.scheduler_light.trigger_now",
                      side_effect=fake_trigger) as trigger:
            response = self.client.post(
                "/api/datasets/publish",
                {"dataset_ids": ["cn-etf-daily"]},
                format="json",
            )

        self.assertEqual(response.status_code, 202)
        trigger.assert_called_once_with(
            "手动发布数据集", self.func, [],
            {"dataset_ids": ["cn-etf-daily"]},
        )

    def test_post_rejects_unknown_dataset_id(self):
        with patch("stocks.scheduler_light.trigger_now") as trigger:
            response = self.client.post(
                "/api/datasets/publish",
                {"dataset_ids": ["not-a-dataset"]},
                format="json",
            )

        self.assertEqual(response.status_code, 400)
        trigger.assert_not_called()

    def test_post_rejects_empty_dataset_list(self):
        with patch("stocks.scheduler_light.trigger_now") as trigger:
            response = self.client.post(
                "/api/datasets/publish",
                {"dataset_ids": []},
                format="json",
            )

        self.assertEqual(response.status_code, 400)
        trigger.assert_not_called()

    def test_post_returns_active_run_without_triggering_again(self):
        from django.utils import timezone
        run = self._run(started=timezone.now())
        with patch("stocks.scheduler_light.trigger_now") as trigger:
            response = self.client.post("/api/datasets/publish")

        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.data["task"]["id"], run.id)
        trigger.assert_not_called()

    def test_get_returns_latest_run(self):
        self._run()
        latest = self._run()
        response = self.client.get("/api/datasets/publish")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["task"]["id"], latest.id)

    def test_get_includes_parsed_progress(self):
        run = self._run(progress='{"schemaVersion": 1, "overall": {"percent": 25}}')

        response = self.client.get("/api/datasets/publish")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["task"]["id"], run.id)
        self.assertEqual(response.data["task"]["progress"]["overall"]["percent"], 25)
        self.assertIn("progressUpdatedAt", response.data["task"])

    def test_get_tolerates_malformed_progress(self):
        run = self._run(progress="{not-json")

        response = self.client.get("/api/datasets/publish")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["task"]["id"], run.id)
        self.assertIsNone(response.data["task"]["progress"])


class DatasetOverviewTests(TestCase):
    def setUp(self):
        self.client = APIClient()

    def test_overview_reports_eight_publish_datasets(self):
        with patch("views.dataset_manifest_views.get_conn",
                   return_value=object()), \
             patch("views.dataset_manifest_views.put_conn"), \
             patch("views.dataset_manifest_views.list_published",
                   return_value=[]):
            response = self.client.get("/api/datasets/overview")

        self.assertEqual(response.status_code, 200)
        # 发布目录：7 个叶子 + 1 个组合包 = 8。
        # sourceDatasetCount 只统计有 CSV 归档目录的数据集，拥挤度不经 CSV 装载，
        # 因此仍是 8 个。
        self.assertEqual(response.data["summary"]["publishDatasetCount"], 8)
        self.assertEqual(response.data["summary"]["sourceDatasetCount"], 8)
        self.assertEqual(len(response.data["datasets"]), 8)

    def test_overview_composite_row_exposes_kind_and_details(self):
        with patch("views.dataset_manifest_views.get_conn",
                   return_value=object()), \
             patch("views.dataset_manifest_views.put_conn"), \
             patch("views.dataset_manifest_views.list_published",
                   return_value=[]):
            response = self.client.get("/api/datasets/overview")

        composite = response.data["datasets"][0]
        self.assertEqual(composite["dataset_id"], "cn-all-in-one")
        self.assertEqual(composite["kind"], "composite")
        self.assertEqual(composite["capability"], "backtest_composite")
        self.assertIn("purpose", composite["details"])
        self.assertEqual(len(composite["componentDatasetIds"]), 7)
        self.assertTrue(all("details" in item for item in response.data["datasets"]))

    def test_version_read_failure_keeps_catalog_visible(self):
        with patch("views.dataset_manifest_views.get_conn",
                   return_value=object()), \
             patch("views.dataset_manifest_views.put_conn"), \
             patch("views.dataset_manifest_views.list_published",
                   side_effect=ConnectionError("down")):
            response = self.client.get("/api/datasets/overview")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(response.data["datasets"]), 8)
        self.assertTrue(response.data["warnings"])


class DatasetPublishHistoryTests(TestCase):
    def setUp(self):
        from views.dataset_manifest_views import PUBLISH_FUNCTION

        from stocks.models import TaskRun

        self.client = APIClient()
        self.publish_func = PUBLISH_FUNCTION
        self.TaskRun = TaskRun

    def test_history_returns_publish_runs_only(self):
        self.TaskRun.objects.create(
            name="其他任务", func="builtins:print",
        )
        published = self.TaskRun.objects.create(
            name="手动发布数据集",
            func=self.publish_func,
            progress=json.dumps({
                "schemaVersion": 1,
                "summary": {"unchanged": 6},
            }),
        )

        response = self.client.get("/api/datasets/publish/history?limit=10")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["count"], 1)
        self.assertEqual(response.data["items"][0]["id"], published.id)
        self.assertEqual(response.data["items"][0]["trigger"], "manual")
        self.assertEqual(
            response.data["items"][0]["summary"]["unchanged"], 6,
        )
