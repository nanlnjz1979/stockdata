"""Manifest 落盘与发布测试。

重点是**版本不可变**：同 (dataset_id, version) 不得覆盖，无论磁盘还是版本表
已有记录都要拒绝。其次是路径安全（dataset/version 不得穿越目录）。
"""

import json
import os
import shutil
import tempfile
from datetime import date, datetime

from django.test import SimpleTestCase

from stocks.dataset_manifest import DatasetSpec, build_manifest
from stocks.dataset_publish import (
    MANIFEST_FILENAME,
    PublishError,
    VersionAlreadyPublished,
    find_published,
    list_published,
    manifest_dir,
    publish_manifest,
    read_published_manifest,
)
from stocks.dataset_quality import PASSED, QualityReport
from stocks.tests.bundle_fixture import make_test_bundle
from stocks.tests.manifest_fixture_conn import ManifestFixtureConn

TABLES = {"none": "stock_daily", "qfq": "stock_daily_qfq_v", "hfq": "stock_daily_hfq_v"}
START, END = date(2024, 1, 1), date(2024, 12, 31)
FIXED_TIME = datetime(2026, 8, 11, 22, 0, 0)


class FakeConn:
    """记录 INSERT 并支持版本表查询的内存实现。"""

    def __init__(self):
        self.rows = []
        self.ddl = []

    def execute(self, sql, params=None, *args, **kwargs):
        stripped = " ".join(sql.split())
        if stripped.startswith("CREATE TABLE"):
            self.ddl.append(stripped)
            return []
        if stripped.startswith("INSERT INTO"):
            # 单行插入，字段顺序与 dataset_publish 中的 INSERT 一致
            self.rows.append(tuple(params[0]))
            return []
        if stripped.startswith("SELECT") and "dataset_manifest_versions" in stripped:
            dataset_id = (params or {}).get("dataset_id")
            version = (params or {}).get("version")
            matched = [r for r in self.rows
                       if (dataset_id is None or r[0] == dataset_id)
                       and (version is None or r[1] == version)]
            matched.reverse()
            # INSERT 存 10 列（含 manifest_json），SELECT 只投影 9 列（不含）
            return [tuple(r[i] for i in (0, 1, 2, 3, 4, 5, 6, 8, 9)) for r in matched]
        raise RuntimeError(f"unexpected SQL: {sql}")


def make_manifest(dataset_id="cn-stock-daily", version="2026-08-11"):
    report = QualityReport(
        status=PASSED,
        issues=[],
        row_counts={
            "stock_daily": 100,
            "stock_daily_qfq_v": 100,
            "stock_daily_hfq_v": 100,
        },
        date_ranges={},
    )
    return build_manifest(
        ManifestFixtureConn(),
        DatasetSpec(dataset_id=dataset_id, release_version=version, tables=TABLES,
                    coverage_start=START, coverage_end=END),
        quality_report=report, generated_at=FIXED_TIME,
    )


class PublishTestCase(SimpleTestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp(prefix="manifest-publish-")
        self.conn = FakeConn()

    def tearDown(self):
        shutil.rmtree(self.base, ignore_errors=True)


class PathSafetyTests(PublishTestCase):
    def test_valid_path_under_datasets_root(self):
        path = manifest_dir(self.base, "cn-stock-daily", "2026-08-11")
        self.assertTrue(path.startswith(os.path.join(self.base, "datasets")))

    def test_traversal_in_dataset_id_rejected(self):
        for bad in ("../../etc", "..", "a/b", "", "Bad", "UPPER"):
            with self.assertRaises(PublishError):
                manifest_dir(self.base, bad, "v1")

    def test_traversal_in_version_rejected(self):
        for bad in ("../../etc/passwd", "..", "a/b", "", "-lead"):
            with self.assertRaises(PublishError):
                manifest_dir(self.base, "ok", bad)


class PublishTests(PublishTestCase):
    def test_publish_writes_file_and_registers(self):
        manifest = make_manifest()
        record = publish_manifest(self.conn, manifest, base_dir=self.base)

        self.assertEqual(record.dataset_id, "cn-stock-daily")
        self.assertEqual(record.version, "2026-08-11")
        self.assertEqual(record.manifest_hash, manifest["manifestHash"])
        self.assertTrue(os.path.exists(record.manifest_path))
        self.assertTrue(record.manifest_path.endswith(MANIFEST_FILENAME))

        with open(record.manifest_path, encoding="utf-8") as handle:
            on_disk = json.load(handle)
        self.assertEqual(on_disk["manifestHash"], manifest["manifestHash"])

    def test_published_record_has_expected_fields(self):
        record = publish_manifest(self.conn, make_manifest(), base_dir=self.base)
        payload = record.as_dict()
        for key in ("datasetId", "version", "manifestHash", "coverageStart",
                    "coverageEnd", "qualityStatus", "storageMode", "manifestPath"):
            self.assertIn(key, payload)
        self.assertEqual(payload["coverageStart"], "2024-01-01")

    def test_version_table_is_created(self):
        publish_manifest(self.conn, make_manifest(), base_dir=self.base)
        self.assertTrue(any("CREATE TABLE" in ddl for ddl in self.conn.ddl))


class ImmutabilityTests(PublishTestCase):
    def test_republish_same_version_is_rejected(self):
        manifest = make_manifest()
        publish_manifest(self.conn, manifest, base_dir=self.base)
        with self.assertRaises(VersionAlreadyPublished):
            publish_manifest(self.conn, manifest, base_dir=self.base)

    def test_republish_with_changed_data_is_rejected(self):
        publish_manifest(self.conn, make_manifest(), base_dir=self.base)
        # 同名版本但内容不同（模拟改了数据想覆盖）
        changed = make_manifest(version="2026-08-11")
        changed["coverage"]["end"] = "2024-11-30"
        from stocks.manifest_hash import manifest_sha256
        changed["manifestHash"] = manifest_sha256(changed)
        with self.assertRaises(VersionAlreadyPublished):
            publish_manifest(self.conn, changed, base_dir=self.base)

    def test_orphan_file_on_disk_is_rejected(self):
        # 磁盘有产物但版本表没有 -> 不一致状态，不擅自覆盖
        target = manifest_dir(self.base, "cn-stock-daily", "2026-08-11")
        os.makedirs(target, exist_ok=True)
        with open(os.path.join(target, MANIFEST_FILENAME), "w", encoding="utf-8") as handle:
            handle.write("{}")
        with self.assertRaises(VersionAlreadyPublished):
            publish_manifest(self.conn, make_manifest(), base_dir=self.base)

    def test_new_version_is_allowed(self):
        first = publish_manifest(self.conn, make_manifest(version="2026-08-11"),
                                 base_dir=self.base)
        second = publish_manifest(self.conn, make_manifest(version="2026-08-12"),
                                  base_dir=self.base)
        self.assertNotEqual(first.manifest_path, second.manifest_path)
        self.assertNotEqual(first.version, second.version)

    def test_existing_file_is_not_overwritten(self):
        first = publish_manifest(self.conn, make_manifest(), base_dir=self.base)
        with open(first.manifest_path, encoding="utf-8") as handle:
            before = handle.read()
        try:
            publish_manifest(self.conn, make_manifest(), base_dir=self.base)
        except VersionAlreadyPublished:
            pass
        with open(first.manifest_path, encoding="utf-8") as handle:
            self.assertEqual(handle.read(), before)


class RegistrationRollbackTests(PublishTestCase):
    """登记（INSERT 版本表）失败时必须回滚已落盘的文件，保证「文件存在 ⟺ 已登记」。"""

    class FailingInsertConn(FakeConn):
        def execute(self, sql, params=None, *args, **kwargs):
            if " ".join(sql.split()).startswith("INSERT INTO"):
                raise RuntimeError("clickhouse insert failed")
            return super().execute(sql, params, *args, **kwargs)

    def test_failed_registration_removes_written_file(self):
        target_dir = manifest_dir(self.base, "cn-stock-daily", "2026-08-11")
        target_path = os.path.join(target_dir, MANIFEST_FILENAME)

        with self.assertRaises(RuntimeError):
            publish_manifest(self.FailingInsertConn(), make_manifest(), base_dir=self.base)

        # 文件被回滚，不会残留「有文件、无登记」的孤儿
        self.assertFalse(os.path.exists(target_path))

    def test_retry_after_failed_registration_succeeds(self):
        manifest = make_manifest()
        with self.assertRaises(RuntimeError):
            publish_manifest(self.FailingInsertConn(), manifest, base_dir=self.base)

        # 回滚干净后，用正常连接重试同一版本应能成功（而非被孤儿文件永久拒绝）
        record = publish_manifest(FakeConn(), manifest, base_dir=self.base)
        self.assertTrue(os.path.exists(record.manifest_path))


class QueryTests(PublishTestCase):
    def test_find_published_returns_record(self):
        publish_manifest(self.conn, make_manifest(), base_dir=self.base)
        found = find_published(self.conn, "cn-stock-daily", "2026-08-11")
        self.assertIsNotNone(found)
        self.assertEqual(found.version, "2026-08-11")

    def test_find_published_missing_returns_none(self):
        self.assertIsNone(find_published(self.conn, "cn-stock-daily", "nope"))

    def test_list_published_filters_by_dataset(self):
        publish_manifest(self.conn, make_manifest(), base_dir=self.base)
        publish_manifest(self.conn, make_manifest(dataset_id="other-set"), base_dir=self.base)
        self.assertEqual(len(list_published(self.conn)), 2)
        self.assertEqual(len(list_published(self.conn, "cn-stock-daily")), 1)

    def test_read_back_matches_published_hash(self):
        record = publish_manifest(self.conn, make_manifest(), base_dir=self.base)
        manifest = read_published_manifest(record)
        self.assertEqual(manifest["manifestHash"], record.manifest_hash)

    def test_read_back_detects_tampering(self):
        record = publish_manifest(self.conn, make_manifest(), base_dir=self.base)
        with open(record.manifest_path, "w", encoding="utf-8") as handle:
            json.dump({"manifestHash": "sha256:tampered"}, handle)
        with self.assertRaises(Exception):
            read_published_manifest(record)


class RejectsInvalidManifestTests(PublishTestCase):
    def test_manifest_without_hash_rejected(self):
        manifest = make_manifest()
        del manifest["manifestHash"]
        with self.assertRaises(Exception):
            publish_manifest(self.conn, manifest, base_dir=self.base)

    def test_tampered_manifest_rejected(self):
        manifest = make_manifest()
        manifest["coverage"]["end"] = "2025-12-31"
        with self.assertRaises(Exception):
            publish_manifest(self.conn, manifest, base_dir=self.base)

    def test_nothing_written_when_manifest_invalid(self):
        manifest = make_manifest()
        manifest["sourceType"] = "csv"
        try:
            publish_manifest(self.conn, manifest, base_dir=self.base)
        except Exception:
            pass
        self.assertFalse(os.path.exists(os.path.join(self.base, "datasets")))


class BundlePublishTests(PublishTestCase):
    """组合清单复用不可变发布路径，但落 bundle.json、以 bundleHash 为版本 hash。"""

    @staticmethod
    def _artifact_api():
        # 延迟导入：实现前这些名字不存在，避免模块级 ImportError 把既有回归测试一起拖红。
        from stocks.dataset_publish import (
            publish_dataset_bundle,
            published_artifact_hash,
            read_published_artifact,
            read_published_bundle,
        )
        return (publish_dataset_bundle, published_artifact_hash,
                read_published_artifact, read_published_bundle)

    def test_bundle_is_written_under_bundle_json_and_read_back(self):
        publish_dataset_bundle, _, _, read_published_bundle = self._artifact_api()
        bundle = make_test_bundle()
        record = publish_dataset_bundle(self.conn, bundle, base_dir=self.base)

        self.assertTrue(record.manifest_path.endswith("/bundle.json"))
        self.assertEqual(read_published_bundle(record), bundle)
        found = find_published(self.conn, "cn-all-in-one", bundle["releaseVersion"])
        self.assertIsNotNone(found)
        self.assertEqual(found.manifest_hash, bundle["bundleHash"])
        self.assertEqual(found.storage_mode, "bundle")

    def test_generic_artifact_reader_dispatches_by_storage_mode(self):
        publish_dataset_bundle, _, read_published_artifact, _ = self._artifact_api()
        manifest_record = publish_manifest(self.conn, make_manifest(), base_dir=self.base)
        self.assertEqual(
            read_published_artifact(manifest_record)["manifestHash"],
            manifest_record.manifest_hash,
        )
        bundle_record = publish_dataset_bundle(
            self.conn, make_test_bundle(), base_dir=self.base)
        self.assertEqual(
            read_published_artifact(bundle_record)["bundleHash"],
            bundle_record.manifest_hash,
        )

    def test_published_artifact_hash_is_uniform_for_both_types(self):
        publish_dataset_bundle, published_artifact_hash, _, _ = self._artifact_api()
        manifest_record = publish_manifest(self.conn, make_manifest(), base_dir=self.base)
        self.assertEqual(published_artifact_hash(manifest_record),
                         manifest_record.manifest_hash)
        bundle = make_test_bundle()
        bundle_record = publish_dataset_bundle(self.conn, bundle, base_dir=self.base)
        self.assertEqual(published_artifact_hash(bundle_record), bundle["bundleHash"])

    def test_bundle_republish_same_version_is_rejected(self):
        publish_dataset_bundle, _, _, _ = self._artifact_api()
        bundle = make_test_bundle()
        publish_dataset_bundle(self.conn, bundle, base_dir=self.base)
        with self.assertRaises(VersionAlreadyPublished):
            publish_dataset_bundle(self.conn, bundle, base_dir=self.base)

    def test_failed_bundle_registration_rolls_back_file(self):
        publish_dataset_bundle, _, _, _ = self._artifact_api()
        bundle = make_test_bundle()
        target_dir = manifest_dir(self.base, bundle["datasetId"], bundle["releaseVersion"])
        target_path = os.path.join(target_dir, "bundle.json")

        with self.assertRaises(RuntimeError):
            publish_dataset_bundle(
                RegistrationRollbackTests.FailingInsertConn(),
                bundle, base_dir=self.base)

        # 文件存在必须等价于已登记，否则后续同版本发布会被孤儿文件永久拒绝
        self.assertFalse(os.path.exists(target_path))
