"""Helix 登记请求体导出测试。

字段须与 Helix 的 DatasetAdminRequest（Java record）组件名一致，
否则登记接口反序列化后取不到值。
"""

import json
from datetime import date, datetime

from django.test import SimpleTestCase

from stocks.dataset_bundle import REQUIRED_BUNDLE_MEMBERS
from stocks.dataset_manifest import DatasetSpec, build_manifest
from stocks.dataset_publish import PublishedVersion
from stocks.dataset_quality import PASSED, QualityReport
from stocks.tests.bundle_fixture import make_test_bundle
from stocks.dataset_registration import (
    RegistrationExportError,
    build_registration_request,
    export_registration_from_published,
)
from stocks.tests.manifest_fixture_conn import ManifestFixtureConn

TABLES = {"none": "stock_daily", "qfq": "stock_daily_qfq_v", "hfq": "stock_daily_hfq_v"}
START, END = date(2024, 1, 1), date(2024, 12, 31)
FIXED_TIME = datetime(2026, 8, 11, 22, 0, 0)

# Helix DatasetAdminRequest 的组件名（Java record 字段）
HELIX_FIELDS = {
    "id", "version", "manifestHash", "adjustmentMode", "coverageStart",
    "coverageEnd", "qualityStatus", "sourceProvider", "licenseType", "market",
    "frequency", "timeZone", "serviceStatus", "generatedAt", "qualityReportRef",
    "pointInTimeSupport", "schemaVersion", "manifestJson", "componentCoverage",
    "latestCompleteTradingDate", "commonBacktestEnd", "pointInTime", "storageMode",
    "displayName",
}


FakeConn = ManifestFixtureConn


def make_manifest(**spec_overrides):
    base = dict(dataset_id="cn-stock-daily", release_version="2026-08-11",
                tables=TABLES, coverage_start=START, coverage_end=END,
                storage_mode="versioned_view", source_cutoffs={"stock_daily": "101"},
                execution_mappings={"daily": TABLES, "auxiliary": {}})
    base.update(spec_overrides)
    report = QualityReport(status=PASSED, issues=[], row_counts={"stock_daily": 100},
                           date_ranges={})
    return build_manifest(FakeConn(), DatasetSpec(**base), quality_report=report,
                          generated_at=FIXED_TIME)


class RequiredFieldTests(SimpleTestCase):
    def test_required_fields_present(self):
        payload = build_registration_request(make_manifest())
        for key in ("id", "version", "manifestHash", "adjustmentMode",
                    "coverageStart", "coverageEnd", "qualityStatus", "manifestJson"):
            self.assertIn(key, payload)
            self.assertTrue(payload[key] not in (None, ""))

    def test_identity_matches_manifest(self):
        manifest = make_manifest()
        payload = build_registration_request(manifest)
        self.assertEqual(payload["id"], manifest["datasetId"])
        self.assertEqual(payload["version"], manifest["releaseVersion"])
        self.assertEqual(payload["manifestHash"], manifest["manifestHash"])

    def test_coverage_is_iso_strings(self):
        payload = build_registration_request(make_manifest())
        self.assertEqual(payload["coverageStart"], "2024-01-01")
        self.assertEqual(payload["coverageEnd"], "2024-12-31")

    def test_manifest_json_is_embedded_whole(self):
        manifest = make_manifest()
        payload = build_registration_request(manifest)
        self.assertEqual(payload["manifestJson"]["manifestHash"],
                         manifest["manifestHash"])
        self.assertEqual(payload["manifestJson"]["sourceType"], "clickhouse")

    def test_component_coverage_is_derived_from_manifest_components(self):
        payload = build_registration_request(make_manifest())

        self.assertEqual(payload["componentCoverage"], {
            "daily": {"start": "2024-01-01", "end": "2024-12-31"},
        })

    def test_catalog_only_component_coverage_uses_auxiliary_components(self):
        manifest = make_manifest(
            tables=None,
            backtest_daily_execution=False,
            component_tables={"financial": ("stock_fin",)},
            source_cutoffs={"stock_fin": "202"},
            execution_mappings={"daily": {}, "auxiliary": {}},
        )

        payload = build_registration_request(manifest)

        self.assertEqual(payload["componentCoverage"], {
            "financial": {"start": "2024-01-01", "end": "2024-12-31"},
        })

    def test_only_helix_known_fields_emitted(self):
        payload = build_registration_request(make_manifest())
        unknown = set(payload.keys()) - HELIX_FIELDS
        self.assertEqual(unknown, set(), f"出现 Helix 不认识的字段: {unknown}")


class OptionalFieldTests(SimpleTestCase):
    def test_metadata_is_carried_over(self):
        payload = build_registration_request(make_manifest())
        self.assertEqual(payload["market"], "CN_A_SHARE")
        self.assertEqual(payload["frequency"], "1d")
        self.assertEqual(payload["timeZone"], "Asia/Shanghai")
        self.assertEqual(payload["storageMode"], "versioned_view")
        self.assertEqual(payload["schemaVersion"], "v2")

    def test_known_dataset_gets_stable_display_name(self):
        payload = build_registration_request(make_manifest())
        self.assertEqual(payload["displayName"], "A 股个股日线")

    def test_display_name_override_is_trimmed(self):
        payload = build_registration_request(make_manifest(), display_name="  自定义日线  ")
        self.assertEqual(payload["displayName"], "自定义日线")

    def test_unknown_dataset_omits_display_name(self):
        manifest = make_manifest(dataset_id="cn-custom-data")
        payload = build_registration_request(manifest)
        self.assertNotIn("displayName", payload)

    def test_display_name_rejects_over_120_characters(self):
        with self.assertRaises(RegistrationExportError):
            build_registration_request(make_manifest(), display_name="数" * 121)

    def test_quality_report_ref_omitted_when_not_provided(self):
        payload = build_registration_request(make_manifest())
        self.assertNotIn("qualityReportRef", payload)

    def test_quality_report_ref_included_when_provided(self):
        payload = build_registration_request(
            make_manifest(), quality_report_ref="artifact://dataset/1")
        self.assertEqual(payload["qualityReportRef"], "artifact://dataset/1")

    def test_service_status_omitted_when_not_provided(self):
        payload = build_registration_request(make_manifest())
        self.assertNotIn("serviceStatus", payload)

    def test_point_in_time_support_derived_from_financials(self):
        payload = build_registration_request(
            make_manifest(point_in_time={"financials": True, "indexConstituents": False}))
        self.assertTrue(payload["pointInTimeSupport"])
        self.assertEqual(payload["pointInTime"],
                         {"financials": True, "indexConstituents": False})

    def test_point_in_time_support_false_by_default(self):
        payload = build_registration_request(make_manifest())
        self.assertFalse(payload["pointInTimeSupport"])


class AdjustmentModeTests(SimpleTestCase):
    def test_executable_daily_defaults_to_hfq_for_callback(self):
        payload = build_registration_request(make_manifest())

        self.assertEqual(payload["adjustmentMode"], "hfq")
        self.assertEqual(payload["manifestJson"]["adjustmentModes"], ["none", "qfq", "hfq"])

    def test_catalog_only_defaults_to_none(self):
        manifest = make_manifest(
            tables=None,
            backtest_daily_execution=False,
            component_tables={"financial": ("stock_fin",)},
            source_cutoffs={"stock_fin": "202"},
            execution_mappings={"daily": {}, "auxiliary": {}},
        )

        payload = build_registration_request(manifest)

        self.assertEqual(payload["adjustmentMode"], "none")
        self.assertEqual(payload["manifestJson"]["adjustmentModes"], [])

    def test_each_mode_accepted(self):
        for mode in ("none", "qfq", "hfq"):
            payload = build_registration_request(make_manifest(), adjustment_mode=mode)
            self.assertEqual(payload["adjustmentMode"], mode)

    def test_invalid_mode_rejected(self):
        for bad in ("qfq_v", "", "NONE", "前复权"):
            with self.assertRaises(RegistrationExportError):
                build_registration_request(make_manifest(), adjustment_mode=bad)


class ValidationTests(SimpleTestCase):
    def test_missing_coverage_rejected(self):
        manifest = make_manifest()
        del manifest["coverage"]
        with self.assertRaises(RegistrationExportError):
            build_registration_request(manifest)

    def test_missing_manifest_hash_rejected(self):
        manifest = make_manifest()
        del manifest["manifestHash"]
        with self.assertRaises(RegistrationExportError):
            build_registration_request(manifest)

    def test_bad_coverage_date_rejected(self):
        manifest = make_manifest()
        manifest["coverage"]["start"] = "not-a-date"
        with self.assertRaises(RegistrationExportError):
            build_registration_request(manifest)

    def test_payload_is_json_serialisable(self):
        json.dumps(build_registration_request(make_manifest()))


class ExportFromPublishedTests(SimpleTestCase):
    def _record(self, manifest, **overrides):
        base = dict(
            dataset_id=manifest["datasetId"], version=manifest["releaseVersion"],
            manifest_hash=manifest["manifestHash"],
            coverage_start=START, coverage_end=END,
            quality_status=manifest["qualityStatus"], storage_mode="versioned_view",
            manifest_path="/tmp/x/manifest.json", published_at=FIXED_TIME,
        )
        base.update(overrides)
        return PublishedVersion(**base)

    def test_export_matches_published_record(self):
        manifest = make_manifest()
        payload = export_registration_from_published(self._record(manifest), manifest)
        self.assertEqual(payload["manifestHash"], manifest["manifestHash"])

    def test_hash_mismatch_rejected(self):
        manifest = make_manifest()
        record = self._record(manifest, manifest_hash="sha256:" + "0" * 64)
        with self.assertRaises(Exception):
            export_registration_from_published(record, manifest)

    def test_coverage_mismatch_rejected(self):
        manifest = make_manifest()
        record = self._record(manifest, coverage_end=date(2024, 11, 30))
        with self.assertRaises(RegistrationExportError):
            export_registration_from_published(record, manifest)


class BundleRegistrationTests(SimpleTestCase):
    """组合清单没有 manifestHash/components，登记包必须改从 bundleHash/members 导出。"""

    def test_registration_export_uses_bundle_hash(self):
        bundle = make_test_bundle()
        request = build_registration_request(bundle)
        self.assertEqual(request["id"], "cn-all-in-one")
        self.assertEqual(request["manifestHash"], bundle["bundleHash"])
        self.assertEqual(request["schemaVersion"], "dataset-bundle-v1")
        self.assertEqual(request["storageMode"], "bundle")
        self.assertEqual(request["adjustmentMode"], "hfq")
        self.assertEqual(set(request["componentCoverage"]),
                         set(REQUIRED_BUNDLE_MEMBERS))

    def test_bundle_manifest_json_is_embedded_whole(self):
        bundle = make_test_bundle()
        request = build_registration_request(bundle)
        self.assertEqual(request["manifestJson"], bundle)
        self.assertEqual(len(request["manifestJson"]["members"]), 7)

    def test_bundle_declares_financial_point_in_time(self):
        bundle = make_test_bundle()
        request = build_registration_request(bundle)
        self.assertTrue(request["pointInTime"]["financials"])
        self.assertTrue(request["pointInTimeSupport"])

    def test_export_from_published_bundle_uses_bundle_hash(self):
        bundle = make_test_bundle()
        record = PublishedVersion(
            dataset_id=bundle["datasetId"],
            version=bundle["releaseVersion"],
            manifest_hash=bundle["bundleHash"],
            coverage_start=date.fromisoformat(bundle["coverage"]["start"]),
            coverage_end=date.fromisoformat(bundle["coverage"]["end"]),
            quality_status=bundle["qualityStatus"],
            storage_mode="bundle",
            manifest_path="/tmp/x/bundle.json",
            published_at=FIXED_TIME,
        )
        payload = export_registration_from_published(record, bundle)
        self.assertEqual(payload["manifestHash"], bundle["bundleHash"])
        self.assertEqual(payload["storageMode"], "bundle")
