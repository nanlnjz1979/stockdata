"""Manifest 构建器测试。

重点验证产出物能满足 Helix 的登记校验，而不只是「能构建出来」：

- 必需字段齐备且取值符合 Java 校验（sourceType / database / tables / coverage）
- 数值字段是 int 而非 float（否则跨语言 hash 不一致）
- generatedAt 是带时区偏移的 ISO-8601（Java 用 OffsetDateTime.parse）
- manifestHash 与内容自洽，且与 Java 实测结果一致
"""

import json
from copy import deepcopy
from datetime import date, datetime
from unittest.mock import patch

from django.test import SimpleTestCase

from stocks.ddl_introspection import collect_structure_catalog, structure_catalog_sha256
from stocks.dataset_manifest import (
    DatasetSpec,
    ManifestBuildError,
    build_manifest,
    verify_manifest,
)
from stocks.dataset_quality import PASSED, QualityReport
from stocks.manifest_hash import ManifestError, manifest_sha256
from stocks.tests.manifest_fixture_conn import ManifestFixtureConn, _default_objects

TABLES = {
    "none": "stock_daily",
    "qfq": "stock_daily_qfq_v",
    "hfq": "stock_daily_hfq_v",
}
BASE_SOURCE_CUTOFFS = {"fq_factor": "101", "stock_daily": "202"}
BASE_EXECUTION_MAPPINGS = {
    "daily": {
        "none": "stock_daily",
        "qfq": "stock_daily",
        "hfq": "stock_daily",
    },
    "auxiliary": {},
}
BASE_ADJUSTMENT_SOURCES = {
    "none": {"price": "stock_daily"},
    "qfq": {"price": "stock_daily", "factor": "fq_factor"},
    "hfq": {"price": "stock_daily", "factor": "fq_factor"},
}
START = date(2024, 1, 1)
END = date(2024, 12, 31)
FIXED_TIME = datetime(2026, 8, 11, 22, 0, 0)

# 由本文件 build() 的输入产出后，经 Helix 的 ManifestHashing.java
# （Jackson 2.17.2）实际运行复算所得。两侧一致才说明可交付登记。
# 注意：基准值与 build() 的输入严格绑定（rowCounts 含三张表、generatedAt 固定），
# 改动 build() 的输入必须同步重跑 Java 更新此值。
# 2026-11-01 更新：stock_fin 的 DDL 变更（指标列改 Nullable + 新增 visible_date /
# pit_status / source_updated_at / source_publish_date / raw_* 列）后，结构目录
# 的 DDL hash 随之变化，Manifest hash 同步更新。基准值已用 Helix 的
# ManifestHashing.java（Jackson 2.17.2）实际运行复算并与 Python 侧对齐。
JAVA_VERIFIED_HASH = (
    "sha256:0da41574e0b7750d32921d785d37d661898eb12b71e4fd6aac4f51894a738a37"
)


FakeConn = ManifestFixtureConn


def base_conn():
    objects = deepcopy(_default_objects())
    objects["fq_factor"] = {
        "engine": "ReplacingMergeTree",
        "columns": ("code", "date", "qfq", "hfq"),
        "ddl": (
            "CREATE TABLE default.fq_factor (code String, date DateTime, "
            "qfq Float64, hfq Float64) "
            "ENGINE = ReplacingMergeTree ORDER BY (code, date)"
        ),
    }
    return ManifestFixtureConn(objects=objects)


def spec(**overrides):
    base = dict(
        dataset_id="cn-stock-daily",
        release_version="2026-08-11",
        tables=TABLES,
        coverage_start=START,
        coverage_end=END,
    )
    base.update(overrides)
    return DatasetSpec(**base)


def healthy_report():
    return QualityReport(
        status=PASSED,
        issues=[],
        row_counts={"stock_daily": 100, "stock_daily_qfq_v": 100, "stock_daily_hfq_v": 100},
        date_ranges={},
    )


def build_catalog_only():
    report = QualityReport(
        status=PASSED,
        issues=[],
        row_counts={"stock_daily": 100},
        date_ranges={},
    )
    return build_manifest(
        FakeConn(),
        DatasetSpec(
            dataset_id="cn-stock-financials",
            release_version="2026-08-11",
            tables=None,
            coverage_start=START,
            coverage_end=END,
            component_tables={"financial": ("stock_daily",)},
            backtest_daily_execution=False,
        ),
        quality_report=report,
        generated_at=FIXED_TIME,
    )


def build(**overrides):
    return build_manifest(
        FakeConn(),
        spec(**overrides),
        quality_report=healthy_report(),
        generated_at=FIXED_TIME,
    )


def build_base(**overrides):
    values = dict(
        storage_mode="versioned_base",
        source_cutoffs=BASE_SOURCE_CUTOFFS,
        execution_mappings=BASE_EXECUTION_MAPPINGS,
        adjustment_sources=BASE_ADJUSTMENT_SOURCES,
    )
    values.update(overrides)
    return build_manifest(
        base_conn(),
        spec(**values),
        quality_report=healthy_report(),
        generated_at=FIXED_TIME,
    )


def build_catalog_only_base(**overrides):
    values = dict(
        dataset_id="cn-stock-financials",
        release_version="2026-08-11",
        tables=None,
        coverage_start=START,
        coverage_end=END,
        component_tables={"financial": ("stock_fin",)},
        backtest_daily_execution=False,
        storage_mode="versioned_base",
        source_cutoffs={"stock_fin": "303"},
        execution_mappings={
            "daily": {},
            "auxiliary": {"financialMetrics": "stock_fin"},
        },
        component_source_cutoffs={"financial": {"stock_fin": "303"}},
    )
    values.update(overrides)
    report = QualityReport(
        status=PASSED,
        issues=[],
        row_counts={"stock_fin": 100},
        date_ranges={},
    )
    return build_manifest(
        FakeConn(),
        DatasetSpec(**values),
        quality_report=report,
        generated_at=FIXED_TIME,
    )


def build_dimensions_base(**overrides):
    values = dict(
        dataset_id="cn-stock-dimensions",
        release_version="2026-08-11",
        tables=None,
        coverage_start=START,
        coverage_end=END,
        component_tables={"dimensions": ("stock_info",)},
        backtest_daily_execution=False,
        storage_mode="versioned_base",
        source_cutoffs={},
        execution_mappings={"daily": {}, "auxiliary": {}},
        component_source_cutoffs={"dimensions": {}},
    )
    values.update(overrides)
    objects = deepcopy(_default_objects())
    objects["stock_info"] = {
        "engine": "ReplacingMergeTree",
        "columns": ("code", "name"),
        "ddl": (
            "CREATE TABLE default.stock_info (code String, name String) "
            "ENGINE = ReplacingMergeTree ORDER BY code"
        ),
    }
    report = QualityReport(
        status=PASSED,
        issues=[],
        row_counts={"stock_info": 100},
        date_ranges={},
    )
    return build_manifest(
        FakeConn(objects=objects),
        DatasetSpec(**values),
        quality_report=report,
        generated_at=FIXED_TIME,
    )


class JavaParityTests(SimpleTestCase):
    def test_hash_matches_java_recomputation(self):
        """用完整真实 Manifest 与 Java 复算结果对齐。

        这不是简化样例：manifest 含 DDL hash、rowCounts、pointInTime 等全部字段。
        """
        manifest = build()
        self.assertEqual(manifest["manifestHash"], JAVA_VERIFIED_HASH)

    def test_hash_is_self_consistent(self):
        manifest = build()
        verify_manifest(manifest)

    def test_versioned_base_hash_is_self_consistent(self):
        verify_manifest(build_base())


class RequiredFieldTests(SimpleTestCase):
    def test_required_fields_present(self):
        manifest = build()
        for key in ("sourceType", "datasetId", "releaseVersion", "coverage",
                    "components", "manifestHash"):
            self.assertIn(key, manifest)

    def test_source_type_is_clickhouse(self):
        self.assertEqual(build()["sourceType"], "clickhouse")

    def test_database_is_default(self):
        self.assertEqual(build()["components"]["daily"]["database"], "default")

    def test_all_adjustment_modes_present(self):
        tables = build()["components"]["daily"]["tables"]
        self.assertEqual(set(tables.keys()), {"none", "qfq", "hfq"})

    def test_columns_are_not_declared(self):
        # 字段投影由 QWe 执行协议固定，不允许 Manifest 控制
        daily = build()["components"]["daily"]
        self.assertNotIn("columns", daily)
        self.assertNotIn("columns", build())

    def test_versioned_base_declares_adjustment_sources_and_base_tables(self):
        manifest = build_base()

        self.assertEqual(manifest["storageMode"], "versioned_base")
        self.assertEqual(manifest["sourceCutoffs"], BASE_SOURCE_CUTOFFS)
        self.assertEqual(manifest["executionMappings"], BASE_EXECUTION_MAPPINGS)
        self.assertEqual(manifest["adjustmentSources"], BASE_ADJUSTMENT_SOURCES)
        self.assertFalse(any(
            table.startswith("qv_")
            for mapping in manifest["executionMappings"].values()
            for table in mapping.values()
        ))

    def test_catalog_only_versioned_base_carries_component_cutoff(self):
        manifest = build_catalog_only_base()

        component = manifest["components"]["financial"]
        self.assertEqual(component["storageMode"], "versioned_base")
        self.assertEqual(component["sourceCutoffs"], {"stock_fin": "303"})
        self.assertEqual(
            manifest["executionMappings"],
            {"daily": {}, "auxiliary": {"financialMetrics": "stock_fin"}},
        )
        verify_manifest(manifest)

    def test_catalog_only_without_execution_roles_carries_empty_cutoffs(self):
        manifest = build_dimensions_base()

        self.assertEqual(manifest["sourceCutoffs"], {})
        self.assertEqual(
            manifest["executionMappings"],
            {"daily": {}, "auxiliary": {}},
        )
        self.assertEqual(
            manifest["components"]["dimensions"]["sourceCutoffs"],
            {},
        )
        verify_manifest(manifest)

    def test_complete_structure_catalog_is_embedded(self):
        catalog = build()["structureCatalog"]
        self.assertEqual(catalog["database"], "default")
        self.assertEqual(
            [item["name"] for item in catalog["objects"]],
            ["stock_daily", "stock_daily_hfq_v", "stock_daily_qfq_v", "stock_fin"],
        )
        self.assertTrue(catalog["catalogHash"].startswith("sha256:"))
        self.assertTrue(all(item["columns"] for item in catalog["objects"]))
        self.assertTrue(all(item["ddl"] for item in catalog["objects"]))

    def test_structure_catalog_contains_all_database_objects(self):
        objects = {
            **FakeConn().objects,
            "stock_fin": {
                "engine": "ReplacingMergeTree",
                "columns": ("code", "report_date", "revenue"),
                "ddl": "CREATE TABLE default.stock_fin (code String, report_date Date, revenue Float64) ENGINE = ReplacingMergeTree ORDER BY (code, report_date)",
            },
        }
        conn = FakeConn(objects=objects)

        manifest = build_manifest(
            conn,
            spec(),
            quality_report=healthy_report(),
            generated_at=FIXED_TIME,
        )

        self.assertEqual(
            {item["name"] for item in manifest["structureCatalog"]["objects"]},
            set(objects),
        )
        show_create = [sql for sql, _ in conn.queries if sql.startswith("SHOW CREATE TABLE")]
        self.assertIn("SHOW CREATE TABLE default.stock_fin", show_create)

    def test_build_manifest_reuses_provided_structure_catalog(self):
        catalog = collect_structure_catalog(FakeConn())

        with patch(
            "stocks.dataset_manifest.collect_structure_catalog",
            side_effect=AssertionError("duplicate structure introspection"),
        ):
            manifest = build_manifest(
                FakeConn(),
                spec(),
                quality_report=healthy_report(),
                generated_at=FIXED_TIME,
                structure_catalog=catalog,
            )

        self.assertEqual(manifest["structureCatalog"], catalog)

    def test_catalog_only_manifest_has_no_daily_component(self):
        manifest = build_catalog_only()
        self.assertEqual(manifest["schemaVersion"], "v2")
        self.assertEqual(manifest["capabilities"], {
            "backtestDailyExecution": False,
            "catalogOnly": True,
        })
        self.assertEqual(manifest["adjustmentModes"], [])
        self.assertNotIn("daily", manifest["components"])
        self.assertEqual(
            manifest["components"]["financial"],
            {"database": "default", "tables": ["stock_daily"]},
        )
        verify_manifest(manifest)

    def test_coverage_is_iso_date_strings(self):
        coverage = build()["coverage"]
        self.assertEqual(coverage, {"start": "2024-01-01", "end": "2024-12-31"})

    def test_dataset_id_and_version_are_trimmed(self):
        manifest = build(dataset_id="  cn-stock-daily  ", release_version=" v1 ")
        self.assertEqual(manifest["datasetId"], "cn-stock-daily")
        self.assertEqual(manifest["releaseVersion"], "v1")


class ValueTypeTests(SimpleTestCase):
    def test_row_counts_are_ints_not_floats(self):
        # float 会触发 Java 的科学计数法，导致两侧 hash 不一致
        for table, count in build()["rowCounts"].items():
            self.assertIsInstance(count, int, f"{table} 的行数必须是 int")

    def test_generated_at_has_timezone_offset(self):
        value = build()["generatedAt"]
        self.assertEqual(value, "2026-08-11T22:00:00+08:00")

    def test_naive_datetime_is_assumed_cst(self):
        manifest = build_manifest(
            FakeConn(), spec(), quality_report=healthy_report(),
            generated_at=datetime(2026, 8, 11, 22, 0, 0),
        )
        self.assertTrue(manifest["generatedAt"].endswith("+08:00"))

    def test_microseconds_are_dropped(self):
        manifest = build_manifest(
            FakeConn(), spec(), quality_report=healthy_report(),
            generated_at=datetime(2026, 8, 11, 22, 0, 0, 123456),
        )
        self.assertEqual(manifest["generatedAt"], "2026-08-11T22:00:00+08:00")

    def test_json_serialisable(self):
        json.dumps(build())


class QualityStatusTests(SimpleTestCase):
    def test_passed_maps_to_passed(self):
        self.assertEqual(build()["qualityStatus"], "passed")

    def test_failed_maps_to_blocked(self):
        report = QualityReport(status="failed", issues=[], row_counts={}, date_ranges={})
        manifest = build_manifest(FakeConn(), spec(), quality_report=report,
                                  generated_at=FIXED_TIME)
        # Helix 不接受 failed，必须映射为 blocked
        self.assertEqual(manifest["qualityStatus"], "blocked")


class SpecValidationTests(SimpleTestCase):
    def test_missing_adjustment_mode_rejected(self):
        with self.assertRaises(ManifestBuildError):
            build(tables={"none": "stock_daily", "qfq": "x"})

    def test_extra_adjustment_mode_rejected(self):
        with self.assertRaises(ManifestBuildError):
            build(tables={**TABLES, "extra": "y"})

    def test_inverted_coverage_rejected(self):
        with self.assertRaises(ManifestBuildError):
            build(coverage_start=END, coverage_end=START)

    def test_empty_dataset_id_rejected(self):
        with self.assertRaises(ManifestBuildError):
            build(dataset_id="   ")

    def test_unknown_storage_mode_rejected(self):
        with self.assertRaises(ManifestBuildError):
            build(storage_mode="whatever")

    def test_latest_complete_trading_date_after_coverage_rejected(self):
        with self.assertRaises(ManifestBuildError):
            build(latest_complete_trading_date=date(2025, 6, 1))

    def test_versioned_base_requires_adjustment_sources(self):
        with self.assertRaisesRegex(ManifestBuildError, "adjustmentSources"):
            build_base(adjustment_sources=None)

    def test_versioned_base_daily_mapping_must_match_price_source(self):
        mappings = deepcopy(BASE_EXECUTION_MAPPINGS)
        mappings["daily"]["qfq"] = "other_price"

        with self.assertRaisesRegex(ManifestBuildError, "executionMappings.daily.qfq"):
            build_base(execution_mappings=mappings)

    def test_versioned_base_requires_factor_source_cutoff(self):
        with self.assertRaisesRegex(ManifestBuildError, "adjustmentSources.qfq.factor"):
            build_base(source_cutoffs={"stock_daily": "202"})

    def test_catalog_only_versioned_base_requires_component_cutoff(self):
        with self.assertRaisesRegex(ManifestBuildError, "component_source_cutoffs"):
            build_catalog_only_base(component_source_cutoffs=None)


class OptionalFieldTests(SimpleTestCase):
    def test_latest_complete_defaults_to_coverage_end(self):
        self.assertEqual(build()["latestCompleteTradingDate"], "2024-12-31")

    def test_common_backtest_end_defaults_to_coverage_end(self):
        self.assertEqual(build()["commonBacktestEnd"], "2024-12-31")

    def test_explicit_dates_are_honoured(self):
        manifest = build(
            latest_complete_trading_date=date(2024, 6, 30),
            common_backtest_end=date(2024, 6, 30),
        )
        self.assertEqual(manifest["latestCompleteTradingDate"], "2024-06-30")
        self.assertEqual(manifest["commonBacktestEnd"], "2024-06-30")

    def test_point_in_time_is_included(self):
        manifest = build(point_in_time={"financials": True, "indexConstituents": False})
        self.assertEqual(manifest["pointInTime"],
                         {"financials": True, "indexConstituents": False})

    def test_ddl_hash_can_be_omitted(self):
        manifest = build_manifest(FakeConn(), spec(), quality_report=healthy_report(),
                                  generated_at=FIXED_TIME, include_ddl_hash=False)
        self.assertNotIn("componentsDdlHash", manifest)
        verify_manifest(manifest)


class VerifyManifestTests(SimpleTestCase):
    def test_rejects_missing_required_field(self):
        manifest = build()
        del manifest["sourceType"]
        with self.assertRaises(ManifestError):
            verify_manifest(manifest)

    def test_rejects_wrong_source_type(self):
        manifest = build()
        manifest["sourceType"] = "csv"
        with self.assertRaises(ManifestError):
            verify_manifest(manifest)

    def test_rejects_tampered_content(self):
        manifest = build()
        manifest["coverage"]["end"] = "2025-12-31"
        with self.assertRaises(ManifestError):
            verify_manifest(manifest)

    def test_rejects_wrong_database(self):
        manifest = build()
        manifest["components"]["daily"]["database"] = "other"
        with self.assertRaises(ManifestError):
            verify_manifest(manifest)

    def test_rejects_row_count_for_table_not_owned_by_dataset(self):
        manifest = build()
        manifest["rowCounts"]["stock_fin"] = 1
        manifest["manifestHash"] = manifest_sha256(manifest)
        with self.assertRaisesRegex(ManifestError, "rowCounts"):
            verify_manifest(manifest)

    def test_rejects_structure_catalog_missing_component_table(self):
        manifest = build()
        manifest["structureCatalog"]["objects"] = [
            item for item in manifest["structureCatalog"]["objects"]
            if item["name"] != TABLES["qfq"]
        ]
        manifest["structureCatalog"]["catalogHash"] = structure_catalog_sha256(
            manifest["structureCatalog"]
        )
        manifest["manifestHash"] = manifest_sha256(manifest)
        with self.assertRaisesRegex(ManifestError, "structureCatalog 缺少 components"):
            verify_manifest(manifest)

    def test_versioned_base_rejects_release_view_mapping(self):
        manifest = build_base()
        manifest["executionMappings"]["daily"]["none"] = "qv_stock_daily_release"
        manifest["manifestHash"] = manifest_sha256(manifest)

        with self.assertRaisesRegex(ManifestError, "不能引用 qv_"):
            verify_manifest(manifest)

    def test_versioned_base_requires_factor_source_in_structure_catalog(self):
        manifest = build_base()
        manifest["structureCatalog"]["objects"] = [
            item for item in manifest["structureCatalog"]["objects"]
            if item["name"] != "fq_factor"
        ]
        manifest["structureCatalog"]["catalogHash"] = structure_catalog_sha256(
            manifest["structureCatalog"]
        )
        manifest["manifestHash"] = manifest_sha256(manifest)

        with self.assertRaisesRegex(ManifestError, "structureCatalog 缺少 components"):
            verify_manifest(manifest)

    def test_catalog_only_versioned_base_requires_component_cutoff_on_verify(self):
        manifest = build_catalog_only_base()
        del manifest["components"]["financial"]["sourceCutoffs"]
        manifest["manifestHash"] = manifest_sha256(manifest)

        with self.assertRaisesRegex(ManifestError, "sourceCutoffs"):
            verify_manifest(manifest)

    def test_versioned_base_rejects_cutoff_for_catalog_only_table(self):
        manifest = build_dimensions_base()
        manifest["sourceCutoffs"] = {"stock_info": "1"}
        manifest["components"]["dimensions"]["sourceCutoffs"] = {"stock_info": "1"}
        manifest["manifestHash"] = manifest_sha256(manifest)

        with self.assertRaisesRegex(ManifestError, "非执行源"):
            verify_manifest(manifest)
