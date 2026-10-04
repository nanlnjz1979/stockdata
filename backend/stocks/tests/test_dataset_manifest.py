"""Manifest 构建器测试。

重点验证产出物能满足 Helix 的登记校验，而不只是「能构建出来」：

- 必需字段齐备且取值符合 Java 校验（sourceType / database / tables / coverage）
- 数值字段是 int 而非 float（否则跨语言 hash 不一致）
- generatedAt 是带时区偏移的 ISO-8601（Java 用 OffsetDateTime.parse）
- manifestHash 与内容自洽，且与 Java 实测结果一致
"""

import json
from datetime import date, datetime

from django.test import SimpleTestCase

from stocks.dataset_manifest import (
    DatasetSpec,
    ManifestBuildError,
    build_manifest,
    verify_manifest,
)
from stocks.dataset_quality import PASSED, QualityReport
from stocks.manifest_hash import ManifestError

TABLES = {
    "none": "stock_daily",
    "qfq": "stock_daily_qfq_v",
    "hfq": "stock_daily_hfq_v",
}
START = date(2024, 1, 1)
END = date(2024, 12, 31)
FIXED_TIME = datetime(2026, 8, 11, 22, 0, 0)

# 由本文件 build() 的输入产出后，经 Helix 的 ManifestHashing.java
# （Jackson 2.17.2）实际运行复算所得。两侧一致才说明可交付登记。
# 注意：基准值与 build() 的输入严格绑定（rowCounts 含三张表、generatedAt 固定），
# 改动 build() 的输入必须同步重跑 Java 更新此值。
JAVA_VERIFIED_HASH = (
    "sha256:ea3bcedf4decfe0fb423f94f223b5d9bc86c0f1f046fb34007718f5a8f7360c4"
)


class FakeConn:
    """提供构建 Manifest 所需的全部查询结果。"""

    def __init__(self, count=100, span=(START, END), columns=None):
        self.count = count
        self.span = span
        self.columns = columns or ["code", "date", "open", "high", "low", "close", "volume"]

    def execute(self, sql, *args, **kwargs):
        target = (sql.split("FROM")[-1].strip() if "FROM" in sql else sql.split()[-1])
        table = target.split(".")[-1]
        if sql.startswith("SELECT count()"):
            return [(self.count,)]
        if sql.startswith("SELECT min(date)"):
            return [self.span]
        if sql.startswith("DESCRIBE"):
            return [(c,) for c in self.columns]
        if sql.startswith("SHOW CREATE"):
            return [(f"CREATE TABLE {table}(a Int)",)]
        raise RuntimeError(f"unexpected SQL: {sql}")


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


def build(**overrides):
    return build_manifest(
        FakeConn(),
        spec(**overrides),
        quality_report=healthy_report(),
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
