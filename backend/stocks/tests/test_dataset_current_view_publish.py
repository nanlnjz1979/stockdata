"""数据集发布改为「表名 + 日期 + hash」的 current_view 模式。

背景：2026-11-03 起，发布校验引入「执行源必须可重放」硬门槛，要求每个
ReplacingMergeTree 源表配套 `*_history` append-only 历史表 + 双写物化视图。
但这套历史表从未建过（ClickHouse 里 0 张、仓库建表脚本 0 处），结果 6 个数据集
全部 blocked，发布链路整条卡死。

取舍：不做版本冻结。发布只记录「表名 + 日期 + hash」，回测读当前滚动视图
（stock_daily_v 等）。已发布版本不再承诺严格可重放——数据被 merge 后旧版本
本就查不回来，硬撑「可重放」只是自欺欺人。

本测试锁定：
1. current_view 模式的 manifest 带 executionMappings（Helix 侧要靠它找执行表）；
2. current_view 模式的 manifest 不带 sourceCutoffs；
3. 发布不再因缺历史表而 blocked。
"""

from datetime import date

from django.test import SimpleTestCase

from stocks.dataset_manifest import DatasetSpec, build_manifest
from stocks.dataset_quality import QualityReport

import copy

from stocks.tests.test_dataset_manifest import FakeConn

START = date(2026, 1, 1)
END = date(2026, 11, 2)


class CurrentViewManifestTests(SimpleTestCase):
    """current_view 模式的 manifest 形状。"""

    def _catalog_only_manifest(self, **overrides):
        values = dict(
            dataset_id="cn-stock-financials",
            release_version="2026-11-03",
            tables=None,
            coverage_start=START,
            coverage_end=END,
            component_tables={"financial": ("stock_fin",)},
            backtest_daily_execution=False,
            storage_mode="current_view",
            execution_mappings={
                "daily": {},
                "auxiliary": {"financialMetrics": "stock_fin"},
            },
        )
        values.update(overrides)
        report = QualityReport(
            status="passed", issues=[],
            row_counts={"stock_fin": 100}, date_ranges={},
        )
        return build_manifest(FakeConn(), DatasetSpec(**values), quality_report=report)

    def test_current_view_keeps_execution_mappings(self):
        """Helix 的 auxiliaryExecutionTable 要求 executionMappings.auxiliary[role]，
        缺了整个辅助数据集会被回测准入门禁拒绝。"""
        manifest = self._catalog_only_manifest()
        self.assertEqual(
            manifest["executionMappings"],
            {"daily": {}, "auxiliary": {"financialMetrics": "stock_fin"}},
        )

    def test_current_view_has_no_source_cutoffs(self):
        """不做版本冻结，就不该再声明 cutoff——留着会误导成可重放。"""
        manifest = self._catalog_only_manifest()
        self.assertNotIn("sourceCutoffs", manifest)

    def test_current_view_declares_storage_mode(self):
        manifest = self._catalog_only_manifest()
        self.assertEqual(manifest["storageMode"], "current_view")

    def test_current_view_keeps_components_tables_and_coverage(self):
        """表名与日期是发布的核心产物，不能丢。"""
        manifest = self._catalog_only_manifest()
        self.assertEqual(
            manifest["components"]["financial"]["tables"], ["stock_fin"]
        )
        self.assertEqual(
            manifest["coverage"], {"start": "2026-01-01", "end": "2026-11-02"}
        )

    def test_current_view_keeps_hash(self):
        """hash 是「内容没变」的唯一凭据，必须保留。"""
        manifest = self._catalog_only_manifest()
        self.assertTrue(manifest["manifestHash"].startswith("sha256:"))

    def test_current_view_does_not_require_source_cutoffs(self):
        """不声明 source_cutoffs 也不能报「必须声明 sourceCutoffs」。"""
        manifest = self._catalog_only_manifest()
        self.assertNotIn("sourceCutoffs", manifest)


class CurrentViewSpecValidationTests(SimpleTestCase):
    """spec 校验：current_view 不该再要求 cutoff。"""

    def test_current_view_spec_accepts_no_cutoff(self):
        from stocks.dataset_manifest import _validate_spec

        spec = DatasetSpec(
            dataset_id="cn-test",
            release_version="2026-11-03",
            tables={"none": "stock_daily_v", "qfq": "q_v", "hfq": "h_v"},
            coverage_start=START,
            coverage_end=END,
            storage_mode="current_view",
            execution_mappings={
                "daily": {"none": "stock_daily", "qfq": "stock_daily", "hfq": "stock_daily"},
                "auxiliary": {},
            },
        )
        _validate_spec(spec)
