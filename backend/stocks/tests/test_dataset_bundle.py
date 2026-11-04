"""数据集 Bundle 契约测试。

验证 Bundle 的结构契约、成员校验、覆盖范围计算与 bundleHash 计算。
"""

import unittest
from datetime import datetime, timedelta, timezone
from copy import deepcopy

from stocks.manifest_hash import ManifestError
from stocks.dataset_bundle import (
    sha256_excluding,
    REQUIRED_BUNDLE_MEMBERS,
    build_dataset_bundle,
    verify_dataset_bundle,
    dataset_bundle_hash,
)

CST = timezone(timedelta(hours=8))


def member(dataset_id, generated_date, updated_date, role, market, coverage_start):
    """构造最小成员 Manifest 用于测试。"""
    return {
        "sourceType": "clickhouse",
        "schemaVersion": "v2",
        "datasetId": dataset_id,
        "releaseVersion": f"{generated_date}-v1",
        "generatedAt": f"{generated_date}T12:00:00+08:00",
        "coverage": {
            "start": coverage_start,
            "end": updated_date,
        },
        "qualityStatus": "passed",
        "manifestHash": f"sha256:{'0' * 64}",
    }


class DatasetBundleContractTests(unittest.TestCase):
    def test_bundle_coverage_is_common_component_interval(self):
        """Bundle 的覆盖范围是所有成员的最大 start 与最小 end 的交集。"""
        bundle = build_dataset_bundle([
            member("cn-stock-daily", "2026-11-04", "2026-11-04",
                   "primaryStockDaily", "CN_A_SHARE", "2010-01-01"),
            member("cn-etf-daily", "2026-11-03", "2026-11-03",
                   "primaryEtfDaily", "CN_A_ETF", "2016-10-31"),
            member("cn-stock-dimensions", "2026-11-03", "2026-11-03",
                   "dimensions", None, "2010-01-01"),
            member("cn-sw-industry", "2026-11-03", "2026-11-03",
                   "industry", None, "2010-01-01"),
            member("cn-index-daily", "2026-11-04", "2026-11-04",
                   "indexDaily", None, "2010-01-01"),
            member("cn-stock-financials", "2026-09-30", "2026-09-30",
                   "financials", None, "2010-01-01"),
        ], generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST))
        self.assertEqual(bundle["coverage"], {
            "start": "2016-10-31",
            "end": "2026-09-30",
        })
        self.assertEqual(bundle["bundleHash"], dataset_bundle_hash(bundle))

    def test_bundle_rejects_missing_or_duplicate_members(self):
        """Bundle 必须包含全部必需成员且不得重复。"""
        incomplete = [
            member("cn-stock-daily", "2026-11-04", "2026-11-04",
                   "primaryStockDaily", "CN_A_SHARE", "2010-01-01"),
            member("cn-stock-dimensions", "2026-11-03", "2026-11-03",
                   "dimensions", None, "2010-01-01"),
            member("cn-sw-industry", "2026-11-03", "2026-11-03",
                   "industry", None, "2010-01-01"),
            member("cn-index-daily", "2026-11-04", "2026-11-04",
                   "indexDaily", None, "2010-01-01"),
            member("cn-stock-financials", "2026-09-30", "2026-09-30",
                   "financials", None, "2010-01-01"),
        ]
        with self.assertRaisesRegex(ManifestError, "缺少成员"):
            bundle = build_dataset_bundle(incomplete, generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST))
            verify_dataset_bundle(bundle)

        duplicated = [
            member("cn-stock-daily", "2026-11-04", "2026-11-04",
                   "primaryStockDaily", "CN_A_SHARE", "2010-01-01"),
            member("cn-stock-daily", "2026-11-04", "2026-11-04",
                   "primaryStockDaily", "CN_A_SHARE", "2010-01-01"),
            member("cn-etf-daily", "2026-11-03", "2026-11-03",
                   "primaryEtfDaily", "CN_A_ETF", "2016-10-31"),
            member("cn-stock-dimensions", "2026-11-03", "2026-11-03",
                   "dimensions", None, "2010-01-01"),
            member("cn-sw-industry", "2026-11-03", "2026-11-03",
                   "industry", None, "2010-01-01"),
            member("cn-index-daily", "2026-11-04", "2026-11-04",
                   "indexDaily", None, "2010-01-01"),
            member("cn-stock-financials", "2026-09-30", "2026-09-30",
                   "financials", None, "2010-01-01"),
        ]
        with self.assertRaisesRegex(ManifestError, "重复成员"):
            bundle = build_dataset_bundle(duplicated, generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST))
            verify_dataset_bundle(bundle)

    def test_bundle_hash_ignores_only_its_own_hash(self):
        """bundleHash 的计算只排除顶层的 bundleHash，不影响嵌套同名字段。"""
        payload = {"bundleHash": "old", "nested": {"bundleHash": "keep"}}
        self.assertEqual(
            sha256_excluding(payload, "bundleHash"),
            sha256_excluding({**payload, "bundleHash": "new"}, "bundleHash"),
        )
        self.assertNotEqual(
            sha256_excluding(payload, "bundleHash"),
            sha256_excluding({"nested": {}}, "bundleHash"),
        )
