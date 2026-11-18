"""数据集 Bundle 契约测试。

验证 Bundle 的结构契约、成员校验、覆盖范围计算与 bundleHash 计算。
"""

import unittest
from datetime import datetime, timedelta, timezone

from stocks.manifest_hash import ManifestError
from stocks.dataset_bundle import (
    REQUIRED_BUNDLE_MEMBERS,
    build_dataset_bundle,
    dataset_bundle_hash,
    sha256_excluding,
    verify_dataset_bundle,
)

CST = timezone(timedelta(hours=8))


def member(dataset_id, version, coverage_start, coverage_end, quality="passed"):
    """构造最小成员 Manifest 用于测试。"""
    return {
        "sourceType": "clickhouse",
        "schemaVersion": "v2",
        "datasetId": dataset_id,
        "releaseVersion": version,
        "generatedAt": "2026-11-04T12:00:00+08:00",
        "coverage": {"start": coverage_start, "end": coverage_end},
        "qualityStatus": quality,
        "storageMode": "current_view",
        "manifestHash": f"sha256:{dataset_id}",
    }


def member_manifests():
    return [
        member("cn-stock-daily", "2026-11-04", "2010-01-01", "2026-11-04"),
        member("cn-etf-daily", "2026-11-03", "2016-10-31", "2026-11-03"),
        member("cn-stock-dimensions", "2026-11-03", "2010-01-01", "2026-11-03"),
        member("cn-sw-industry", "2026-11-03", "2010-01-01", "2026-11-03"),
        member("cn-sw-congestion", "2026-11-04", "2010-01-01", "2026-11-04"),
        member("cn-index-daily", "2026-11-04", "2010-01-01", "2026-11-04"),
        member("cn-stock-financials", "2026-09-30", "2010-01-01", "2026-09-30"),
    ]


class DatasetBundleContractTests(unittest.TestCase):
    def test_bundle_coverage_is_common_component_interval(self):
        """Bundle 覆盖范围是所有成员的最大 start 与最小 end 的交集。"""
        bundle = build_dataset_bundle(
            member_manifests(),
            generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST),
        )
        self.assertEqual(bundle["coverage"], {
            "start": "2016-10-31",
            "end": "2026-09-30",
        })
        self.assertEqual(bundle["bundleHash"], dataset_bundle_hash(bundle))

    def test_bundle_release_version_uses_bundle_revision_suffix(self):
        """Bundle 版本号使用日期加 bN 后缀，不与叶数据集版本混淆。"""
        bundle = build_dataset_bundle(
            member_manifests(),
            generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST),
        )
        self.assertEqual(bundle["releaseVersion"], "2026-11-04-b1")

    def test_bundle_members_expose_version_hash_role_and_coverage(self):
        """成员条目携带展开所需的版本、hash、角色、覆盖与质量信息。"""
        bundle = build_dataset_bundle(
            member_manifests(),
            generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST),
        )
        stock = next(
            item for item in bundle["members"]
            if item["datasetId"] == "cn-stock-daily"
        )
        self.assertEqual(stock["version"], "2026-11-04")
        self.assertEqual(stock["manifestHash"], "sha256:cn-stock-daily")
        self.assertEqual(stock["role"], "primaryStockDaily")
        self.assertTrue(stock["required"])
        self.assertEqual(stock["market"], "CN_A_SHARE")
        self.assertEqual(stock["coverage"]["end"], "2026-11-04")
        self.assertEqual(stock["qualityStatus"], "passed")
        self.assertEqual(stock["storageMode"], "current_view")

    def test_bundle_declares_its_storage_mode(self):
        """组合包的存储模式必须写在产物里，Helix 靠它识别产物类型。"""
        bundle = build_dataset_bundle(
            member_manifests(),
            generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST),
        )
        self.assertEqual(bundle["storageMode"], "bundle")

    def test_bundle_market_selection_maps_both_primary_datasets(self):
        """市场选择覆盖 A 股与 ETF 两个主数据集。"""
        bundle = build_dataset_bundle(
            member_manifests(),
            generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST),
        )
        self.assertEqual(bundle["marketSelection"], {
            "CN_A_SHARE": "cn-stock-daily",
            "CN_A_ETF": "cn-etf-daily",
        })

    def test_bundle_rejects_missing_member(self):
        """缺少必需成员时拒绝构建。"""
        manifests = [
            item for item in member_manifests()
            if item["datasetId"] != "cn-etf-daily"
        ]
        with self.assertRaisesRegex(ManifestError, "缺少成员"):
            build_dataset_bundle(
                manifests,
                generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST),
            )

    def test_bundle_rejects_duplicate_member(self):
        """重复成员时拒绝构建。"""
        manifests = member_manifests()
        manifests.append(manifests[0])
        with self.assertRaisesRegex(ManifestError, "重复成员"):
            build_dataset_bundle(
                manifests,
                generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST),
            )

    def test_bundle_rejects_unknown_member(self):
        """出现未知成员时拒绝构建。"""
        manifests = member_manifests()
        manifests.append(
            member("cn-unknown", "2026-11-04", "2010-01-01", "2026-11-04")
        )
        with self.assertRaisesRegex(ManifestError, "多余成员"):
            build_dataset_bundle(
                manifests,
                generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST),
            )

    def test_bundle_rejects_blocked_member(self):
        """任一成员被阻断时不得发布组合包。"""
        manifests = member_manifests()
        manifests[0] = dict(manifests[0], qualityStatus="blocked")
        with self.assertRaisesRegex(ManifestError, "blocked"):
            build_dataset_bundle(
                manifests,
                generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST),
            )

    def test_bundle_rejects_tampered_member_hash(self):
        """成员 hash 被篡改后 bundle hash 校验失败。"""
        bundle = build_dataset_bundle(
            member_manifests(),
            generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST),
        )
        tampered = dict(bundle)
        tampered["members"] = [
            dict(item, manifestHash="sha256:tampered")
            if item["datasetId"] == "cn-stock-daily" else item
            for item in bundle["members"]
        ]
        with self.assertRaisesRegex(ManifestError, "bundleHash"):
            verify_dataset_bundle(tampered)

    def test_bundle_rejects_wrong_member_role(self):
        """成员角色必须与契约一致。"""
        bundle = build_dataset_bundle(
            member_manifests(),
            generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST),
        )
        tampered = dict(bundle)
        tampered["members"] = [
            dict(item, role="wrong") if item["datasetId"] == "cn-sw-industry"
            else item
            for item in bundle["members"]
        ]
        tampered["bundleHash"] = dataset_bundle_hash(tampered)
        with self.assertRaisesRegex(ManifestError, "角色"):
            verify_dataset_bundle(tampered)

    def test_bundle_rejects_coverage_that_is_not_common_interval(self):
        """覆盖区间必须等于成员交集，不能取并集。"""
        bundle = build_dataset_bundle(
            member_manifests(),
            generated_at=datetime(2026, 11, 4, 12, 0, tzinfo=CST),
        )
        tampered = dict(bundle)
        tampered["coverage"] = {"start": "2010-01-01", "end": "2026-11-04"}
        tampered["bundleHash"] = dataset_bundle_hash(tampered)
        with self.assertRaisesRegex(ManifestError, "coverage"):
            verify_dataset_bundle(tampered)

    def test_bundle_hash_ignores_only_its_own_hash(self):
        """bundleHash 只排除顶层同名字段，嵌套同名字段保留。"""
        payload = {"bundleHash": "old", "nested": {"bundleHash": "keep"}}
        self.assertEqual(
            sha256_excluding(payload, "bundleHash"),
            sha256_excluding({**payload, "bundleHash": "new"}, "bundleHash"),
        )
        self.assertNotEqual(
            sha256_excluding(payload, "bundleHash"),
            sha256_excluding({"nested": {}}, "bundleHash"),
        )

    def test_required_members_cover_exactly_seven_datasets(self):
        """契约固定为七个叶数据集。"""
        self.assertEqual(set(REQUIRED_BUNDLE_MEMBERS), {
            "cn-stock-daily",
            "cn-etf-daily",
            "cn-stock-dimensions",
            "cn-sw-industry",
            "cn-sw-congestion",
            "cn-index-daily",
            "cn-stock-financials",
        })
