"""manifestHash 跨语言一致性测试。

下列期望值由 Helix 的 ManifestHashing.java（Jackson 2.17.2 + JDK 21）实际运行
产出，不是手算或推测。stockdata 侧实现必须与之逐字节一致，否则 Helix 登记会
以「manifest hash 与 Manifest JSON 不一致」拒绝。

若本测试失败，说明 Python 实现与 Java 出现漂移，应先对齐再继续其它 Manifest
实现——hash 是整条链路的地基，不一致会导致后续全部返工。
"""

from django.test import SimpleTestCase

from stocks.manifest_hash import (
    ManifestError,
    canonical_json,
    manifest_sha256,
    verify_manifest_hash,
)

# 由 ManifestHashing.java 实测产出的基准值。
JAVA_BASELINE_FULL_MANIFEST = {
    "sourceType": "clickhouse",
    "datasetId": "cn-stock-daily",
    "releaseVersion": "2026-08-11",
    "coverage": {"start": "2010-01-01", "end": "2026-08-11"},
    "components": {
        "daily": {
            "database": "default",
            "tables": {
                "none": "stock_daily",
                "qfq": "stock_daily_qfq_v",
                "hfq": "stock_daily_hfq_v",
            },
        }
    },
    "rowCounts": {"stock_daily": 18413186},
    "generatedAt": "2026-08-11T22:00:00+08:00",
    "qualityStatus": "passed",
}
JAVA_BASELINE_FULL_HASH = (
    "sha256:8e149cb1d9071d0ea93f91fd41b6a5eb2a11537fe648e382aa4de816e558563d"
)

# Java: {"market":"中国A股","sourceType":"clickhouse"}
JAVA_BASELINE_CJK_HASH = (
    "sha256:f328fb18b3fa736ca7c80f84c1f9d4a236f79c59c65cbd01e1b6d6dc3fa0fd1a"
)

# Java: {"a":1} 与 {"a":1,"manifestHash":"sha256:deadbeef"} 同为该值，
# 证明顶层 manifestHash 字段被剥离后才参与摘要。
JAVA_BASELINE_TINY_HASH = (
    "sha256:015abd7f5cc57a2dd94b7590f04ad8084273905ee33ec5cebeae62276a97f862"
)


class ManifestHashJavaParityTests(SimpleTestCase):
    """与 Helix Java 实现的逐字节一致性。"""

    def test_full_manifest_matches_java_baseline(self):
        self.assertEqual(
            manifest_sha256(JAVA_BASELINE_FULL_MANIFEST), JAVA_BASELINE_FULL_HASH
        )

    def test_non_ascii_is_not_escaped(self):
        # Python 默认 ensure_ascii=True 会把中文转成 \uXXXX，与 Jackson 不符。
        manifest = {"market": "中国A股", "sourceType": "clickhouse"}
        self.assertEqual(manifest_sha256(manifest), JAVA_BASELINE_CJK_HASH)
        self.assertIn("中国A股", canonical_json(manifest))

    def test_own_hash_field_is_ignored(self):
        manifest = {"a": 1}
        self.assertEqual(manifest_sha256(manifest), JAVA_BASELINE_TINY_HASH)
        with_hash = {"a": 1, "manifestHash": "sha256:deadbeef"}
        self.assertEqual(manifest_sha256(with_hash), JAVA_BASELINE_TINY_HASH)


class ManifestHashCanonicalisationTests(SimpleTestCase):
    """规范化规则本身的正确性。"""

    def test_key_order_does_not_affect_hash(self):
        first = {"b": 2, "a": 1}
        second = {"a": 1, "b": 2}
        self.assertEqual(manifest_sha256(first), manifest_sha256(second))

    def test_no_whitespace_separators(self):
        self.assertEqual(canonical_json({"a": 1, "b": 2}), '{"a":1,"b":2}')

    def test_nested_keys_are_sorted(self):
        self.assertEqual(
            canonical_json({"outer": {"z": 1, "a": 2}}), '{"outer":{"a":2,"z":1}}'
        )

    def test_integer_row_counts_are_stable(self):
        # 行数必须是整数：浮点会触发 Java 的科学计数法（18413186.0 -> 1.8413186E7）。
        self.assertEqual(
            canonical_json({"rowCounts": {"stock_daily": 18413186}}),
            '{"rowCounts":{"stock_daily":18413186}}',
        )

    def test_float_above_1e7_would_diverge_from_java(self):
        # 记录已知陷阱：该形态在 Python 与 Java 下文本不同，禁止用于 Manifest。
        self.assertEqual(
            canonical_json({"x": 18413186.0}), '{"x":18413186.0}'
        )
        # Java 会输出 {"x":1.8413186E7}，两者 hash 不同。

    def test_non_dict_is_rejected(self):
        with self.assertRaises(ManifestError):
            manifest_sha256([1, 2, 3])
        with self.assertRaises(ManifestError):
            canonical_json("not-an-object")

    def test_hash_format(self):
        digest = manifest_sha256({"a": 1})
        self.assertTrue(digest.startswith("sha256:"))
        self.assertEqual(len(digest), len("sha256:") + 64)
        self.assertEqual(digest, digest.lower())


class VerifyManifestHashTests(SimpleTestCase):
    def test_accepts_matching_hash(self):
        manifest = {"a": 1}
        verify_manifest_hash(manifest, JAVA_BASELINE_TINY_HASH)

    def test_rejects_mismatched_hash(self):
        with self.assertRaises(ManifestError):
            verify_manifest_hash({"a": 1}, "sha256:" + "0" * 64)

    def test_rejects_empty_hash(self):
        with self.assertRaises(ManifestError):
            verify_manifest_hash({"a": 1}, "")
