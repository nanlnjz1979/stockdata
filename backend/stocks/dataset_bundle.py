"""数据集 Bundle 契约与规范化。

Bundle 是多个叶数据集 Manifest 的聚合，用于交付 cn-all-in-one 整合数据集。
Bundle 本身不是 Manifest，但结构与 Manifest 相似，同样需要计算规范化摘要。

核心约束：

- Bundle 必须包含全部必需成员且不得重复。
- Bundle 的覆盖范围是所有成员的最大 start 与最小 end 的交集。
- bundleHash 计算时排除顶层的 bundleHash 字段，确保自洽。
- Bundle 的质量状态不得为 blocked（阻断性问题会阻止交付）。
"""

import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional

from stocks.manifest_hash import ManifestError, canonical_json, sha256_excluding

logger = logging.getLogger(__name__)

CST = timezone(timedelta(hours=8))

BUNDLE_DATASET_ID = "cn-all-in-one"
BUNDLE_SCHEMA_VERSION = "dataset-bundle-v1"
BUNDLE_SOURCE_TYPE = "dataset_bundle"
BUNDLE_STORAGE_MODE = "bundle"

# 必需成员：datasetId -> (role, market)
# market 为 None 表示该成员不参与市场选择（dimensions / industry / financials）
REQUIRED_BUNDLE_MEMBERS = {
    "cn-stock-daily": ("primaryStockDaily", "CN_A_SHARE"),
    "cn-etf-daily": ("primaryEtfDaily", "CN_A_ETF"),
    "cn-stock-dimensions": ("dimensions", None),
    "cn-sw-industry": ("industry", None),
    "cn-sw-congestion": ("congestion", None),
    "cn-index-daily": ("indexDaily", None),
    "cn-stock-financials": ("financials", None),
}


def _format_generated_at(value: Optional[datetime]) -> str:
    """产出带时区偏移的 ISO-8601，供 Java 的 OffsetDateTime.parse 解析。"""
    moment = value or datetime.now(CST)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=CST)
    return moment.replace(microsecond=0).isoformat()


def bundle_release_version(generated_at: Optional[datetime]) -> str:
    """产出 Bundle 的 releaseVersion，格式 YYYY-MM-DD-b1。

    用 b 前缀与叶数据集的 ``-vN`` 修订号区分，避免同名版本号在版本表里混淆。
    """
    moment = generated_at or datetime.now(CST)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=CST)
    return f"{moment.date().isoformat()}-b1"



def bundle_quality(members: List[Dict[str, Any]]) -> str:
    """根据成员的质量状态决定 Bundle 的质量状态。
    
    任一成员为 blocked 则 Bundle 为 blocked；
    任一成员为 passed_with_warnings 则 Bundle 为 passed_with_warnings；
    否则为 passed。
    """
    statuses = {member["qualityStatus"] for member in members}
    if "blocked" in statuses:
        return "blocked"
    if "passed_with_warnings" in statuses:
        return "passed_with_warnings"
    return "passed"


def bundle_member_from_manifest(
    manifest: Dict[str, Any],
    role: str,
    market: Optional[str],
) -> Dict[str, Any]:
    """从成员 Manifest 提取 Bundle 所需的字段。"""
    member = {
        "datasetId": manifest["datasetId"],
        "version": manifest["releaseVersion"],
        "manifestHash": manifest["manifestHash"],
        "role": role,
        "required": True,
        "coverage": dict(manifest["coverage"]),
        "qualityStatus": manifest["qualityStatus"],
        "storageMode": manifest.get("storageMode", "current_view"),
    }
    if market:
        member["market"] = market
    return member


def build_dataset_bundle(
    member_manifests: List[Dict[str, Any]],
    *,
    generated_at: Optional[datetime] = None,
) -> Dict[str, Any]:
    """构建 Bundle，计算覆盖范围与 bundleHash。
    
    Args:
        member_manifests: 成员 Manifest 列表，必须包含全部必需成员。
        generated_at: 生成时间；不传则取当前 CST 时间。测试可注入固定值。
    
    Returns:
        Bundle 字典，包含 bundleHash。
    
    Raises:
        ManifestError: 成员缺失、重复或质量阻断。
    """
    # 检查成员集合
    dataset_ids = [m["datasetId"] for m in member_manifests]
    required_ids = set(REQUIRED_BUNDLE_MEMBERS.keys())
    actual_ids = set(dataset_ids)
    
    if actual_ids != required_ids:
        missing = required_ids - actual_ids
        extra = actual_ids - required_ids
        if missing:
            raise ManifestError(f"缺少成员: {sorted(missing)}")
        if extra:
            raise ManifestError(f"多余成员: {sorted(extra)}")
    
    if len(dataset_ids) != len(actual_ids):
        from collections import Counter
        counts = Counter(dataset_ids)
        duplicates = [k for k, v in counts.items() if v > 1]
        raise ManifestError(f"重复成员: {sorted(duplicates)}")
    
    # 构建成员列表
    members = [
        bundle_member_from_manifest(
            manifest,
            role=REQUIRED_BUNDLE_MEMBERS[manifest["datasetId"]][0],
            market=REQUIRED_BUNDLE_MEMBERS[manifest["datasetId"]][1],
        )
        for manifest in member_manifests
    ]
    
    # 计算覆盖范围：所有成员的最大 start 与最小 end 的交集
    coverage_start = max(
        date.fromisoformat(m["coverage"]["start"]) for m in members
    )
    coverage_end = min(
        date.fromisoformat(m["coverage"]["end"]) for m in members
    )
    
    # 决定质量状态
    quality = bundle_quality(members)
    
    # 构建市场选择映射
    market_selection = {}
    for member in members:
        if "market" in member:
            market_selection[member["market"]] = member["datasetId"]
    
    # 构建 Bundle
    bundle = {
        "sourceType": BUNDLE_SOURCE_TYPE,
        "schemaVersion": BUNDLE_SCHEMA_VERSION,
        "datasetId": BUNDLE_DATASET_ID,
        "releaseVersion": bundle_release_version(generated_at),
        # 组合包的存储模式写在产物里，Helix 登记与数据库约束都按它识别
        "storageMode": BUNDLE_STORAGE_MODE,
        "generatedAt": _format_generated_at(generated_at),
        "coverage": {
            "start": coverage_start.isoformat(),
            "end": coverage_end.isoformat(),
        },
        "qualityStatus": quality,
        "marketSelection": market_selection,
        "members": sorted(members, key=lambda m: m["datasetId"]),
    }
    
    # 计算 bundleHash
    bundle["bundleHash"] = dataset_bundle_hash(bundle)
    
    # 验证 Bundle 自洽
    verify_dataset_bundle(bundle)
    
    return bundle


def dataset_bundle_hash(bundle: Dict[str, Any]) -> str:
    """计算 bundleHash，格式 sha256:{64位小写十六进制}。
    
    计算时排除顶层的 bundleHash 字段，确保结果不受 bundleHash 自身取值影响。
    """
    return sha256_excluding(bundle, "bundleHash")


def verify_dataset_bundle(bundle: Mapping[str, Any]) -> None:
    """校验 Bundle 自洽：必需字段齐备、成员完整、质量非 blocked、bundleHash 一致。
    
    Raises:
        ManifestError: Bundle 结构或内容不合法。
    """
    if not isinstance(bundle, Mapping):
        raise ManifestError("Bundle 必须是 JSON 对象")
    
    # 检查必需字段
    required = (
        "sourceType", "schemaVersion", "datasetId", "releaseVersion",
        "generatedAt", "storageMode", "coverage", "qualityStatus",
        "marketSelection", "members", "bundleHash",
    )
    for key in required:
        if key not in bundle:
            raise ManifestError(f"Bundle 缺少必需字段: {key}")
    
    # 检查顶层取值
    if bundle["sourceType"] != BUNDLE_SOURCE_TYPE:
        raise ManifestError(
            f"sourceType 必须为 {BUNDLE_SOURCE_TYPE!r}，实际为 {bundle['sourceType']!r}"
        )
    if bundle["schemaVersion"] != BUNDLE_SCHEMA_VERSION:
        raise ManifestError(
            f"schemaVersion 必须为 {BUNDLE_SCHEMA_VERSION!r}，实际为 {bundle['schemaVersion']!r}"
        )
    if bundle["datasetId"] != BUNDLE_DATASET_ID:
        raise ManifestError(
            f"datasetId 必须为 {BUNDLE_DATASET_ID!r}，实际为 {bundle['datasetId']!r}"
        )
    if bundle["storageMode"] != BUNDLE_STORAGE_MODE:
        raise ManifestError(
            f"storageMode 必须为 {BUNDLE_STORAGE_MODE!r}，实际为 {bundle['storageMode']!r}"
        )
    
    # 检查成员集合
    members = bundle["members"]
    dataset_ids = [m["datasetId"] for m in members]
    required_ids = set(REQUIRED_BUNDLE_MEMBERS.keys())
    actual_ids = set(dataset_ids)
    
    if actual_ids != required_ids:
        missing = required_ids - actual_ids
        extra = actual_ids - required_ids
        if missing:
            raise ManifestError(f"缺少成员: {sorted(missing)}")
        if extra:
            raise ManifestError(f"多余成员: {sorted(extra)}")
    
    if len(dataset_ids) != len(actual_ids):
        from collections import Counter
        counts = Counter(dataset_ids)
        duplicates = [k for k, v in counts.items() if v > 1]
        raise ManifestError(f"重复成员: {sorted(duplicates)}")
    
    # 检查成员角色与市场映射
    for member in members:
        dataset_id = member["datasetId"]
        expected_role, expected_market = REQUIRED_BUNDLE_MEMBERS[dataset_id]
        if member["role"] != expected_role:
            raise ManifestError(
                f"成员 {dataset_id} 的角色必须为 {expected_role!r}，实际为 {member['role']!r}"
            )
        if expected_market:
            if "market" not in member:
                raise ManifestError(f"成员 {dataset_id} 缺少 market 字段")
            if member["market"] != expected_market:
                raise ManifestError(
                    f"成员 {dataset_id} 的市场必须为 {expected_market!r}，实际为 {member['market']!r}"
                )
        else:
            if "market" in member:
                raise ManifestError(f"成员 {dataset_id} 不应有 market 字段")
    
    # 检查市场选择映射
    expected_market_selection = {
        "CN_A_SHARE": "cn-stock-daily",
        "CN_A_ETF": "cn-etf-daily",
    }
    if bundle["marketSelection"] != expected_market_selection:
        raise ManifestError(
            f"marketSelection 必须为 {expected_market_selection!r}，实际为 {bundle['marketSelection']!r}"
        )
    
    # 检查质量状态：任一成员被阻断，组合包同样不可发布
    if bundle["qualityStatus"] == "blocked":
        raise ManifestError("Bundle 的质量状态不得为 blocked")
    for member in members:
        if member.get("qualityStatus") == "blocked":
            raise ManifestError(
                f"成员 {member.get('datasetId')} 的质量状态为 blocked，组合包不可发布"
            )
    
    # 检查覆盖范围一致性
    coverage_start = date.fromisoformat(bundle["coverage"]["start"])
    coverage_end = date.fromisoformat(bundle["coverage"]["end"])
    
    member_starts = [date.fromisoformat(m["coverage"]["start"]) for m in members]
    member_ends = [date.fromisoformat(m["coverage"]["end"]) for m in members]
    
    expected_start = max(member_starts)
    expected_end = min(member_ends)
    
    if coverage_start != expected_start:
        raise ManifestError(
            f"coverage.start 必须为所有成员的最大 start {expected_start.isoformat()}，"
            f"实际为 {coverage_start.isoformat()}"
        )
    if coverage_end != expected_end:
        raise ManifestError(
            f"coverage.end 必须为所有成员的最小 end {expected_end.isoformat()}，"
            f"实际为 {coverage_end.isoformat()}"
        )
    
    # 检查 bundleHash 一致性
    expected_hash = dataset_bundle_hash(bundle)
    if bundle["bundleHash"] != expected_hash:
        raise ManifestError(
            f"bundleHash 与 Bundle 内容不一致: 期望 {expected_hash!r}，实际为 {bundle['bundleHash']!r}"
        )
