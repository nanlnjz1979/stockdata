"""组合数据集测试共用夹具。

七个成员 Manifest 只保留 Bundle 构建所需的最小字段；Bundle 本体一律通过
``build_dataset_bundle`` 生成，保证测试产物始终满足 ``verify_dataset_bundle``。
成员 hash 用 datasetId 的稳定摘要，避免测试里出现伪造的短 hash。
"""

import hashlib
from datetime import datetime, timedelta, timezone

from stocks.dataset_bundle import REQUIRED_BUNDLE_MEMBERS, build_dataset_bundle

CST = timezone(timedelta(hours=8))
FIXED_GENERATED_AT = datetime(2026, 11, 4, 12, 0, tzinfo=CST)

# 覆盖范围刻意不同：共同区间应为 2016-10-31 ~ 2026-09-30
MEMBER_COVERAGE = {
    "cn-stock-daily": ("2010-01-01", "2026-11-04"),
    "cn-etf-daily": ("2016-10-31", "2026-11-04"),
    "cn-stock-dimensions": ("2010-01-01", "2026-11-04"),
    "cn-sw-industry": ("2010-01-01", "2026-11-04"),
    "cn-sw-congestion": ("2010-01-01", "2026-11-04"),
    "cn-index-daily": ("2010-01-01", "2026-11-04"),
    "cn-stock-financials": ("2010-01-01", "2026-09-30"),
}


def member_manifest(dataset_id, *, coverage=None, version=None,
                    quality="passed"):
    """构造一个最小成员 Manifest。"""
    start, end = coverage or MEMBER_COVERAGE[dataset_id]
    digest = hashlib.sha256(dataset_id.encode("utf-8")).hexdigest()
    return {
        "sourceType": "clickhouse",
        "schemaVersion": "v2",
        "datasetId": dataset_id,
        "releaseVersion": version or f"{end}-v1",
        "generatedAt": f"{end}T12:00:00+08:00",
        "coverage": {"start": start, "end": end},
        "qualityStatus": quality,
        "manifestHash": f"sha256:{digest}",
    }


def make_test_bundle(*, generated_at=FIXED_GENERATED_AT):
    """生成一个固定时间、内容自洽的 Bundle。"""
    return build_dataset_bundle(
        [member_manifest(dataset_id)
         for dataset_id in sorted(REQUIRED_BUNDLE_MEMBERS)],
        generated_at=generated_at,
    )
