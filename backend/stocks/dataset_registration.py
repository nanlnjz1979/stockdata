"""产出 Helix 数据集登记请求体。

stockdata 发布 Manifest 后，需由 Helix 管理员在 ``POST /api/v1/admin/datasets``
登记 ``datasetId + version + manifestHash`` 及元数据。登记字段多且与 Manifest
有重叠，手工抄录容易出错，故由本模块从已发布的 Manifest 直接导出请求体。

字段与 Helix 的 ``DatasetAdminRequest``（Java record）逐一对齐；JSON 键名即
record 的组件名，可直接作为请求体提交。

注意：登记（register）不等于发布（publish）。登记后 Helix 侧生命周期为
``registered``，还需管理员调用 publish 接口置为 ``ready`` 才能用于新回测。
"""

import logging
from datetime import date
from typing import Any, Dict, Mapping, Optional

from stocks.dataset_bundle import BUNDLE_SOURCE_TYPE, BUNDLE_STORAGE_MODE
from stocks.dataset_publish import PublishedVersion
from stocks.manifest_hash import ManifestError

logger = logging.getLogger(__name__)

DEFAULT_SOURCE_PROVIDER = "stockdata"
DEFAULT_LICENSE_TYPE = "internal-authorized"

# Helix 的 adjustmentMode 归一化只认这三个（含中文别名，此处用英文）
ADJUSTMENT_MODES = ("none", "qfq", "hfq")

# 数据集目录的稳定展示名。Manifest 本身不承载 UI 文案；登记时按 datasetId
# 自动补全，避免每个版本都要管理员手工填写。
DATASET_DISPLAY_NAMES = {
    "cn-stock-daily": "A 股个股日线",
    "cn-etf-daily": "ETF 日线",
    "cn-index-daily": "指数日线",
    "cn-stock-dimensions": "股票维度",
    "cn-sw-industry": "申万行业",
    "cn-sw-congestion": "申万行业拥挤度",
    "cn-stock-financials": "股票财务",
}


class RegistrationExportError(RuntimeError):
    """无法产出登记请求体。"""


def _text(value: Any, field_name: str) -> str:
    if value is None or not str(value).strip():
        raise RegistrationExportError(f"Manifest 缺少 {field_name}，无法导出登记请求")
    return str(value).strip()


def _date_text(value: Any, field_name: str) -> str:
    text = _text(value, field_name)
    try:
        date.fromisoformat(text)
    except ValueError as exc:
        raise RegistrationExportError(f"{field_name} 不是合法日期: {text!r}") from exc
    return text


def artifact_hash(artifact: Mapping[str, Any]) -> str:
    """取产物身份 hash：组合清单用 bundleHash，普通 Manifest 用 manifestHash。

    Helix 的 HTTP 契约字段仍叫 manifestHash；映射只发生在 stockdata 内部，
    不改动远端接口，也不修改 QWeSDK RunSpec。
    """
    return str(
        artifact.get("bundleHash")
        or artifact.get("manifestHash")
        or ""
    ).strip()


def build_registration_request(
    manifest: Mapping[str, Any],
    *,
    adjustment_mode: Optional[str] = None,
    source_provider: str = DEFAULT_SOURCE_PROVIDER,
    license_type: str = DEFAULT_LICENSE_TYPE,
    service_status: Optional[str] = None,
    quality_report_ref: Optional[str] = None,
    display_name: Optional[str] = None,
) -> Dict[str, Any]:
    """从已发布的 Manifest 产出 Helix 登记请求体。

    Args:
        manifest: 已发布 Manifest（含 manifestHash）
        adjustment_mode: 登记记录默认复权口径；不传时，可执行日线优先 hfq，
            兼容旧版单口径目录；辅助数据集使用 none
        source_provider / license_type: 来源与授权，Helix 仅存储不校验
        service_status: 服务状态，缺省不传
        quality_report_ref: 质量报告引用；当前 stockdata 无对象存储，缺省不传
        display_name: 展示名；缺省按 datasetId 从稳定映射补全，未知数据集不传

    Returns:
        可直接作为 ``POST /api/v1/admin/datasets`` 请求体的字典
    """
    is_bundle = manifest.get("sourceType") == BUNDLE_SOURCE_TYPE
    if adjustment_mode is None and is_bundle:
        # 组合清单覆盖 A 股/ETF 的多种复权口径，登记默认取 hfq；
        # 实际口径由 Helix 展开后的主数据集决定，不由组合包本身执行行情。
        adjustment_mode = "hfq"
    elif adjustment_mode is None:
        capabilities = manifest.get("capabilities")
        executable_daily = (
            isinstance(capabilities, Mapping)
            and capabilities.get("backtestDailyExecution") is True
            and capabilities.get("catalogOnly") is False
        )
        declared_modes = manifest.get("adjustmentModes")
        if executable_daily and isinstance(declared_modes, list) and "hfq" in declared_modes:
            adjustment_mode = "hfq"
        elif executable_daily and isinstance(declared_modes, list) and "none" in declared_modes:
            adjustment_mode = "none"
        else:
            adjustment_mode = "none"

    if adjustment_mode not in ADJUSTMENT_MODES:
        raise RegistrationExportError(
            f"adjustmentMode 必须是 {ADJUSTMENT_MODES} 之一，收到 {adjustment_mode!r}"
        )

    coverage = manifest.get("coverage")
    if not isinstance(coverage, Mapping):
        raise RegistrationExportError("Manifest 缺少 coverage")
    coverage_start = _date_text(coverage.get("start"), "coverage.start")
    coverage_end = _date_text(coverage.get("end"), "coverage.end")
    if is_bundle:
        # 组合清单没有 components；用六个成员各自的覆盖区间构成 componentCoverage。
        # 键为 datasetId，Helix 据此校验成员生命周期、质量与授权。
        members = manifest.get("members")
        if not isinstance(members, list) or not members:
            raise RegistrationExportError("组合清单缺少 members，无法生成 componentCoverage")
        component_coverage = {}
        for member in members:
            if not isinstance(member, Mapping):
                raise RegistrationExportError("组合清单 members 含非法条目")
            member_id = _text(member.get("datasetId"), "members.datasetId")
            member_coverage = member.get("coverage")
            if not isinstance(member_coverage, Mapping):
                raise RegistrationExportError(f"成员 {member_id} 缺少 coverage")
            component_coverage[member_id] = {
                "start": _date_text(member_coverage.get("start"),
                                    f"{member_id}.coverage.start"),
                "end": _date_text(member_coverage.get("end"),
                                  f"{member_id}.coverage.end"),
            }
    else:
        components = manifest.get("components")
        if not isinstance(components, Mapping) or not components:
            raise RegistrationExportError("Manifest 缺少 components，无法生成 componentCoverage")
        component_coverage = {}
        for component in sorted(components):
            if not isinstance(component, str) or not component.strip():
                raise RegistrationExportError("Manifest components 含非法组件名")
            component_coverage[component] = {
                "start": coverage_start,
                "end": coverage_end,
            }

    # 组合包包含财务数据，声明支持可见日；指数成分仍不声明时点能力
    point_in_time = (
        {"financials": True, "indexConstituents": False}
        if is_bundle else manifest.get("pointInTime")
    )
    if point_in_time is not None and not isinstance(point_in_time, Mapping):
        raise RegistrationExportError("Manifest 的 pointInTime 必须是对象")

    dataset_id = _text(manifest.get("datasetId"), "datasetId")
    resolved_display_name = (
        _text(display_name, "displayName")
        if display_name is not None
        else DATASET_DISPLAY_NAMES.get(dataset_id)
    )
    if resolved_display_name is not None and len(resolved_display_name) > 120:
        raise RegistrationExportError("displayName 不能超过 120 个字符")

    payload: Dict[str, Any] = {
        "id": dataset_id,
        "version": _text(manifest.get("releaseVersion"), "releaseVersion"),
        "manifestHash": _text(artifact_hash(manifest), "manifestHash/bundleHash"),
        "adjustmentMode": adjustment_mode,
        "coverageStart": coverage_start,
        "coverageEnd": coverage_end,
        "qualityStatus": _text(manifest.get("qualityStatus"), "qualityStatus"),
        "sourceProvider": source_provider,
        "licenseType": license_type,
        "componentCoverage": component_coverage,
        # 整份 Manifest 原样带上，Helix 会做 sourceType/coverage/components 校验
        "manifestJson": dict(manifest),
    }

    optional = {
        "market": "CN_A_SHARE+CN_A_ETF" if is_bundle else manifest.get("market"),
        "frequency": manifest.get("frequency"),
        "timeZone": manifest.get("timeZone"),
        "schemaVersion": manifest.get("schemaVersion"),
        "generatedAt": manifest.get("generatedAt"),
        "storageMode": BUNDLE_STORAGE_MODE if is_bundle else manifest.get("storageMode"),
        "latestCompleteTradingDate": manifest.get("latestCompleteTradingDate"),
        "commonBacktestEnd": manifest.get("commonBacktestEnd"),
        "serviceStatus": service_status,
        "qualityReportRef": quality_report_ref,
        "displayName": resolved_display_name,
    }
    for key, value in optional.items():
        if value is not None and str(value).strip():
            payload[key] = str(value).strip()

    if point_in_time is not None:
        payload["pointInTime"] = dict(point_in_time)
        # 由 pointInTime 推导的布尔位，Helix 用于展示是否支持时点数据
        payload["pointInTimeSupport"] = bool(point_in_time.get("financials", False))

    return payload


def export_registration_from_published(
    record: PublishedVersion,
    manifest: Mapping[str, Any],
    **kwargs: Any,
) -> Dict[str, Any]:
    """从发布记录 + Manifest 原文导出登记请求体，并校验两者一致。"""
    expected_hash = artifact_hash(manifest)
    if record.manifest_hash != expected_hash:
        raise ManifestError(
            f"发布记录与产物不一致: 记录={record.manifest_hash} "
            f"产物={expected_hash}"
        )
    payload = build_registration_request(manifest, **kwargs)

    # 版本表与 Manifest 的覆盖范围必须一致，避免登记到错误区间
    if payload["coverageStart"] != record.coverage_start.isoformat():
        raise RegistrationExportError(
            f"coverage.start 与发布记录不一致: {payload['coverageStart']} vs {record.coverage_start}"
        )
    if payload["coverageEnd"] != record.coverage_end.isoformat():
        raise RegistrationExportError(
            f"coverage.end 与发布记录不一致: {payload['coverageEnd']} vs {record.coverage_end}"
        )
    return payload
