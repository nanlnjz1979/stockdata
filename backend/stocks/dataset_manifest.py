"""数据集 Manifest 构建。

把 DDL 内省、质量检查与 hash 计算串起来，产出可交付 Helix 登记的 Manifest。

本模块只负责「构建」，不负责落盘与发布（见设计文档第 7 节后续步骤）。

关键约束（均来自 Helix 的 Java 实现，非推测）：

- ``sourceType`` 必须精确为 ``clickhouse``。
- ``datasetId`` / ``releaseVersion`` 必须与登记请求一致。
- ``coverage.start`` / ``coverage.end`` 必须是 ``YYYY-MM-DD`` 字符串，
  且与登记请求的覆盖范围完全一致。
- ``components.daily.database`` 必须为 ``default``。
- ``components.daily.tables`` 必须含 ``none`` / ``qfq`` / ``hfq``，值须匹配
  ``^[A-Za-z_][A-Za-z0-9_]{0,127}$``。
- **不声明 columns**：字段投影由 QWe 执行协议固定，不允许由 Manifest 控制。
- ``generatedAt`` 必须是带时区偏移的 ISO-8601（Java 用 ``OffsetDateTime.parse``）。
- 数值字段必须是 int，禁止 float（Java 对 >=1e7 的浮点用科学计数法，
  会导致两侧 hash 不一致，详见 manifest_hash 模块）。
"""

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Mapping, Optional

from stocks.dataset_quality import (
    QualityCheckError,
    QualityReport,
    check_dataset_quality,
    to_helix_quality_status,
)
from stocks.ddl_introspection import (
    DEFAULT_DATABASE,
    DdlIntrospectionError,
    components_ddl_sha256,
)
from stocks.manifest_hash import ManifestError, manifest_sha256

logger = logging.getLogger(__name__)

SOURCE_TYPE = "clickhouse"
SCHEMA_VERSION = "v1"
DEFAULT_MARKET = "CN_A_SHARE"
DEFAULT_FREQUENCY = "1d"
DEFAULT_TIME_ZONE = "Asia/Shanghai"
ADJUSTMENT_MODES = ("none", "qfq", "hfq")

# 中国标准时间。manifest 的 generatedAt 用它，避免依赖宿主时区。
CST = timezone(timedelta(hours=8))


class ManifestBuildError(RuntimeError):
    """Manifest 无法构建。"""


@dataclass(frozen=True)
class DatasetSpec:
    """构建 Manifest 所需的输入。"""

    dataset_id: str
    release_version: str
    tables: Mapping[str, str]
    coverage_start: date
    coverage_end: date
    database: str = DEFAULT_DATABASE
    market: str = DEFAULT_MARKET
    frequency: str = DEFAULT_FREQUENCY
    time_zone: str = DEFAULT_TIME_ZONE
    latest_complete_trading_date: Optional[date] = None
    common_backtest_end: Optional[date] = None
    point_in_time: Optional[Mapping[str, bool]] = None
    storage_mode: str = "current_view"


def _iso_date(value: date, field_name: str) -> str:
    if not isinstance(value, date):
        raise ManifestBuildError(f"{field_name} 必须是日期，收到 {type(value).__name__}")
    return value.isoformat()


def _validate_spec(spec: DatasetSpec) -> None:
    if not spec.dataset_id or not str(spec.dataset_id).strip():
        raise ManifestBuildError("datasetId 不能为空")
    if not spec.release_version or not str(spec.release_version).strip():
        raise ManifestBuildError("releaseVersion 不能为空")
    if spec.coverage_start > spec.coverage_end:
        raise ManifestBuildError("coverage.start 不能晚于 coverage.end")

    if set(spec.tables.keys()) != set(ADJUSTMENT_MODES):
        raise ManifestBuildError(
            f"tables 必须恰好包含 {ADJUSTMENT_MODES}，收到 {sorted(spec.tables.keys())}"
        )

    # Helix 只认这两种 storageMode
    if spec.storage_mode not in ("immutable_table", "current_view"):
        raise ManifestBuildError(f"不支持的 storageMode: {spec.storage_mode!r}")

    for field_name, value in (
        ("latestCompleteTradingDate", spec.latest_complete_trading_date),
        ("commonBacktestEnd", spec.common_backtest_end),
    ):
        if value is not None and value > spec.coverage_end:
            raise ManifestBuildError(f"{field_name} 不能晚于 coverage.end")


def build_manifest(
    conn,
    spec: DatasetSpec,
    *,
    quality_report: Optional[QualityReport] = None,
    generated_at: Optional[datetime] = None,
    include_ddl_hash: bool = True,
) -> Dict[str, Any]:
    """构建完整 Manifest（含 manifestHash）。

    Args:
        conn: ClickHouse 连接
        spec: 数据集描述
        quality_report: 复用已有的质量报告；不传则现场检查
        generated_at: 生成时间；不传则取当前 CST 时间。测试可注入固定值
        include_ddl_hash: 是否把 DDL 摘要写入 Manifest

    Returns:
        完整 Manifest 字典，含 manifestHash

    Raises:
        ManifestBuildError: 输入不合法
        QualityCheckError / DdlIntrospectionError: 检查无法执行
    """
    _validate_spec(spec)

    if quality_report is None:
        quality_report = check_dataset_quality(
            conn, spec.tables, spec.coverage_start, spec.coverage_end,
            database=spec.database,
        )

    manifest: Dict[str, Any] = {
        "sourceType": SOURCE_TYPE,
        "datasetId": str(spec.dataset_id).strip(),
        "releaseVersion": str(spec.release_version).strip(),
        "schemaVersion": SCHEMA_VERSION,
        "storageMode": spec.storage_mode,
        "market": spec.market,
        "frequency": spec.frequency,
        "timeZone": spec.time_zone,
        "adjustmentModes": list(ADJUSTMENT_MODES),
        "coverage": {
            "start": _iso_date(spec.coverage_start, "coverage.start"),
            "end": _iso_date(spec.coverage_end, "coverage.end"),
        },
        "components": {
            "daily": {
                "database": spec.database,
                "tables": {mode: spec.tables[mode] for mode in ADJUSTMENT_MODES},
            }
        },
        # 行数取整数。float 会触发 Java 的科学计数法，导致 hash 不一致。
        "rowCounts": {table: int(count)
                      for table, count in sorted(quality_report.row_counts.items())},
        "qualityStatus": to_helix_quality_status(quality_report.status),
        "pointInTime": dict(spec.point_in_time or {
            "financials": False, "indexConstituents": False}),
    }

    # 最新完整交易日：不可变快照缺省等于 coverage.end（与 Helix 的归一化一致）
    latest = spec.latest_complete_trading_date or spec.coverage_end
    manifest["latestCompleteTradingDate"] = _iso_date(latest, "latestCompleteTradingDate")

    common_end = spec.common_backtest_end or spec.coverage_end
    manifest["commonBacktestEnd"] = _iso_date(common_end, "commonBacktestEnd")

    if include_ddl_hash:
        try:
            manifest["componentsDdlHash"] = components_ddl_sha256(
                conn, spec.tables, database=spec.database
            )
        except DdlIntrospectionError as exc:
            raise ManifestBuildError(f"无法计算 DDL 摘要: {exc}") from exc

    manifest["generatedAt"] = _format_generated_at(generated_at)

    # hash 覆盖除自身外的全部字段，故必须最后计算
    manifest["manifestHash"] = manifest_sha256(manifest)
    return manifest


def _format_generated_at(value: Optional[datetime]) -> str:
    """产出带时区偏移的 ISO-8601，供 Java 的 OffsetDateTime.parse 解析。"""
    moment = value or datetime.now(CST)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=CST)
    # 秒级精度：微秒会随调用变化，对 Manifest 无意义且干扰人读
    return moment.replace(microsecond=0).isoformat()


def verify_manifest(manifest: Mapping[str, Any]) -> None:
    """校验 Manifest 自洽：必需字段齐备且 manifestHash 与内容一致。"""
    if not isinstance(manifest, Mapping):
        raise ManifestError("Manifest 必须是 JSON 对象")

    required = ("sourceType", "datasetId", "releaseVersion", "coverage",
                "components", "manifestHash")
    for key in required:
        if key not in manifest:
            raise ManifestError(f"Manifest 缺少必需字段: {key}")

    if manifest["sourceType"] != SOURCE_TYPE:
        raise ManifestError(f"sourceType 必须为 {SOURCE_TYPE!r}")

    coverage = manifest["coverage"]
    if not isinstance(coverage, Mapping) or not coverage.get("start") or not coverage.get("end"):
        raise ManifestError("coverage 必须含 start 与 end")

    daily = manifest["components"].get("daily") if isinstance(
        manifest["components"], Mapping) else None
    if not isinstance(daily, Mapping):
        raise ManifestError("components.daily 缺失")
    if daily.get("database") != DEFAULT_DATABASE:
        raise ManifestError(f"components.daily.database 必须为 {DEFAULT_DATABASE!r}")
    tables = daily.get("tables")
    if not isinstance(tables, Mapping):
        raise ManifestError("components.daily.tables 缺失")
    for mode in ADJUSTMENT_MODES:
        if mode not in tables:
            raise ManifestError(f"components.daily.tables 缺少 {mode}")

    expected = manifest_sha256(dict(manifest))
    if manifest["manifestHash"] != expected:
        raise ManifestError(
            f"manifestHash 与内容不一致: 期望 {manifest['manifestHash']!r}，实际 {expected}"
        )
