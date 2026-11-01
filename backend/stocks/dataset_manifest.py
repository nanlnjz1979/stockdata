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
    QualityReport,
    check_dataset_quality,
    to_helix_quality_status,
)
from stocks.ddl_introspection import (
    DEFAULT_DATABASE,
    DdlIntrospectionError,
    SAFE_IDENTIFIER,
    collect_structure_catalog,
    components_ddl_sha256,
    structure_catalog_sha256,
)
from stocks.manifest_hash import ManifestError, manifest_sha256

logger = logging.getLogger(__name__)

SOURCE_TYPE = "clickhouse"
SCHEMA_VERSION = "v2"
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
    tables: Optional[Mapping[str, str]]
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
    component_tables: Optional[Mapping[str, tuple]] = None
    backtest_daily_execution: bool = True
    source_cutoffs: Optional[Mapping[str, str]] = None
    execution_mappings: Optional[Mapping[str, Mapping[str, str]]] = None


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

    if spec.backtest_daily_execution:
        if spec.tables is None or set(spec.tables.keys()) != set(ADJUSTMENT_MODES):
            received = [] if spec.tables is None else sorted(spec.tables.keys())
            raise ManifestBuildError(
                f"可回测日线数据集 tables 必须恰好包含 {ADJUSTMENT_MODES}，收到 {received}"
            )
    else:
        if spec.tables is not None:
            raise ManifestBuildError("非回测数据集不能声明 components.daily")
        if not spec.component_tables:
            raise ManifestBuildError("非回测数据集必须声明至少一个辅助组件")
        allowed = {"dimensions", "timeseries", "financial", "industry"}
        extra = set(spec.component_tables) - allowed
        if extra:
            raise ManifestBuildError(f"不支持的辅助组件: {sorted(extra)}")
        for component, table_names in spec.component_tables.items():
            if not table_names:
                raise ManifestBuildError(f"辅助组件 {component} 不能为空")

    if spec.storage_mode not in ("immutable_table", "current_view", "versioned_view"):
        raise ManifestBuildError(f"不支持的 storageMode: {spec.storage_mode!r}")

    if spec.storage_mode == "versioned_view":
        if not spec.source_cutoffs:
            raise ManifestBuildError("versioned_view 数据集必须声明 sourceCutoffs")
        for table, cutoff in spec.source_cutoffs.items():
            if not SAFE_IDENTIFIER.fullmatch(str(table)):
                raise ManifestBuildError(f"sourceCutoffs 表名不合法: {table!r}")
            if not str(cutoff).isdigit():
                raise ManifestBuildError(f"sourceCutoffs.{table} 必须是无符号整数")
        mappings = spec.execution_mappings
        if not isinstance(mappings, Mapping) or set(mappings) != {"daily", "auxiliary"}:
            raise ManifestBuildError("versioned_view 数据集 executionMappings 必须包含 daily/auxiliary")
        daily = mappings.get("daily")
        auxiliary = mappings.get("auxiliary")
        expected_daily = set(ADJUSTMENT_MODES) if spec.backtest_daily_execution else set()
        if not isinstance(daily, Mapping) or set(daily) != expected_daily:
            raise ManifestBuildError(
                f"executionMappings.daily 必须恰好为 {sorted(expected_daily)}"
            )
        allowed_roles = {
            "industryClassification", "industryConstituents", "industryIndex",
            "marketIndexDaily", "indexConstituents",
            # 财务指标：按报告可见日 as-of 合并，不进行情面板。
            "financialMetrics",
        }
        if not isinstance(auxiliary, Mapping) or not set(auxiliary).issubset(allowed_roles):
            raise ManifestBuildError("executionMappings.auxiliary 包含未知角色")
        for mapping_name, values in (("daily", daily), ("auxiliary", auxiliary)):
            for key, table in values.items():
                if not SAFE_IDENTIFIER.fullmatch(str(table)):
                    raise ManifestBuildError(
                        f"executionMappings.{mapping_name}.{key} 表名不合法"
                    )

    for field_name, value in (
        ("latestCompleteTradingDate", spec.latest_complete_trading_date),
        ("commonBacktestEnd", spec.common_backtest_end),
    ):
        if value is not None and value > spec.coverage_end:
            raise ManifestBuildError(f"{field_name} 不能晚于 coverage.end")


def _spec_table_names(spec: DatasetSpec) -> list[str]:
    if spec.backtest_daily_execution:
        return sorted(set(spec.tables.values()))
    return sorted({
        table
        for table_names in spec.component_tables.values()
        for table in table_names
    })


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
        if not spec.backtest_daily_execution:
            raise ManifestBuildError("非日线数据集必须显式提供 quality_report")
        quality_report = check_dataset_quality(
            conn, spec.tables, spec.coverage_start, spec.coverage_end,
            database=spec.database,
        )

    components: Dict[str, Any] = {}
    if spec.backtest_daily_execution:
        components["daily"] = {
            "database": spec.database,
            "tables": {mode: spec.tables[mode] for mode in ADJUSTMENT_MODES},
        }
    else:
        for component, table_names in spec.component_tables.items():
            components[component] = {
                "database": spec.database,
                "tables": list(table_names),
            }

    manifest: Dict[str, Any] = {
        "sourceType": SOURCE_TYPE,
        "datasetId": str(spec.dataset_id).strip(),
        "releaseVersion": str(spec.release_version).strip(),
        "schemaVersion": SCHEMA_VERSION,
        "storageMode": spec.storage_mode,
        "market": spec.market,
        "frequency": spec.frequency,
        "timeZone": spec.time_zone,
        "adjustmentModes": list(ADJUSTMENT_MODES) if spec.backtest_daily_execution else [],
        "capabilities": {
            "backtestDailyExecution": spec.backtest_daily_execution,
            "catalogOnly": not spec.backtest_daily_execution,
        },
        "coverage": {
            "start": _iso_date(spec.coverage_start, "coverage.start"),
            "end": _iso_date(spec.coverage_end, "coverage.end"),
        },
        "components": components,
        # 行数取整数。float 会触发 Java 的科学计数法，导致 hash 不一致。
        "rowCounts": {table: int(count)
                      for table, count in sorted(quality_report.row_counts.items())},
        "qualityStatus": to_helix_quality_status(quality_report.status),
        "pointInTime": dict(spec.point_in_time or {
            "financials": False, "indexConstituents": False}),
    }
    if spec.storage_mode == "versioned_view":
        manifest["sourceCutoffs"] = dict(sorted(spec.source_cutoffs.items()))
        manifest["executionMappings"] = {
            "daily": dict(sorted(spec.execution_mappings["daily"].items())),
            "auxiliary": dict(sorted(spec.execution_mappings["auxiliary"].items())),
        }

    # 最新完整交易日：不可变快照缺省等于 coverage.end（与 Helix 的归一化一致）
    latest = spec.latest_complete_trading_date or spec.coverage_end
    manifest["latestCompleteTradingDate"] = _iso_date(latest, "latestCompleteTradingDate")

    common_end = spec.common_backtest_end or spec.coverage_end
    manifest["commonBacktestEnd"] = _iso_date(common_end, "commonBacktestEnd")

    if include_ddl_hash and spec.backtest_daily_execution:
        try:
            manifest["componentsDdlHash"] = components_ddl_sha256(
                conn, spec.tables, database=spec.database
            )
        except DdlIntrospectionError as exc:
            raise ManifestBuildError(f"无法计算 DDL 摘要: {exc}") from exc

    try:
        # 结构目录记录构建时的整个 ClickHouse 数据库；数据集所有权与执行能力
        # 仍只由 components / executionMappings 声明。不能把“结构可见”误当成
        # “可授权或可执行”。
        manifest["structureCatalog"] = collect_structure_catalog(conn, spec.database)
    except DdlIntrospectionError as exc:
        raise ManifestBuildError(f"无法构建完整结构目录: {exc}") from exc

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

    components = manifest["components"]
    if not isinstance(components, Mapping):
        raise ManifestError("components 必须是对象")

    schema_version = manifest.get("schemaVersion", "v1")
    if schema_version == "v1":
        _verify_daily_component(components)
    elif schema_version == "v2":
        capabilities = manifest.get("capabilities")
        if not isinstance(capabilities, Mapping):
            raise ManifestError("v2 Manifest 缺少 capabilities")
        execution = capabilities.get("backtestDailyExecution")
        catalog_only = capabilities.get("catalogOnly")
        if not isinstance(execution, bool) or not isinstance(catalog_only, bool):
            raise ManifestError("v2 capabilities 必须包含布尔值 backtestDailyExecution/catalogOnly")
        if execution == catalog_only:
            raise ManifestError("v2 capabilities 必须且只能启用一种数据能力")
        if execution:
            _verify_daily_component(components)
        elif "daily" in components:
            raise ManifestError("catalogOnly 数据集不能声明 components.daily")

        expected_tables = _component_table_names(components)
        row_counts = manifest.get("rowCounts")
        if not isinstance(row_counts, Mapping):
            raise ManifestError("rowCounts 必须是对象")
        if set(row_counts) != expected_tables:
            raise ManifestError(
                "rowCounts 必须与 components 声明的表集合完全一致: "
                f"期望 {sorted(expected_tables)}，实际 {sorted(row_counts)}"
            )

        catalog = manifest.get("structureCatalog")
        if not isinstance(catalog, Mapping):
            raise ManifestError("v2 Manifest 缺少 structureCatalog")
        if catalog.get("database") != DEFAULT_DATABASE:
            raise ManifestError("structureCatalog.database 必须为 default")
        objects = catalog.get("objects")
        if not isinstance(objects, list) or not objects:
            raise ManifestError("structureCatalog.objects 不能为空")
        object_names = [item.get("name") if isinstance(item, Mapping) else None for item in objects]
        if object_names != sorted(object_names):
            raise ManifestError("structureCatalog.objects 必须按对象名排序")
        if len(object_names) != len(set(object_names)):
            raise ManifestError("structureCatalog.objects 不能包含重复对象")
        missing_tables = expected_tables - set(object_names)
        if missing_tables:
            raise ManifestError(
                "structureCatalog 缺少 components 声明的对象: "
                f"{sorted(missing_tables)}"
            )
        for item in objects:
            if not isinstance(item, Mapping) or not item.get("name") or not item.get("ddlHash"):
                raise ManifestError("structureCatalog.objects 含不完整对象")
        try:
            expected_catalog_hash = structure_catalog_sha256(catalog)
        except DdlIntrospectionError as exc:
            raise ManifestError(str(exc)) from exc
        if catalog.get("catalogHash") != expected_catalog_hash:
            raise ManifestError("structureCatalog.catalogHash 与内容不一致")
    else:
        raise ManifestError(f"不支持的 schemaVersion: {schema_version!r}")

    expected = manifest_sha256(dict(manifest))
    if manifest["manifestHash"] != expected:
        raise ManifestError(
            f"manifestHash 与内容不一致: 期望 {manifest['manifestHash']!r}，实际 {expected}"
        )


def _verify_daily_component(components: Mapping[str, Any]) -> None:
    daily = components.get("daily")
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


def _component_table_names(components: Mapping[str, Any]) -> set[str]:
    if not components:
        raise ManifestError("components 不能为空")
    expected: set[str] = set()
    for name, component in components.items():
        if not isinstance(component, Mapping):
            raise ManifestError(f"components.{name} 必须是对象")
        if component.get("database") != DEFAULT_DATABASE:
            raise ManifestError(f"components.{name}.database 必须为 {DEFAULT_DATABASE!r}")
        tables = component.get("tables")
        if name == "daily":
            if not isinstance(tables, Mapping):
                raise ManifestError("components.daily.tables 必须是对象")
            table_names = list(tables.values())
        else:
            if not isinstance(tables, list) or not tables:
                raise ManifestError(f"components.{name}.tables 必须是非空数组")
            table_names = tables
        for table in table_names:
            if not isinstance(table, str) or not SAFE_IDENTIFIER.match(table):
                raise ManifestError(f"components.{name} 含非法表名: {table!r}")
            expected.add(table)
    if not expected:
        raise ManifestError("components 未声明任何表")
    return expected
