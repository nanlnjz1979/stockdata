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
    adjustment_sources: Optional[Mapping[str, Mapping[str, str]]] = None
    component_source_cutoffs: Optional[Mapping[str, Mapping[str, str]]] = None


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
        allowed = {"dimensions", "timeseries", "financial", "industry", "congestion"}
        extra = set(spec.component_tables) - allowed
        if extra:
            raise ManifestBuildError(f"不支持的辅助组件: {sorted(extra)}")
        for component, table_names in spec.component_tables.items():
            if not table_names:
                raise ManifestBuildError(f"辅助组件 {component} 不能为空")

    if spec.storage_mode not in (
        "immutable_table", "current_view", "versioned_view", "versioned_base",
    ):
        raise ManifestBuildError(f"不支持的 storageMode: {spec.storage_mode!r}")

    if spec.storage_mode in ("versioned_view", "versioned_base"):
        if not isinstance(spec.source_cutoffs, Mapping):
            raise ManifestBuildError(f"{spec.storage_mode} 数据集必须声明 sourceCutoffs")
        if spec.storage_mode == "versioned_view" and not spec.source_cutoffs:
            raise ManifestBuildError("versioned_view 数据集必须声明非空 sourceCutoffs")
        for table, cutoff in spec.source_cutoffs.items():
            if not SAFE_IDENTIFIER.fullmatch(str(table)):
                raise ManifestBuildError(f"sourceCutoffs 表名不合法: {table!r}")
            if not str(cutoff).isdigit():
                raise ManifestBuildError(f"sourceCutoffs.{table} 必须是无符号整数")
        mappings = spec.execution_mappings
        if not isinstance(mappings, Mapping) or set(mappings) != {"daily", "auxiliary"}:
            raise ManifestBuildError(f"{spec.storage_mode} 数据集 executionMappings 必须包含 daily/auxiliary")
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

        if spec.storage_mode == "versioned_base":
            if spec.backtest_daily_execution:
                adjustment_sources = spec.adjustment_sources
                if not isinstance(adjustment_sources, Mapping) or set(adjustment_sources) != set(ADJUSTMENT_MODES):
                    raise ManifestBuildError("versioned_base 日线数据集必须声明完整 adjustmentSources")
                if set(adjustment_sources["none"]) != {"price"}:
                    raise ManifestBuildError("adjustmentSources.none 必须只声明 price")
                for mode in ("qfq", "hfq"):
                    source = adjustment_sources[mode]
                    if not isinstance(source, Mapping) or set(source) != {"price", "factor"}:
                        raise ManifestBuildError(
                            f"adjustmentSources.{mode} 必须同时声明 price 和 factor"
                        )
                for mode, source in adjustment_sources.items():
                    for role, table in source.items():
                        if not SAFE_IDENTIFIER.fullmatch(str(table)):
                            raise ManifestBuildError(
                                f"adjustmentSources.{mode}.{role} 表名不合法"
                            )
                        if str(table) not in spec.source_cutoffs:
                            raise ManifestBuildError(
                                f"adjustmentSources.{mode}.{role} 缺少 sourceCutoffs"
                            )
                    if daily.get(mode) != source.get("price"):
                        raise ManifestBuildError(
                            f"executionMappings.daily.{mode} 必须等于 adjustmentSources.{mode}.price"
                        )
            else:
                cutoffs_by_component = spec.component_source_cutoffs
                if not isinstance(cutoffs_by_component, Mapping):
                    raise ManifestBuildError(
                        "versioned_base 辅助数据集必须声明 component_source_cutoffs"
                    )
                if set(cutoffs_by_component) != set(spec.component_tables or {}):
                    raise ManifestBuildError(
                        "component_source_cutoffs 必须与辅助组件完全一致"
                    )
                for component, cutoffs in cutoffs_by_component.items():
                    if not isinstance(cutoffs, Mapping):
                        raise ManifestBuildError(
                            f"辅助组件 {component} sourceCutoffs 必须是对象"
                        )
                    for table, cutoff in cutoffs.items():
                        if not SAFE_IDENTIFIER.fullmatch(str(table)) or not str(cutoff).isdigit():
                            raise ManifestBuildError(
                                f"辅助组件 {component} sourceCutoffs 不合法"
                            )
                        if str(table) not in spec.source_cutoffs:
                            raise ManifestBuildError(
                                f"辅助组件 {component} sourceCutoffs.{table} 未出现在顶层 sourceCutoffs"
                            )

            for mapping_name, values in (("daily", daily), ("auxiliary", auxiliary)):
                for role, table in values.items():
                    if str(table) not in spec.source_cutoffs:
                        raise ManifestBuildError(
                            f"executionMappings.{mapping_name}.{role} 缺少 sourceCutoffs"
                        )

            if spec.storage_mode == "versioned_base":
                execution_tables = {
                    str(table)
                    for values in (daily, auxiliary)
                    for table in values.values()
                }
                for source in (spec.adjustment_sources or {}).values():
                    execution_tables.update(str(table) for table in source.values())
                declared = {str(table) for table in spec.source_cutoffs}
                extra = declared - execution_tables
                if extra:
                    raise ManifestBuildError(
                        f"sourceCutoffs 包含非执行源: {sorted(extra)}"
                    )
                missing = execution_tables - declared
                if missing:
                    raise ManifestBuildError(
                        f"sourceCutoffs 缺少执行基表: {sorted(missing)}"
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


def _execution_base_table_names(spec: DatasetSpec) -> set[str]:
    """Return physical tables that QWeSDK must be able to read for this spec."""
    if spec.storage_mode != "versioned_base":
        return set()
    names = {
        str(table)
        for values in (spec.execution_mappings or {}).values()
        for table in values.values()
    }
    for source in (spec.adjustment_sources or {}).values():
        names.update(str(table) for table in source.values())
    return names


def build_manifest(
    conn,
    spec: DatasetSpec,
    *,
    quality_report: Optional[QualityReport] = None,
    generated_at: Optional[datetime] = None,
    include_ddl_hash: bool = True,
    structure_catalog: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """构建完整 Manifest（含 manifestHash）。

    Args:
        conn: ClickHouse 连接
        spec: 数据集描述
        quality_report: 复用已有的质量报告；不传则现场检查
        generated_at: 生成时间；不传则取当前 CST 时间。测试可注入固定值
        include_ddl_hash: 是否把 DDL 摘要写入 Manifest
        structure_catalog: 同一次批量发布已收集的结构目录快照；传入时直接复用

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
            if spec.storage_mode == "versioned_base":
                components[component]["storageMode"] = spec.storage_mode
                components[component]["sourceCutoffs"] = dict(sorted(
                    spec.component_source_cutoffs[component].items()
                ))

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
    if spec.storage_mode in ("versioned_view", "versioned_base"):
        manifest["sourceCutoffs"] = dict(sorted(spec.source_cutoffs.items()))
    if spec.execution_mappings:
        # current_view 也要写 executionMappings：Helix 的 auxiliaryExecutionTable
        # 靠它找「角色 → 执行表」的映射，缺了整个辅助数据集会被回测准入门禁拒绝。
        # 只有 sourceCutoffs（版本冻结口径）才是 versioned_* 专属。
        manifest["executionMappings"] = {
            "daily": dict(sorted(spec.execution_mappings["daily"].items())),
            "auxiliary": dict(sorted(spec.execution_mappings["auxiliary"].items())),
        }
    if spec.storage_mode == "versioned_base" and spec.backtest_daily_execution:
        manifest["adjustmentSources"] = {
            mode: dict(sorted(spec.adjustment_sources[mode].items()))
            for mode in ADJUSTMENT_MODES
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

    # 结构目录记录构建时的整个 ClickHouse 数据库；数据集所有权与执行能力
    # 仍只由 components / executionMappings 声明。不能把“结构可见”误当成
    # “可授权或可执行”。批量发布传入同一次快照，避免重复内省整库。
    if structure_catalog is None:
        try:
            structure_catalog = collect_structure_catalog(conn, spec.database)
        except DdlIntrospectionError as exc:
            raise ManifestBuildError(f"无法构建完整结构目录: {exc}") from exc
    elif not isinstance(structure_catalog, Mapping):
        raise ManifestBuildError("structure_catalog 必须是结构目录对象")
    elif structure_catalog.get("database") != spec.database:
        raise ManifestBuildError(
            f"structure_catalog 数据库 {structure_catalog.get('database')!r} "
            f"与数据集数据库 {spec.database!r} 不一致"
        )
    manifest["structureCatalog"] = dict(structure_catalog)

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
        storage_mode = manifest.get("storageMode")
        if storage_mode in ("versioned_view", "versioned_base"):
            expected_tables |= _manifest_execution_tables(manifest)
        row_counts = manifest.get("rowCounts")
        if not isinstance(row_counts, Mapping):
            raise ManifestError("rowCounts 必须是对象")
        component_tables = _component_table_names(components)
        if set(row_counts) != component_tables:
            raise ManifestError(
                "rowCounts 必须与 components 声明的表集合完全一致: "
                f"期望 {sorted(component_tables)}，实际 {sorted(row_counts)}"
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


def _manifest_execution_tables(manifest: Mapping[str, Any]) -> set[str]:
    """Validate and return physical base tables required by a v2 Manifest."""
    storage_mode = manifest.get("storageMode")
    mappings = manifest.get("executionMappings")
    if not isinstance(mappings, Mapping) or set(mappings) != {"daily", "auxiliary"}:
        raise ManifestError(f"{storage_mode} Manifest 缺少 executionMappings.daily/auxiliary")

    tables: set[str] = set()
    for mapping_name in ("daily", "auxiliary"):
        mapping = mappings.get(mapping_name)
        if not isinstance(mapping, Mapping):
            raise ManifestError(f"executionMappings.{mapping_name} 必须是对象")
        for role, table in mapping.items():
            if not isinstance(table, str) or not SAFE_IDENTIFIER.match(table):
                raise ManifestError(
                    f"executionMappings.{mapping_name}.{role} 表名不合法: {table!r}"
                )
            if storage_mode == "versioned_base" and table.startswith("qv_"):
                raise ManifestError("versioned_base 不能引用 qv_* 发布视图")
            tables.add(table)

    if storage_mode != "versioned_base":
        return tables

    cutoffs = manifest.get("sourceCutoffs")
    if not isinstance(cutoffs, Mapping):
        raise ManifestError("versioned_base Manifest 缺少 sourceCutoffs")

    adjustment_sources = manifest.get("adjustmentSources")
    if manifest.get("capabilities", {}).get("backtestDailyExecution") is True:
        if not isinstance(adjustment_sources, Mapping) or set(adjustment_sources) != set(ADJUSTMENT_MODES):
            raise ManifestError("versioned_base 日线 Manifest 缺少完整 adjustmentSources")
        daily = mappings["daily"]
        for mode in ADJUSTMENT_MODES:
            sources = adjustment_sources.get(mode)
            if not isinstance(sources, Mapping):
                raise ManifestError(f"adjustmentSources.{mode} 必须是对象")
            expected_roles = {"price"} if mode == "none" else {"price", "factor"}
            if set(sources) != expected_roles:
                raise ManifestError(
                    f"adjustmentSources.{mode} 必须恰好声明 {sorted(expected_roles)}"
                )
            if daily.get(mode) != sources.get("price"):
                raise ManifestError(
                    f"executionMappings.daily.{mode} 必须等于 adjustmentSources.{mode}.price"
                )
            for role, table in sources.items():
                if not isinstance(table, str) or not SAFE_IDENTIFIER.match(table):
                    raise ManifestError(f"adjustmentSources.{mode}.{role} 表名不合法")
                tables.add(table)

    for table in tables:
        if table not in cutoffs:
            raise ManifestError(f"sourceCutoffs 缺少执行基表: {table}")
        if not str(cutoffs[table]).isdigit():
            raise ManifestError(f"sourceCutoffs.{table} 必须是无符号整数")
    extra_cutoffs = set(cutoffs) - tables
    if extra_cutoffs:
        raise ManifestError(f"sourceCutoffs 包含非执行源: {sorted(extra_cutoffs)}")

    if manifest.get("capabilities", {}).get("catalogOnly") is True:
        for name, component in manifest["components"].items():
            if component.get("storageMode") != "versioned_base":
                raise ManifestError(f"components.{name}.storageMode 必须为 versioned_base")
            component_cutoffs = component.get("sourceCutoffs")
            if not isinstance(component_cutoffs, Mapping):
                raise ManifestError(f"components.{name}.sourceCutoffs 必须是对象")
            for table, cutoff in component_cutoffs.items():
                if not isinstance(table, str) or not SAFE_IDENTIFIER.match(table):
                    raise ManifestError(f"components.{name}.sourceCutoffs 表名不合法")
                if not str(cutoff).isdigit():
                    raise ManifestError(f"components.{name}.sourceCutoffs.{table} 必须是无符号整数")
                if cutoffs.get(table) != cutoff:
                    raise ManifestError(
                        f"components.{name}.sourceCutoffs.{table} 与顶层 cutoff 不一致"
                    )
    return tables
