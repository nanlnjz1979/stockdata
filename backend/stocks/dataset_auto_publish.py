"""数据集 Manifest 的自动发布入口。

供轻量调度器每日调用：按当前数据状态构建并发布一个新版本的 Manifest。

## 为什么需要单独一层

命令行工具 publish_dataset 需要人工指定版本号与覆盖范围。定时任务则应当自行
推导这些值，否则「每天自动发布」就失去意义。

## 设计取舍

**版本号取最新完整交易日**（YYYY-MM-DD）。同一交易日已有 v2 时只幂等同步
远端；已有 v1 时不能原地改写，而发布同日的 `YYYY-MM-DD-v2` 迁移版本。版本
发布后始终不可变，重复运行只同步，不覆盖。

**质量不达标则拒绝发布**。定时任务无人值守，不应使用 --allow-failed 这类
强制开关；坏数据宁可不发布，由日志与告警暴露。

**依赖不可用时安静退出**。ClickHouse 或交易日历未就绪时返回 skipped 而非抛错——
定时任务失败会产生告警噪音，而「数据还没准备好」是正常状态。
"""

import logging
from datetime import date, datetime, timedelta
from typing import Optional

from stocks.dataset_manifest import DatasetSpec, build_manifest
from stocks.dataset_publish import (
    PublishError,
    VersionAlreadyPublished,
    find_published,
    publish_manifest,
    read_published_manifest,
)
from stocks.dataset_quality import (
    QualityCheckError,
    _require_identifier,
    assert_publishable,
    check_catalog_component_quality,
    check_dataset_quality,
)
from stocks.dataset_versioned_views import (
    create_fixed_execution_views,
    execution_source_cutoffs,
    execution_view_mappings,
)
from stocks.ddl_introspection import DdlIntrospectionError, collect_structure_catalog
from stocks.manifest_hash import ManifestError
from stocks.helix_dataset_client import sync_manifest

logger = logging.getLogger(__name__)

# 自动发布的默认数据集配置。与 publish_dataset 命令保持一致。
DEFAULT_DATASET_ID = "cn-stock-daily"
DEFAULT_TABLES = {
    "none": "stock_daily_v",
    "qfq": "stock_daily_qfq_v",
    "hfq": "stock_daily_hfq_v",
}
DEFAULT_COVERAGE_START = date(2010, 1, 1)

# ETF 数据集：none 指向原始视图，qfq/hfq 指向按 etf_fq_factor 换算的复权视图。
# 因子表为空时质量门禁会因空表拒绝发布——这是对的：声明了复权方式就必须有数据。
ETF_DATASET_ID = "cn-etf-daily"
ETF_TABLES = {
    "none": "etf_daily_v",
    "qfq": "etf_daily_qfq_v",
    "hfq": "etf_daily_hfq_v",
}
ETF_COVERAGE_START = date(2016, 10, 31)

# 辅助数据没有统一的 date 列，不能被回测执行器当作日线行情使用；它们仍作为
# 版本化数据集登记，以获得授权、质量门禁、不可变快照和完整结构目录。
STOCK_DIMENSIONS_DATASET_ID = "cn-stock-dimensions"
STOCK_DIMENSIONS_TABLES = (
    "stock_info", "stock_info_v", "stock_data",
    "fq_factor", "fq_factor_v",
    "etf_info", "etf_info_v", "etf_fq_factor",
    "cn_trade_calendar", "cn_trade_calendar_snapshots",
)
# 覆盖终点只取可观测的业务时间序列。交易日历含未来投影，维表本身是当前快照，
# 都不能单独证明数据实际覆盖到哪一天；多个序列同时存在时取最早的终点，形成共同
# 可声明区间。
STOCK_DIMENSIONS_COVERAGE_TABLES = ("stock_daily", "fq_factor", "etf_fq_factor")

SW_INDUSTRY_DATASET_ID = "cn-sw-industry"
SW_INDUSTRY_TABLES = (
    "sw_index", "sw_index_v",
    "sw_industry_data", "sw_industry_data_v",
    "sw_industry_stocks", "sw_industry_stocks_v",
)
SW_INDUSTRY_COVERAGE_TABLES = ("sw_index",)

INDEX_DATASET_ID = "cn-index-daily"
INDEX_DATASET_TABLES = ("index_daily", "stock_index", "stock_index_v")
INDEX_COVERAGE_TABLES = ("index_daily",)

FINANCIAL_DATASET_ID = "cn-stock-financials"
# 财务：物理表 + 版本化执行视图。执行视图按 _version 冻结每个报告期当时
# 可见的修订版本，并带上 visible_date —— as-of 合并依赖它，不能直接读物理表。
FINANCIAL_DATASET_TABLES = ("stock_fin", "stock_fin_v",)
FINANCIAL_COVERAGE_TABLES = ("stock_fin",)

# 交易日历只能说明“市场已经收盘”，不能证明所有代码都已入库。发布候选日至少
# 要保留上一完整日 95% 的证券数；新股/退市带来的正常变化远小于采集未完成的缺口。
_COMPLETENESS_LOOKBACK_DAYS = 31
_MIN_COMPLETE_DAY_RATIO = 0.95

# 每次自动发布依次处理的数据集。ETF 表为空时安静跳过（首次回填前不该报警）。
AUTO_PUBLISH_DATASETS = (
    {
        "dataset_id": DEFAULT_DATASET_ID,
        "tables": DEFAULT_TABLES,
        "coverage_start": DEFAULT_COVERAGE_START,
        "market": "CN_A_SHARE",
        "skip_when_empty": False,
        "backtest_daily_execution": True,
        "point_in_time": {"financials": False, "indexConstituents": False},
    },
    {
        "dataset_id": ETF_DATASET_ID,
        "tables": ETF_TABLES,
        "coverage_start": ETF_COVERAGE_START,
        "market": "CN_A_ETF",
        "skip_when_empty": True,
        "backtest_daily_execution": True,
        "point_in_time": {"financials": False, "indexConstituents": False},
    },
    {
        "dataset_id": STOCK_DIMENSIONS_DATASET_ID,
        "component_tables": {"dimensions": STOCK_DIMENSIONS_TABLES},
        "coverage_end_tables": STOCK_DIMENSIONS_COVERAGE_TABLES,
        "coverage_start": DEFAULT_COVERAGE_START,
        "market": "CN_A_SHARE",
        "skip_when_empty": False,
        "backtest_daily_execution": False,
        "point_in_time": {"financials": False, "indexConstituents": False},
    },
    {
        "dataset_id": SW_INDUSTRY_DATASET_ID,
        "component_tables": {"industry": SW_INDUSTRY_TABLES},
        "coverage_end_tables": SW_INDUSTRY_COVERAGE_TABLES,
        "coverage_start": DEFAULT_COVERAGE_START,
        "market": "CN_A_SHARE",
        "skip_when_empty": False,
        "backtest_daily_execution": False,
        "point_in_time": {"financials": False, "indexConstituents": False},
    },
    {
        "dataset_id": INDEX_DATASET_ID,
        "component_tables": {"timeseries": INDEX_DATASET_TABLES},
        "coverage_end_tables": INDEX_COVERAGE_TABLES,
        "coverage_start": DEFAULT_COVERAGE_START,
        "market": "CN_A_SHARE",
        "skip_when_empty": False,
        "backtest_daily_execution": False,
        "point_in_time": {"financials": False, "indexConstituents": False},
    },
    {
        "dataset_id": FINANCIAL_DATASET_ID,
        "component_tables": {"financial": FINANCIAL_DATASET_TABLES},
        "coverage_end_tables": FINANCIAL_COVERAGE_TABLES,
        "coverage_start": DEFAULT_COVERAGE_START,
        "market": "CN_A_SHARE",
        "skip_when_empty": False,
        "backtest_daily_execution": False,
        "point_in_time": {"financials": True, "indexConstituents": False},
    },
)


class AutoPublishSkipped(RuntimeError):
    """本次无需发布（非错误）。"""


def _persistent_catalog_objects(catalog: dict) -> Optional[tuple]:
    """Return the structural identity used to decide whether a release is reusable.

    Every Manifest still stores the complete database snapshot, including the
    generated ``qv_*`` execution views. Those views are release artifacts: one
    dataset publishing a new view must not force every other dataset to create
    another revision, otherwise daily publishing never reaches a stable state.
    Their exact definitions are verified separately by
    ``create_fixed_execution_views``. Persistent tables/views, including every
    column and DDL field, remain part of the comparison.
    """
    if not isinstance(catalog, dict):
        return None
    objects = catalog.get("objects")
    if not isinstance(objects, list):
        return None
    if any(
        not isinstance(item, dict) or not isinstance(item.get("name"), str)
        for item in objects
    ):
        return None
    persistent = [item for item in objects if not item["name"].startswith("qv_")]
    return catalog.get("database"), persistent


def _catalog_object_names(catalog: dict) -> Optional[set]:
    if not isinstance(catalog, dict):
        return None
    objects = catalog.get("objects")
    if not isinstance(objects, list):
        return None
    if any(
        not isinstance(item, dict) or not isinstance(item.get("name"), str)
        for item in objects
    ):
        return None
    return {item["name"] for item in objects}


def _execution_view_names(execution_mappings: dict) -> Optional[set]:
    """Return every fixed execution view declared by a Manifest."""
    if not isinstance(execution_mappings, dict):
        return None
    names = set()
    for mapping_name in ("daily", "auxiliary"):
        mapping = execution_mappings.get(mapping_name)
        if not isinstance(mapping, dict):
            return None
        for view_name in mapping.values():
            if not isinstance(view_name, str) or not view_name.startswith("qv_"):
                return None
            names.add(view_name)
    return names


def _manifest_matches_release(
    manifest: dict,
    *,
    current_structure_catalog: dict,
    dataset_id: str,
    release_version: str,
    tables: Optional[dict],
    coverage_start: date,
    coverage_end: date,
    market: str,
    component_tables: Optional[dict],
    backtest_daily_execution: bool,
    source_cutoffs: dict,
    execution_mappings: dict,
    point_in_time: Optional[dict] = None,
) -> bool:
    """判断已发布 Manifest 是否仍与当前发布配置一致。

    版本不可变，因此不能只凭 schemaVersion=v2 就认定同日的旧版本仍可复用。
    表映射、覆盖区间或能力发生变化时，必须发布新的修订版本。这里只比较冻结在
    Manifest 中的配置；持久表/视图的名称、列和 DDL 也必须与当前结构完全一致。
    """
    if manifest.get("schemaVersion") != "v2":
        return False
    if manifest.get("datasetId") != dataset_id:
        return False
    if manifest.get("releaseVersion") != release_version:
        return False
    if manifest.get("market") != market:
        return False
    if manifest.get("storageMode") != "versioned_view":
        return False

    coverage = manifest.get("coverage") or {}
    if coverage.get("start") != coverage_start.isoformat():
        return False
    if coverage.get("end") != coverage_end.isoformat():
        return False

    capabilities = manifest.get("capabilities") or {}
    if capabilities.get("backtestDailyExecution") is not backtest_daily_execution:
        return False
    if capabilities.get("catalogOnly") is backtest_daily_execution:
        return False
    if manifest.get("sourceCutoffs") != source_cutoffs:
        return False
    if manifest.get("executionMappings") != execution_mappings:
        return False

    components = manifest.get("components") or {}
    if backtest_daily_execution:
        daily = components.get("daily") or {}
        components_match = daily.get("tables") == tables
        expected_tables = set((tables or {}).values())
    else:
        expected_components = component_tables or {}
        if set(components) != set(expected_components):
            return False
        for name, expected_tables_for_component in expected_components.items():
            component = components.get(name) or {}
            if tuple(component.get("tables") or ()) != tuple(expected_tables_for_component):
                return False
        components_match = True
        expected_tables = {
            table
            for table_names in expected_components.values()
            for table in table_names
        }

    if not components_match:
        return False

    expected_point_in_time = dict(point_in_time or {
        "financials": False,
        "indexConstituents": False,
    })
    if manifest.get("pointInTime") != expected_point_in_time:
        return False

    released_catalog = manifest.get("structureCatalog") or {}
    released_objects = _persistent_catalog_objects(released_catalog)
    current_objects = _persistent_catalog_objects(current_structure_catalog)
    if released_objects is None or current_objects is None:
        return False
    if released_objects != current_objects:
        return False

    execution_view_names = _execution_view_names(execution_mappings)
    released_names = _catalog_object_names(released_catalog)
    current_names = _catalog_object_names(current_structure_catalog)
    if execution_view_names is None or released_names is None or current_names is None:
        return False
    if not execution_view_names.issubset(released_names):
        return False
    if not execution_view_names.issubset(current_names):
        return False

    object_names = {item["name"] for item in current_objects[1]}
    return expected_tables.issubset(object_names)


def _select_release_version(
    conn,
    *,
    dataset_id: str,
    base_version: str,
    tables: Optional[dict],
    coverage_start: date,
    coverage_end: date,
    market: str,
    component_tables: Optional[dict],
    backtest_daily_execution: bool,
    source_cutoffs: dict,
    structure_catalog: dict,
    point_in_time: Optional[dict] = None,
):
    """复用语义兼容的冻结版本，否则返回同日下一个修订版本号。"""
    def matches(manifest, version):
        mappings = execution_view_mappings(
            dataset_id=dataset_id,
            release_version=version,
            tables=tables,
            component_tables=component_tables,
            backtest_daily_execution=backtest_daily_execution,
            source_cutoffs=source_cutoffs,
        )
        return _manifest_matches_release(
            manifest,
            current_structure_catalog=structure_catalog,
            dataset_id=dataset_id,
            release_version=version,
            tables=tables,
            coverage_start=coverage_start,
            coverage_end=coverage_end,
            market=market,
            component_tables=component_tables,
            backtest_daily_execution=backtest_daily_execution,
            source_cutoffs=source_cutoffs,
            execution_mappings=mappings,
            point_in_time=point_in_time,
        )

    existing = find_published(conn, dataset_id, base_version)
    if existing is None:
        return base_version, None, None

    def read_reusable_manifest(record):
        """历史版本校验失败时继续找新修订号，不修改或覆盖原版本。"""
        try:
            return read_published_manifest(record)
        except ManifestError as exc:
            logger.warning(
                "[自动发布] 忽略无法通过当前校验的历史版本 %s@%s: %s",
                record.dataset_id, record.version, exc,
            )
            return None

    manifest = read_reusable_manifest(existing)
    if manifest is not None:
        schema_version = manifest.get("schemaVersion", "v1")
        if schema_version not in {"v1", "v2"}:
            raise PublishError(
                f"{dataset_id}@{base_version} 的 schemaVersion={schema_version!r} 不受支持；"
                "版本不可变，不能覆盖或猜测迁移方式"
            )
        if matches(manifest, base_version):
            return base_version, existing, manifest

    # v1 迁移为 v2；已有 v2 但配置已变化时继续生成 v3、v4……。
    # 上限只用于防止历史坏链导致无限追号，正常修复一次即可命中新版本。
    for revision in range(2, 10):
        version = f"{base_version}-v{revision}"
        existing = find_published(conn, dataset_id, version)
        if existing is None:
            return version, None, None
        manifest = read_reusable_manifest(existing)
        if manifest is None:
            continue
        if manifest.get("schemaVersion") != "v2":
            raise PublishError(
                f"{dataset_id}@{version} 已存在但不是 v2；版本不可变，拒绝覆盖"
            )
        if matches(manifest, version):
            return version, existing, manifest
    raise PublishError(
        f"{dataset_id}@{base_version} 的修订版本已到 v9 仍与当前配置不兼容，拒绝继续追号"
    )


def _coerce_trading_date(value) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _latest_complete_table_date(conn, table: str, ceiling: date) -> Optional[date]:
    """返回视图最近一个行数未明显骤降的日期。

    stable view 的 ``count()`` 只限定最近 31 天，避免全历史 GROUP BY。一个日期
    只有在行数达到其后三个观测日最大值的 95% 时才视为完整；这样可以把刚采到
    少量代码的当日排除掉，同时容忍正常的新增、退市和停牌变化。
    """
    table = _require_identifier(table, "table")
    start = ceiling - timedelta(days=_COMPLETENESS_LOOKBACK_DAYS)
    rows = conn.execute(
        f"""
        SELECT toDate(date) AS trade_date, count() AS row_count
        FROM default.{table}
        WHERE date >= toDate('{start.isoformat()}')
          AND date <= toDate('{ceiling.isoformat()}')
        GROUP BY trade_date
        ORDER BY trade_date DESC
        LIMIT 5
        """
    ) or []
    observations = []
    for row in rows:
        if len(row) < 2:
            raise QualityCheckError(f"{table} 的完整性探测返回了不完整结果")
        row_count = int(row[1] or 0)
        if row_count > 0:
            observations.append((_coerce_trading_date(row[0]), row_count))
    if not observations:
        return None

    for index, (trade_date, row_count) in enumerate(observations[:-1]):
        baseline = max(count for _, count in observations[index + 1:index + 4])
        if row_count >= baseline * _MIN_COMPLETE_DAY_RATIO:
            return trade_date
    # 只有一天数据时无从比较；保留最老观测日作为可发布日，而不是静默丢弃。
    return observations[-1][0]


def _latest_complete_trading_date(
    conn,
    *,
    tables: Optional[dict] = None,
) -> Optional[date]:
    """取最近一个日历已收盘且行情表实际完整的交易日。

    日历只提供理论上限；日线数据集还必须检查 none/qfq/hfq 三张表最近的实际
    行数，避免把收盘后仍在分批入库的当日发布成完整版本。调用方不传 ``tables``
    时保留纯日历语义，供目录型数据集使用。
    """
    from stocks.trading_calendar import (
        DATA_UPDATE_TIME,
        get_projected_days,
        get_published_calendar,
    )

    calendar = get_published_calendar()
    if not calendar:
        return None
    projected = get_projected_days()
    open_days = [
        day for day, is_open in calendar.items() if is_open and day not in projected
    ]
    if not open_days:
        return None

    now = datetime.now()
    candidate = now.date()
    if now.time() < DATA_UPDATE_TIME:
        candidate -= timedelta(days=1)
    eligible = [day for day in open_days if day <= candidate]
    if not eligible:
        return None
    calendar_latest = max(eligible)
    if not tables:
        return calendar_latest

    table_latest = [
        _latest_complete_table_date(conn, table, calendar_latest)
        for table in tables.values()
    ]
    if any(day is None for day in table_latest):
        return None
    latest = min(day for day in table_latest if day is not None)
    if latest < calendar_latest:
        logger.info(
            "[自动发布] 行情尚未完整，发布日期由 %s 回退到 %s（tables=%s）",
            calendar_latest, latest, list(tables.values()),
        )
    return latest


def _catalog_coverage_end(conn, tables: tuple) -> date:
    """返回目录型数据集各业务时间序列的共同覆盖终点。

    目录型数据集包含维表、财务和行业等不同粒度。交易日历的 latest 只代表
    “市场理论上已经收盘”，不能证明每张业务表都已更新到那天。这里逐表读取真实
    ``max(date)``，再取最小值，保证顶层 coverage.end 对所有被声明的序列都成立。
    没有任何可观测日期的组件不能发布，避免把空表或纯快照冒充有覆盖的数据集。
    """
    if not tables:
        raise QualityCheckError("目录型数据集必须声明 coverage_end_tables")

    latest_dates = []
    for table in tables:
        table = _require_identifier(table, "coverage table")
        rows = conn.execute(f"SELECT max(date) FROM default.{table}") or []
        if not rows or len(rows[0]) < 1 or rows[0][0] is None:
            raise QualityCheckError(f"{table} 没有可观测的业务日期，无法声明覆盖终点")
        latest_dates.append(_coerce_trading_date(rows[0][0]))
    return min(latest_dates)


def _sync_published(record, manifest: dict, *, reason: str = "") -> dict:
    """Return a successful local-publication result after attempting Helix sync."""
    try:
        registration = sync_manifest(manifest)
    except Exception as exc:  # local immutable publication remains authoritative
        logger.warning("[自动发布] %s@%s 远端同步异常: %s",
                       record.dataset_id, record.version, exc)
        registration = {"status": "failed", "reason": "远端同步异常，已保留本地发布"}

    payload = {
        "status": "published",
        "version": record.version,
        "manifestHash": record.manifest_hash,
        "manifestPath": record.manifest_path,
        "registration": registration,
    }
    if reason:
        payload["reason"] = reason
    return payload


def auto_publish_dataset(dataset_id: str = DEFAULT_DATASET_ID,
                         tables: Optional[dict] = None,
                         coverage_start: date = DEFAULT_COVERAGE_START,
                         market: str = "CN_A_SHARE",
                         skip_when_empty: bool = False,
                         component_tables: Optional[dict] = None,
                         coverage_end_tables: Optional[tuple] = None,
                         backtest_daily_execution: bool = True,
                         point_in_time: Optional[dict] = None) -> dict:
    """构建并发布一个新版本的 Manifest。

    Returns:
        {"status": "published"|"skipped", "version": ..., "manifestHash": ..., "reason": ...}

    Raises:
        PublishError / QualityCheckError: 质量不达标或发布失败（需人工介入）
    """
    from db.db_pool import get_conn, put_conn

    if backtest_daily_execution:
        tables = dict(tables or DEFAULT_TABLES)
        component_tables = None
        coverage_end_tables = None
    else:
        if tables is not None:
            raise ValueError("非回测数据集不能提供 tables，请使用 component_tables")
        if not component_tables:
            raise ValueError("非回测数据集必须提供 component_tables")
        if not coverage_end_tables:
            raise ValueError("非回测数据集必须提供 coverage_end_tables")
        tables = None

    # 取连接本身也可能失败（ClickHouse 未启动）。数据源不可用属正常状态，
    # 不应让每日任务报错——否则会产生无意义的失败记录与告警噪音。
    try:
        conn = get_conn()
    except Exception as exc:
        reason = f"无法连接 ClickHouse: {exc}"
        logger.info("[自动发布] 跳过: %s", reason)
        return {"status": "skipped", "reason": reason}

    try:
        # 空表（如 ETF 首次回填前）属「数据未就绪」，安静跳过而不是报失败
        if skip_when_empty and backtest_daily_execution:
            try:
                rows = conn.execute(f"SELECT count() FROM default.{tables['none']}")
                if not rows or not rows[0][0]:
                    reason = f"{tables['none']} 尚无数据"
                    logger.info("[自动发布] %s 跳过: %s", dataset_id, reason)
                    return {"status": "skipped", "reason": reason}
            except Exception:
                # 判断不了是否为空就继续，交给质量检查兜底
                logger.debug("[自动发布] %s 空表检查失败", dataset_id, exc_info=True)

        try:
            latest = _latest_complete_trading_date(conn, tables=tables)
        except Exception as exc:
            # 日历未就绪属正常状态（如尚未首次同步），安静跳过
            reason = f"交易日历不可用: {exc}"
            logger.info("[自动发布] 跳过: %s", reason)
            return {"status": "skipped", "reason": reason}

        if latest is None:
            reason = "交易日历无已发布快照"
            logger.info("[自动发布] 跳过: %s", reason)
            return {"status": "skipped", "reason": reason}

        coverage_end = (
            latest if backtest_daily_execution
            else _catalog_coverage_end(conn, coverage_end_tables)
        )
        source_cutoffs = execution_source_cutoffs(
            conn,
            tables=tables,
            component_tables=component_tables,
            backtest_daily_execution=backtest_daily_execution,
        )
        structure_catalog = collect_structure_catalog(conn)
        base_version = latest.isoformat()
        version, existing, existing_manifest = _select_release_version(
            conn,
            dataset_id=dataset_id,
            base_version=base_version,
            tables=tables,
            coverage_start=coverage_start,
            coverage_end=coverage_end,
            market=market,
            component_tables=component_tables,
            backtest_daily_execution=backtest_daily_execution,
            source_cutoffs=source_cutoffs,
            structure_catalog=structure_catalog,
            point_in_time=point_in_time,
        )
        fixed_views = create_fixed_execution_views(
            conn,
            dataset_id=dataset_id,
            release_version=version,
            tables=tables,
            component_tables=component_tables,
            backtest_daily_execution=backtest_daily_execution,
            source_cutoffs=source_cutoffs,
        )
        if existing is not None:
            reason = f"{dataset_id}@{version} 本地已发布且与当前配置一致，继续同步 Helix"
            logger.info("[自动发布] %s", reason)
            return _sync_published(existing, existing_manifest, reason=reason)

        spec = DatasetSpec(
            dataset_id=dataset_id,
            release_version=version,
            tables=tables,
            coverage_start=coverage_start,
            coverage_end=coverage_end,
            market=market,
            storage_mode="versioned_view",
            component_tables=component_tables,
            backtest_daily_execution=backtest_daily_execution,
            point_in_time=point_in_time,
            source_cutoffs=fixed_views.source_cutoffs,
            execution_mappings=fixed_views.execution_mappings,
        )

        if backtest_daily_execution:
            report = check_dataset_quality(
                conn, spec.tables, spec.coverage_start, spec.coverage_end,
                database=spec.database,
            )
        else:
            component_names = [
                table
                for names in spec.component_tables.values()
                for table in names
            ]
            report = check_catalog_component_quality(
                conn, component_names, database=spec.database,
            )
        # 定时任务无人值守，质量不达标一律拒绝（不提供强制发布开关）
        assert_publishable(report, allow_failed=False)

        manifest = build_manifest(conn, spec, quality_report=report)
        record = publish_manifest(conn, manifest)
    except VersionAlreadyPublished as exc:
        # 并发情况下另一进程刚发布同版本：读取其不可变原文并继续远端同步。
        existing = find_published(conn, dataset_id, version)
        if existing is None:
            logger.info("[自动发布] 并发发布后仍查不到版本: %s", exc)
            return {"status": "skipped", "reason": str(exc)}
        manifest = read_published_manifest(existing)
        return _sync_published(existing, manifest, reason=str(exc))
    except (QualityCheckError, DdlIntrospectionError, PublishError) as exc:
        logger.error("[自动发布] 失败: %s", exc)
        raise
    finally:
        put_conn(conn)

    published_manifest = read_published_manifest(record)
    logger.info("[自动发布] 已发布 %s@%s hash=%s",
                record.dataset_id, record.version, record.manifest_hash)
    return _sync_published(record, published_manifest)


def auto_publish_all() -> dict:
    """依次发布所有登记的数据集，单个失败不影响其它。

    Returns:
        {dataset_id: auto_publish_dataset() 的返回值}
    """
    results = {}
    for spec in AUTO_PUBLISH_DATASETS:
        dataset_id = spec["dataset_id"]
        try:
            results[dataset_id] = auto_publish_dataset(**spec)
        except Exception as exc:
            # 单个数据集失败（质量不达标等）不应阻断另一个数据集的发布；
            # 失败原因在 auto_publish_job 里汇总成 failed 状态。
            logger.exception("[自动发布] %s 失败", dataset_id)
            results[dataset_id] = {"status": "failed", "reason": str(exc)}
    return results


def auto_publish_job():
    """调度器任务入口：执行自动发布，异常不外抛。

    调度器会把异常记为任务失败，但「数据未就绪」不应表现为失败，故此处统一
    捕获并返回说明；真正的发布失败（质量不达标等）记录为 error 日志。
    """
    results = auto_publish_all()
    failed = [
        f"{dataset_id}: {result.get('reason')}"
        for dataset_id, result in results.items()
        if result.get("status") == "failed"
    ]
    if failed:
        return f"failed: {'; '.join(failed)}"
    return "; ".join(
        f"{dataset_id}={result.get('status')}:{result.get('version') or result.get('reason') or ''}"
        for dataset_id, result in results.items()
    )

# 注：本模块只提供「如何发布」，不负责「何时发布」的注册。
# 每日 07:00 的调度注册统一在 stocks/tasks/scheduler.py 的
# register_schedules 中（与交易日历同步并列），
# 避免两处各自注册导致名称/时间漂移。
