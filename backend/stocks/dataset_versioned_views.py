"""Create immutable execution views for one published dataset release.

The source tables are append-only and backed by ReplacingMergeTree. A release
must not point at the rolling ``*_v`` views because those views change when new
rows arrive. This module records a ``_version`` cutoff for every source object
and creates deterministic ClickHouse views that filter to that cutoff.

This module is the compatibility path for ``versioned_view`` releases.
``versioned_base`` publishing freezes physical base tables through
``sourceCutoffs`` and does not call it to create ``qv_*`` views.

Views are intentionally created before the Manifest is published. ClickHouse
does not offer a transaction spanning multiple DDL statements, so a failed
publication may leave harmless orphan views. No Manifest can reference a view
that was not created successfully.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from typing import Dict, Iterable, Mapping, Optional, Tuple

from stocks.dataset_quality import _require_identifier

SAFE_LOGICAL_TABLE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
MAX_UINT64 = 18446744073709551615

# Logical object -> physical source objects. Derived rolling views must be
# rebuilt from their source tables; reading the rolling view inside a fixed
# view would make the supposedly fixed view change over time.
LOGICAL_SOURCE_TABLES = {
    "stock_daily": ("stock_daily",),
    "stock_daily_v": ("stock_daily",),
    "stock_daily_qfq_v": ("stock_daily", "fq_factor"),
    "stock_daily_hfq_v": ("stock_daily", "fq_factor"),
    "etf_daily": ("etf_daily",),
    "etf_daily_v": ("etf_daily",),
    "etf_daily_qfq_v": ("etf_daily", "etf_fq_factor"),
    "etf_daily_hfq_v": ("etf_daily", "etf_fq_factor"),
    "fq_factor": ("fq_factor",),
    "fq_factor_v": ("fq_factor",),
    "stock_info": ("stock_info",),
    "stock_info_v": ("stock_info",),
    "stock_data": ("stock_daily", "fq_factor", "sw_industry_stocks", "stock_fin"),
    "etf_info": ("etf_info",),
    "etf_info_v": ("etf_info",),
    "etf_fq_factor": ("etf_fq_factor",),
    "cn_trade_calendar": ("cn_trade_calendar",),
    "cn_trade_calendar_snapshots": ("cn_trade_calendar_snapshots",),
    "sw_index": ("sw_index",),
    "sw_index_v": ("sw_index",),
    "sw_industry_data": ("sw_industry_data",),
    "sw_industry_data_v": ("sw_industry_data",),
    "sw_industry_stocks": ("sw_industry_stocks",),
    "sw_industry_stocks_v": ("sw_industry_stocks",),
    "sw_congestion": ("sw_congestion",),
    "sw_congestion_v": ("sw_congestion",),
    "index_daily": ("index_daily",),
    "stock_index": ("stock_index",),
    "stock_index_v": ("stock_index",),
    "stock_fin": ("stock_fin",),
    "stock_fin_v": ("stock_fin",),
}

# QWeSDK's only auxiliary execution roles. A dataset may contain many more
# catalog objects, but only these roles are exposed as frozen execution tables.
ROLE_LOGICAL_TABLES = {
    "industryClassification": "sw_industry_data_v",
    "industryConstituents": "sw_industry_stocks_v",
    "industryIndex": "sw_index_v",
    # 行业拥挤度：等权换手率分位与成交额占比分位，按 (IndustryCode, date)。
    "industryCongestion": "sw_congestion_v",
    "marketIndexDaily": "index_daily",
    "indexConstituents": "stock_index_v",
    # 财务指标：按报告可见日 as-of 合并，不进行情面板。
    "financialMetrics": "stock_fin_v",
}

BUSINESS_VIEW_NAMES = {
    "stock_daily_v": "raw",
    "stock_daily_qfq_v": "qfq",
    "stock_daily_hfq_v": "hfq",
    "etf_daily_v": "raw",
    "etf_daily_qfq_v": "qfq",
    "etf_daily_hfq_v": "hfq",
    "sw_industry_data_v": "industry_classification",
    "sw_industry_stocks_v": "industry_constituents",
    "sw_index_v": "industry_index",
    "index_daily": "market_index_daily",
    "stock_index_v": "index_constituents",
    "stock_fin_v": "financial_metrics",
}

DAILY_LOGICAL_TABLES = ("stock_daily_v", "stock_daily_qfq_v", "stock_daily_hfq_v")
ETF_DAILY_LOGICAL_TABLES = ("etf_daily_v", "etf_daily_qfq_v", "etf_daily_hfq_v")


class FixedViewError(RuntimeError):
    """A deterministic release view could not be created or verified."""


@dataclass(frozen=True)
class FixedViewResult:
    source_cutoffs: Mapping[str, str]
    execution_mappings: Mapping[str, Mapping[str, str]]


def _normalized_sql(value: object) -> str:
    return re.sub(r"\s+", " ", str(value or "")).strip().rstrip(";")


def _explained_sql(conn, value: object) -> Tuple[Tuple[str, ...], ...]:
    """Return ClickHouse's parsed, canonical form of a SELECT statement."""
    sql = _normalized_sql(value)
    try:
        rows = conn.execute(f"EXPLAIN SYNTAX {sql}") or []
    except Exception as exc:
        raise FixedViewError("固定视图 SQL 无法通过 ClickHouse 语法解析") from exc
    return tuple(
        tuple(str(part) for part in row)
        if isinstance(row, (tuple, list))
        else (str(row),)
        for row in rows
    )


def _sql_definitions_equal(conn, actual: object, expected: object) -> bool:
    if _normalized_sql(actual) == _normalized_sql(expected):
        return True
    return _explained_sql(conn, actual) == _explained_sql(conn, expected)


def _logical_tables(
    tables: Optional[Mapping[str, str]],
    component_tables: Optional[Mapping[str, Iterable[str]]],
    backtest_daily_execution: bool,
) -> Tuple[str, ...]:
    if backtest_daily_execution:
        return tuple((tables or {}).values())
    return tuple(
        table
        for names in (component_tables or {}).values()
        for table in names
    )


def _source_tables(logical_tables: Iterable[str]) -> Tuple[str, ...]:
    sources = set()
    for logical_table in logical_tables:
        sources.update(LOGICAL_SOURCE_TABLES.get(logical_table, (logical_table,)))
    return tuple(sorted(sources))


def _has_version_column(conn, table: str) -> bool:
    rows = conn.execute(f"DESCRIBE TABLE default.{_require_identifier(table, 'table')}") or []
    return any(row and str(row[0]) == "_version" for row in rows)


def collect_source_cutoffs(conn, logical_tables: Iterable[str]) -> Dict[str, str]:
    """Read one immutable UInt64 cutoff for every versioned source object."""
    cutoffs: Dict[str, str] = {}
    for source in _source_tables(logical_tables):
        source = _require_identifier(source, "source table")
        if not _has_version_column(conn, source):
            continue
        rows = conn.execute(
            f"SELECT toString(max(_version)) FROM default.{source}"
        ) or []
        raw = rows[0][0] if rows and rows[0] else None
        value = "0" if raw is None else str(raw)
        if not value.isdigit() or int(value) > MAX_UINT64:
            raise FixedViewError(f"{source} 返回了非法 _version cutoff: {value!r}")
        cutoffs[source] = value
    return dict(sorted(cutoffs.items()))


def execution_source_cutoffs(
    conn,
    *,
    tables: Optional[Mapping[str, str]],
    component_tables: Optional[Mapping[str, Iterable[str]]],
    backtest_daily_execution: bool,
) -> Dict[str, str]:
    """Collect cutoffs for exactly the logical tables in a dataset release."""
    return collect_source_cutoffs(
        conn,
        _logical_tables(tables, component_tables, backtest_daily_execution),
    )


def _fixed_view_name(
    dataset_id: str,
    release_version: str,
    logical_table: str,
    sources: Iterable[str],
    cutoffs: Mapping[str, str],
) -> str:
    if not SAFE_LOGICAL_TABLE.fullmatch(logical_table):
        raise FixedViewError(f"非法逻辑表名: {logical_table!r}")
    payload = "\0".join([
        dataset_id,
        release_version,
        logical_table,
        *sources,
        *(f"{name}={cutoffs.get(name, '')}" for name in sources),
    ])
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:12]
    dataset = re.sub(r"[^A-Za-z0-9_]+", "_", dataset_id).strip("_")[:32]
    release = re.sub(r"[^A-Za-z0-9_]+", "_", release_version).strip("_")[:32]
    business_name = BUSINESS_VIEW_NAMES.get(logical_table)
    if business_name is None:
        business_name = re.sub(r"[^A-Za-z0-9_]+", "_", logical_table).strip("_")
        if business_name.endswith("_v"):
            business_name = business_name[:-2]
    business_name = business_name[:40]
    return f"qv_{dataset}_{release}_{business_name}_{digest}"


def _cutoff(cutoffs: Mapping[str, str], table: str) -> str:
    value = cutoffs.get(table)
    if value is None:
        raise FixedViewError(f"固定视图缺少源表 cutoff: {table}")
    return value


def _daily_select(logical_table: str, cutoffs: Mapping[str, str]) -> str:
    if logical_table == "stock_daily_v":
        return _raw_daily_select(
            "stock_daily", _cutoff(cutoffs, "stock_daily"),
            ("open", "close", "high", "low", "volume", "amount", "turnover"),
        )
    if logical_table == "etf_daily_v":
        return _raw_daily_select(
            "etf_daily", _cutoff(cutoffs, "etf_daily"),
            ("open", "close", "high", "low", "volume", "amount", "amplitude", "pct_change"),
        )
    if logical_table in {"stock_daily_qfq_v", "stock_daily_hfq_v"}:
        return _adjusted_select(
            logical_table, "stock_daily", "fq_factor", cutoffs,
            has_turnover=True,
        )
    if logical_table in {"etf_daily_qfq_v", "etf_daily_hfq_v"}:
        return _adjusted_select(
            logical_table, "etf_daily", "etf_fq_factor", cutoffs,
            has_turnover=False,
        )
    raise FixedViewError(f"没有日线固定视图定义: {logical_table}")


def base_adjustment_sources(
    tables: Optional[Mapping[str, str]],
) -> Dict[str, Dict[str, str]]:
    """Describe the price/factor sources for a base-table daily execution.

    The component table names are logical names (the rolling views), while the
    execution projection points at the physical base tables.  Inferring the
    sources from ``LOGICAL_SOURCE_TABLES`` keeps stock and ETF datasets on the
    same code path without hard-coding dataset ids.
    """
    if not isinstance(tables, Mapping) or set(tables) != set(("none", "qfq", "hfq")):
        raise FixedViewError("日线数据集必须声明 none/qfq/hfq 逻辑表")

    raw_sources = LOGICAL_SOURCE_TABLES.get(str(tables["none"]), (str(tables["none"]),))
    if len(raw_sources) != 1:
        raise FixedViewError("none 日线逻辑表必须对应唯一价格源")
    price_source = raw_sources[0]

    result: Dict[str, Dict[str, str]] = {"none": {"price": price_source}}
    for mode in ("qfq", "hfq"):
        logical = str(tables[mode])
        sources = LOGICAL_SOURCE_TABLES.get(logical, (logical,))
        if len(sources) != 2 or sources[0] != price_source:
            raise FixedViewError(f"{mode} 日线逻辑表必须对应价格源和唯一复权因子源")
        result[mode] = {"price": price_source, "factor": sources[1]}
    return result


def base_execution_mappings(
    *,
    tables: Optional[Mapping[str, str]],
    component_tables: Optional[Mapping[str, Iterable[str]]],
    backtest_daily_execution: bool,
) -> Dict[str, Dict[str, str]]:
    """Map execution roles to physical base tables, not release views."""
    logical_tables = _logical_tables(tables, component_tables, backtest_daily_execution)
    daily_mapping: Dict[str, str] = {}
    auxiliary_mapping: Dict[str, str] = {}

    if backtest_daily_execution:
        adjustment_sources = base_adjustment_sources(tables)
        for mode in ("none", "qfq", "hfq"):
            daily_mapping[mode] = adjustment_sources[mode]["price"]

    for role, logical in ROLE_LOGICAL_TABLES.items():
        if logical not in logical_tables:
            continue
        sources = LOGICAL_SOURCE_TABLES.get(logical, (logical,))
        if len(sources) != 1:
            raise FixedViewError(f"辅助角色 {role} 必须对应唯一基表")
        auxiliary_mapping[role] = sources[0]

    return {
        "daily": dict(sorted(daily_mapping.items())),
        "auxiliary": dict(sorted(auxiliary_mapping.items())),
    }


def component_source_cutoffs(
    component_tables: Optional[Mapping[str, Iterable[str]]],
    source_cutoffs: Mapping[str, str],
) -> Dict[str, Dict[str, str]]:
    """Return each component's cutoffs for its versioned physical sources.

    Catalog components intentionally include snapshot tables that have no
    ``_version`` column.  Those tables remain visible in ``components.tables``
    and ``structureCatalog`` but cannot contribute an execution cutoff.
    """
    result: Dict[str, Dict[str, str]] = {}
    for component, table_names in (component_tables or {}).items():
        logical = {str(table) for table in table_names}
        sources = {
            LOGICAL_SOURCE_TABLES.get(role_logical, (role_logical,))[0]
            for role, role_logical in ROLE_LOGICAL_TABLES.items()
            if role_logical in logical
        }
        component_cutoffs = {
            source: str(source_cutoffs[source])
            for source in sorted(sources)
            if source in source_cutoffs
        }
        result[str(component)] = component_cutoffs
    return dict(sorted(result.items()))


def execution_view_mappings(
    *,
    dataset_id: str,
    release_version: str,
    tables: Optional[Mapping[str, str]],
    component_tables: Optional[Mapping[str, Iterable[str]]],
    backtest_daily_execution: bool,
    source_cutoffs: Mapping[str, str],
) -> Dict[str, Dict[str, str]]:
    """Build deterministic view mappings without issuing ClickHouse DDL."""
    logical_tables = _logical_tables(tables, component_tables, backtest_daily_execution)
    daily_mapping: Dict[str, str] = {}
    auxiliary_mapping: Dict[str, str] = {}

    if backtest_daily_execution:
        for mode in ("none", "qfq", "hfq"):
            logical = (tables or {}).get(mode)
            if not logical:
                raise FixedViewError(f"日线数据集缺少 {mode} 逻辑表")
            sources = LOGICAL_SOURCE_TABLES.get(logical, (logical,))
            daily_mapping[mode] = _fixed_view_name(
                dataset_id, release_version, logical, sources, source_cutoffs,
            )

    for role, logical in ROLE_LOGICAL_TABLES.items():
        if logical not in logical_tables:
            continue
        sources = LOGICAL_SOURCE_TABLES.get(logical, (logical,))
        auxiliary_mapping[role] = _fixed_view_name(
            dataset_id, release_version, logical, sources, source_cutoffs,
        )

    return {
        "daily": dict(sorted(daily_mapping.items())),
        "auxiliary": dict(sorted(auxiliary_mapping.items())),
    }


def _raw_daily_select(table: str, cutoff: str, fields: Tuple[str, ...]) -> str:
    selected = ",\n        ".join(f"argMax({field}, _version) AS {field}" for field in fields)
    return (
        f"SELECT code, date,\n        {selected}\n"
        f"    FROM default.{table}\n"
        f"    WHERE _version <= {cutoff}\n"
        "    GROUP BY code, date"
    )


def _adjusted_select(
    logical_table: str,
    daily_table: str,
    factor_table: str,
    cutoffs: Mapping[str, str],
    *,
    has_turnover: bool,
) -> str:
    mode = "qfq" if "qfq" in logical_table else "hfq"
    operator = "/" if mode == "qfq" else "*"
    daily_fields = ["open", "close", "high", "low", "volume", "amount"]
    if has_turnover:
        daily_fields.append("turnover")
    daily_select = ",\n                ".join(
        f"argMax({field}, _version) AS {field}" for field in daily_fields
    )
    extra_output = ",\n    s.turnover" if has_turnover else ""
    return f"""SELECT
    s.code,
    s.date,
    s.open {operator} f.{mode} AS open,
    s.close {operator} f.{mode} AS close,
    f.{mode},
    lagInFrame(s.close, 1) OVER
    (
        PARTITION BY s.code
        ORDER BY s.date ASC
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS close_lag1,
    s.high {operator} f.{mode} AS high,
    s.low {operator} f.{mode} AS low,
    s.volume,
    s.amount{extra_output}
FROM (
        SELECT code, date,
                {daily_select}
        FROM default.{daily_table}
        WHERE _version <= {_cutoff(cutoffs, daily_table)}
        GROUP BY code, date
    ) AS s
ASOF INNER JOIN (
        SELECT code, date,
                argMax(qfq, _version) AS qfq,
                argMax(hfq, _version) AS hfq
        FROM default.{factor_table}
        WHERE _version <= {_cutoff(cutoffs, factor_table)}
        GROUP BY code, date
    ) AS f
ON s.code = f.code AND s.date >= f.date"""


def _auxiliary_select(logical_table: str, cutoffs: Mapping[str, str]) -> str:
    if logical_table == "sw_industry_data_v":
        return f"""SELECT
    industry_code,
    argMax(industry_name, _version) AS industry_name,
    argMax(parent_industry, _version) AS parent_industry,
    argMax(component_count, _version) AS component_count,
    argMax(static_pe, _version) AS static_pe,
    argMax(ttm_pe, _version) AS ttm_pe,
    argMax(pb_ratio, _version) AS pb_ratio,
    argMax(static_dividend_yield, _version) AS static_dividend_yield,
    argMax(timestamp, _version) AS timestamp
FROM default.sw_industry_data
WHERE _version <= {_cutoff(cutoffs, "sw_industry_data")}
GROUP BY industry_code"""
    if logical_table == "sw_industry_stocks_v":
        return f"""SELECT
    code,
    toString(argMax(market, _version)) AS market,
    argMax(stock_name, _version) AS stock_name,
    toString(argMax(sw_first_level, _version)) AS sw_first_level,
    toString(argMax(sw_second_level, _version)) AS sw_second_level,
    toString(argMax(sw_third_level, _version)) AS sw_third_level,
    max(update_time) AS update_time
FROM default.sw_industry_stocks
WHERE _version <= {_cutoff(cutoffs, "sw_industry_stocks")}
GROUP BY code"""
    if logical_table == "sw_index_v":
        return f"""SELECT
    IndustryCode,
    date,
    argMax(indexClose, _version) AS indexClose,
    argMax(volume, _version) AS volume,
    argMax(pctChange, _version) AS pctChange,
    argMax(turnoverRate, _version) AS turnoverRate,
    argMax(pe, _version) AS pe,
    argMax(pb, _version) AS pb,
    argMax(avgPrice, _version) AS avgPrice,
    argMax(amountRatio, _version) AS amountRatio,
    argMax(floatMv, _version) AS floatMv,
    argMax(avgFloatMv, _version) AS avgFloatMv,
    argMax(dividendYield, _version) AS dividendYield
FROM default.sw_index
WHERE _version <= {_cutoff(cutoffs, "sw_index")}
GROUP BY IndustryCode, date"""
    if logical_table == "index_daily":
        return f"""SELECT
    code,
    name,
    date,
    argMax(open, _version) AS open,
    argMax(high, _version) AS high,
    argMax(low, _version) AS low,
    argMax(close, _version) AS close,
    argMax(volume, _version) AS volume,
    toFloat64(0) AS amount
FROM default.index_daily
WHERE _version <= {_cutoff(cutoffs, "index_daily")}
GROUP BY code, name, date"""
    if logical_table == "stock_index_v":
        return f"""SELECT
    code,
    argMax(name, _version) AS name,
    index_code,
    argMax(index_name, _version) AS index_name
FROM default.stock_index
WHERE _version <= {_cutoff(cutoffs, "stock_index")}
GROUP BY code, index_code"""
    if logical_table == "stock_fin_v":
        # 财务表按 (code, date) 去重，保留每个报告期在截止时点可见的修订版本。
        # visible_date 是可见时点，随之冻结，as-of 合并才不会读到截止日之后的修订。
        return f"""SELECT
    code,
    date,
    argMax(CM_TOR, _version) AS CM_TOR,
    argMax(CM_OC, _version) AS CM_OC,
    argMax(CM_NP, _version) AS CM_NP,
    argMax(CM_NRNP, _version) AS CM_NRNP,
    argMax(CM_TSE_NA, _version) AS CM_TSE_NA,
    argMax(CM_GW, _version) AS CM_GW,
    argMax(CM_NOCF, _version) AS CM_NOCF,
    argMax(CM_BEPS, _version) AS CM_BEPS,
    argMax(CM_NAPS, _version) AS CM_NAPS,
    argMax(CM_CFPS, _version) AS CM_CFPS,
    argMax(CM_ROE, _version) AS CM_ROE,
    argMax(CM_ROA, _version) AS CM_ROA,
    argMax(CM_GM, _version) AS CM_GM,
    argMax(CM_NPM, _version) AS CM_NPM,
    argMax(CM_PER, _version) AS CM_PER,
    argMax(CM_ALR, _version) AS CM_ALR,
    argMax(CM_NPAS, _version) AS CM_NPAS,
    argMax(CM_OC_REVENUE, _version) AS CM_OC_REVENUE,
    argMax(raw_total_assets, _version) AS raw_total_assets,
    argMax(raw_total_liabilities, _version) AS raw_total_liabilities,
    argMax(raw_equity_total, _version) AS raw_equity_total,
    argMax(raw_equity_parent, _version) AS raw_equity_parent,
    argMax(total_shares, _version) AS total_shares,
    argMax(visible_date, _version) AS visible_date,
    argMax(pit_status, _version) AS pit_status
FROM default.stock_fin
WHERE _version <= {_cutoff(cutoffs, "stock_fin")}
GROUP BY code, date"""
    raise FixedViewError(f"没有辅助固定视图定义: {logical_table}")


def _ensure_fixed_view(conn, name: str, select_sql: str) -> None:
    name = _require_identifier(name, "fixed view")
    rows = conn.execute(
        "SELECT as_select FROM system.tables "
        "WHERE database = 'default' AND name = "
        f"'{name}' AND engine = 'View'"
    ) or []
    if rows:
        if not _sql_definitions_equal(conn, rows[0][0], select_sql):
            raise FixedViewError(f"固定视图 {name} 已存在但定义不一致")
        return
    try:
        conn.execute(f"CREATE VIEW default.{name} AS {select_sql}")
    except Exception:
        # A concurrent publisher may have won the CREATE VIEW race. Verify it
        # instead of turning the losing publisher into an inconsistent release.
        rows = conn.execute(
            "SELECT as_select FROM system.tables "
            "WHERE database = 'default' AND name = "
            f"'{name}' AND engine = 'View'"
        ) or []
        if not rows or not _sql_definitions_equal(conn, rows[0][0], select_sql):
            raise


def create_fixed_execution_views(
    conn,
    *,
    dataset_id: str,
    release_version: str,
    tables: Optional[Mapping[str, str]],
    component_tables: Optional[Mapping[str, Iterable[str]]],
    backtest_daily_execution: bool,
    source_cutoffs: Optional[Mapping[str, str]] = None,
) -> FixedViewResult:
    """Create all execution views and return cutoffs plus fixed mappings."""
    logical_tables = _logical_tables(tables, component_tables, backtest_daily_execution)
    cutoffs = (
        dict(source_cutoffs)
        if source_cutoffs is not None
        else collect_source_cutoffs(conn, logical_tables)
    )
    mappings = execution_view_mappings(
        dataset_id=dataset_id,
        release_version=release_version,
        tables=tables,
        component_tables=component_tables,
        backtest_daily_execution=backtest_daily_execution,
        source_cutoffs=cutoffs,
    )

    execution_roles = {
        role: logical
        for role, logical in ROLE_LOGICAL_TABLES.items()
        if logical in logical_tables
    }

    if backtest_daily_execution:
        for mode in ("none", "qfq", "hfq"):
            logical = (tables or {}).get(mode)
            name = mappings["daily"][mode]
            _ensure_fixed_view(conn, name, _daily_select(logical, cutoffs))

    for role, logical in execution_roles.items():
        name = mappings["auxiliary"][role]
        _ensure_fixed_view(conn, name, _auxiliary_select(logical, cutoffs))

    return FixedViewResult(
        source_cutoffs=cutoffs,
        execution_mappings=mappings,
    )
