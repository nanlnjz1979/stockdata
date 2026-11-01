"""ClickHouse DDL 内省与摘要计算。

契约要求「基表、视图定义变化必须生成新的 DDL hash」。本模块提供：

- fetch_create_statement: 取对象的 CREATE 语句
- normalize_ddl: 规范化，消除与结构无关的差异
- ddl_sha256: 单个对象的 DDL 摘要
- components_ddl_sha256: 一组对象（如 none/qfq/hfq 三张表）的组合摘要

规范化只处理「不改变语义的书写差异」：缩进、多余空白、结尾分号、注释。
**不**做大小写折叠或关键字重写——SHOW CREATE 的输出由 ClickHouse 确定性
生成，额外改写反而会引入分歧。引号内的内容（字符串字面量、标识符）逐字保留，
因为那里的空白和大小写是有意义的。

规范化后仍会被纳入摘要、因而会改变 DDL hash 的部分：列定义、引擎、排序键、
分区键、TTL、表级 SETTINGS。这些都属于结构定义，变化即应产生新 hash。
"""

import hashlib
import logging
import re
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from stocks.manifest_hash import canonical_json

logger = logging.getLogger(__name__)

# 与 Helix AdminDatasetService 的 SAFE_CLICKHOUSE_IDENTIFIER 保持一致，
# 防止表名被用于拼接 SQL。
SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")

DEFAULT_DATABASE = "default"


class DdlIntrospectionError(RuntimeError):
    """无法获取或解析对象定义。"""


def _require_identifier(value: str, field: str) -> str:
    if not isinstance(value, str) or not SAFE_IDENTIFIER.match(value):
        raise DdlIntrospectionError(f"{field} 不是合法的 ClickHouse 标识符: {value!r}")
    return value


def fetch_create_statement(conn, database: str, table: str) -> str:
    """返回对象的 CREATE 语句原文。

    SHOW CREATE TABLE 对表和视图都适用（视图会返回 CREATE VIEW）。
    """
    _require_identifier(database, "database")
    _require_identifier(table, "table")

    try:
        rows = conn.execute(f"SHOW CREATE TABLE {database}.{table}")
    except Exception as exc:  # clickhouse-driver 抛的异常类型不稳定
        raise DdlIntrospectionError(
            f"无法读取 {database}.{table} 的定义: {exc}"
        ) from exc

    if not rows or not rows[0] or not rows[0][0]:
        raise DdlIntrospectionError(f"{database}.{table} 的 CREATE 语句为空")
    return str(rows[0][0])


def _strip_line_comment(line: str) -> str:
    """移除行尾的 -- 注释，但不触碰引号内的 -- 。"""
    out = []
    quote = None
    index = 0
    while index < len(line):
        char = line[index]
        if quote:
            out.append(char)
            if char == "\\" and index + 1 < len(line):
                out.append(line[index + 1])
                index += 2
                continue
            if char == quote:
                quote = None
            index += 1
            continue
        if char in ("'", '"', "`"):
            quote = char
            out.append(char)
            index += 1
            continue
        if char == "-" and line[index:index + 2] == "--":
            break
        out.append(char)
        index += 1
    return "".join(out)


def normalize_ddl(ddl: str) -> str:
    """规范化 DDL：去注释、折叠引号外空白、统一分隔符、去结尾分号。

    引号（' " `）内的内容逐字保留，含反斜杠转义与反引号转义。
    """
    if not isinstance(ddl, str):
        raise DdlIntrospectionError("DDL 必须是字符串")

    text = "\n".join(_strip_line_comment(line) for line in ddl.splitlines())

    out = []
    quote = None
    index = 0
    pending_space = False
    while index < len(text):
        char = text[index]

        if quote:
            out.append(char)
            if char == "\\" and index + 1 < len(text):
                # 转义序列整体保留，避免把 \" 当成引号结束
                out.append(text[index + 1])
                index += 2
                continue
            if char == quote:
                quote = None
            index += 1
            continue

        if char in ("'", '"', "`"):
            if pending_space and out and out[-1] not in ",(":
                out.append(" ")
            pending_space = False
            quote = char
            out.append(char)
            index += 1
            continue

        if char.isspace():
            pending_space = True
            index += 1
            continue

        if char in ",()":
            # 分隔符两侧都不留空白，消除 "( a , b )" 与 "(a,b)" 的差异
            while out and out[-1] == " ":
                out.pop()
            out.append(char)
            pending_space = False
            index += 1
            continue

        if pending_space and out and out[-1] not in ",(":
            out.append(" ")
        pending_space = False
        out.append(char)
        index += 1

    normalized = "".join(out).strip()
    while normalized.endswith(";"):
        normalized = normalized[:-1].rstrip()
    return normalized


def _ddl_digest(payload: Mapping[str, object]) -> str:
    canonical = canonical_json(dict(payload))
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def ddl_sha256(conn, database: str, table: str) -> str:
    """单个对象的 DDL 摘要，格式 sha256:{64位十六进制}。"""
    normalized = normalize_ddl(fetch_create_statement(conn, database, table))
    if not normalized:
        raise DdlIntrospectionError(f"{database}.{table} 规范化后为空")
    return _ddl_digest({"database": database, "table": table, "ddl": normalized})


def components_ddl_sha256(conn, tables: Mapping[str, str],
                          database: str = DEFAULT_DATABASE) -> str:
    """一组对象的组合摘要，键为复权方式（none/qfq/hfq）。

    组合方式：把每个键映射到其规范化 DDL，再整体规范化 JSON 后取摘要。
    因此任一表的定义变化都会改变组合摘要，且键序不影响结果。
    """
    if not tables:
        raise DdlIntrospectionError("未提供任何表映射")

    resolved: Dict[str, str] = {}
    for mode, table in tables.items():
        _require_identifier(mode, "adjustment mode")
        _require_identifier(table, "table")
        normalized = normalize_ddl(fetch_create_statement(conn, database, table))
        if not normalized:
            raise DdlIntrospectionError(f"{database}.{table} 规范化后为空")
        resolved[mode] = normalized

    return _ddl_digest({"database": database, "components": resolved})


def fetch_database_objects(conn, database: str = DEFAULT_DATABASE) -> List[Dict[str, Any]]:
    """读取库内全部可见对象及引擎。

    结构目录必须覆盖整个库，而不是只覆盖当前数据集使用的三张表。查询结果按对象名
    排序，保证不同进程生成的 Manifest 逐字节稳定。
    """
    _require_identifier(database, "database")
    try:
        rows = conn.execute(
            "SELECT name, engine FROM system.tables "
            "WHERE database = %(database)s ORDER BY name",
            {"database": database},
        )
    except Exception as exc:
        raise DdlIntrospectionError(f"无法读取 {database} 的对象列表: {exc}") from exc

    objects = []
    for row in rows or []:
        if len(row) < 2:
            raise DdlIntrospectionError(f"{database} 的 system.tables 返回了不完整行")
        name = _require_identifier(str(row[0]), "object")
        objects.append({"name": name, "engine": str(row[1] or "")})
    return objects


def fetch_database_columns(conn, database: str = DEFAULT_DATABASE) -> Dict[str, List[Dict[str, Any]]]:
    """读取库内全部对象的列顺序、类型、默认值和注释。"""
    _require_identifier(database, "database")
    try:
        rows = conn.execute(
            "SELECT table, position, name, type, default_kind, default_expression, comment "
            "FROM system.columns WHERE database = %(database)s ORDER BY table, position",
            {"database": database},
        )
    except Exception as exc:
        raise DdlIntrospectionError(f"无法读取 {database} 的列结构: {exc}") from exc

    columns: Dict[str, List[Dict[str, Any]]] = {}
    for row in rows or []:
        if len(row) < 7:
            raise DdlIntrospectionError(f"{database} 的 system.columns 返回了不完整行")
        table = _require_identifier(str(row[0]), "object")
        columns.setdefault(table, []).append({
            "position": int(row[1]),
            "name": str(row[2]),
            "type": str(row[3]),
            "defaultKind": str(row[4] or ""),
            "defaultExpression": str(row[5] or ""),
            "comment": str(row[6] or ""),
        })
    return columns


def _object_type(name: str, engine: str) -> str:
    if engine == "View" or name.endswith("_v"):
        return "view"
    if "View" in engine:
        return "materialized_view"
    if engine == "Dictionary":
        return "dictionary"
    return "table"


def _semantic_metadata(name: str) -> Dict[str, Any]:
    """为已知对象声明用途与时点限制；未知对象明确标为 unclassified/unknown。"""
    daily_prefixes = ("stock_daily", "etf_daily", "index_daily")
    if name.startswith(daily_prefixes):
        return {"role": "daily_market_data", "pointInTimeSafe": True, "limitations": []}
    if name.startswith("stock_fin"):
        return {
            "role": "financial",
            # 报告期不等于可见时点，但表里带 visible_date（该期报告可用于交易
            # 信号的最早交易日），按它做 as-of 合并即可得到时点安全的财务因子。
            "pointInTimeSafe": True,
            "limitations": [
                "必须按 visible_date 做 as-of 合并，不能直接用报告期(date)对齐交易日",
                "pit_status=unverifiable 的记录可见日不可信（新浪批量导入期），仅供研究",
            ],
        }
    if name.startswith(("sw_index", "sw_industry_data", "sw_industry_stocks")):
        return {
            "role": "industry_reference",
            "pointInTimeSafe": False,
            "limitations": ["行业成分表可能是当前映射，不能视为历史成分快照"],
        }
    if name.startswith(("stock_index", "stock_info", "etf_info", "fq_factor", "etf_fq_factor")):
        return {
            "role": "security_reference",
            "pointInTimeSafe": False,
            "limitations": ["需按具体字段确认生效时间和历史版本"],
        }
    if name.startswith("cn_trade_calendar"):
        return {"role": "trading_calendar", "pointInTimeSafe": True, "limitations": []}
    if name == "stock_data":
        return {
            "role": "mixed_wide_table",
            "pointInTimeSafe": False,
            "limitations": ["价格、分类、估值和财务字段混合，时点语义未统一"],
        }
    if name.startswith("dataset_") or name.startswith("csv_archive"):
        return {"role": "dataset_control", "pointInTimeSafe": False, "limitations": []}
    return {
        "role": "unclassified",
        "pointInTimeSafe": False,
        "limitations": ["尚未声明字段级时点语义"],
    }


def _normalize_object_names(object_names: Optional[Iterable[str]]) -> Optional[Tuple[str, ...]]:
    if object_names is None:
        return None
    if isinstance(object_names, str):
        raise DdlIntrospectionError("object_names 必须是对象名集合，不能是字符串")
    try:
        requested = [_require_identifier(name, "object") for name in object_names]
    except TypeError as exc:
        raise DdlIntrospectionError("object_names 必须是可迭代的对象名集合") from exc
    if not requested:
        raise DdlIntrospectionError("object_names 不能为空")
    if len(requested) != len(set(requested)):
        raise DdlIntrospectionError("object_names 不能包含重复对象")
    return tuple(sorted(requested))


def collect_structure_catalog(
    conn,
    database: str = DEFAULT_DATABASE,
    *,
    object_names: Optional[Iterable[str]] = None,
) -> Dict[str, Any]:
    """收集数据集对象的完整、确定性结构目录。

    目录包含对象类型、引擎、按顺序排列的列、规范化 DDL、单对象 DDL hash 和时点
    语义。行数不属于结构身份，因此不进入 ``catalogHash``。传入
    ``object_names`` 时只收录该数据集拥有的对象；不传时保留全库内省能力供运维工具
    使用。
    """
    _require_identifier(database, "database")
    all_objects = fetch_database_objects(conn, database)
    requested = _normalize_object_names(object_names)
    if requested is None:
        objects = all_objects
    else:
        by_name = {item["name"]: item for item in all_objects}
        missing = [name for name in requested if name not in by_name]
        if missing:
            raise DdlIntrospectionError(
                f"{database} 缺少数据集声明的对象: {', '.join(missing)}"
            )
        objects = [by_name[name] for name in requested]

    columns_by_object = fetch_database_columns(conn, database)
    selected_names = {item["name"] for item in objects}
    catalog_objects = []
    for item in objects:
        name = item["name"]
        engine = item["engine"]
        normalized = normalize_ddl(fetch_create_statement(conn, database, name))
        if not normalized:
            raise DdlIntrospectionError(f"{database}.{name} 规范化后为空")
        semantics = _semantic_metadata(name)
        catalog_objects.append({
            "name": name,
            "objectType": _object_type(name, engine),
            "engine": engine,
            "columns": columns_by_object.get(name, []) if name in selected_names else [],
            "ddl": normalized,
            "ddlHash": _ddl_digest({
                "database": database,
                "table": name,
                "ddl": normalized,
            }),
            "semanticRole": semantics["role"],
            "pointInTimeSafe": semantics["pointInTimeSafe"],
            "limitations": semantics["limitations"],
        })

    catalog = {"database": database, "objects": catalog_objects}
    catalog["catalogHash"] = structure_catalog_sha256(catalog)
    return catalog


def structure_catalog_sha256(catalog: Mapping[str, Any]) -> str:
    """计算结构目录摘要；键顺序和空白不影响结果，对象顺序由生成器固定。"""
    if not isinstance(catalog, Mapping):
        raise DdlIntrospectionError("结构目录必须是对象")
    payload = dict(catalog)
    payload.pop("catalogHash", None)
    objects = payload.get("objects")
    if not isinstance(objects, list) or not objects:
        raise DdlIntrospectionError("结构目录 objects 不能为空")
    return _ddl_digest(payload)
