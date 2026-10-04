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
from typing import Dict, Iterable, Mapping

from stocks.manifest_hash import ManifestError, canonical_json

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
