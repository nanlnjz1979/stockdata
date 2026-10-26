"""数据集质量检查。

在生成 Manifest 前对 ClickHouse 数据集做一致性检查，结果写入
`qualityStatus` 与质量报告。检查项：

- 行数非零：每张 none/qfq/hfq 表都必须有数据
- 字段齐备：日线必须含 QWe 执行协议固定的字段投影
- 无未来数据泄漏：max(date) 不得超过 coverage.end
- 复权覆盖一致：qfq/hfq 的日期范围不得短于 none
- 覆盖范围一致：各表的 min(date) 不得晚于 coverage.start

判定分三级（内部值）：

- ``passed``  全部通过
- ``warning`` 有可疑但不阻断的问题（如复权视图略短）
- ``failed``  有阻断性问题（空表、缺字段、未来数据）

**交付给 Helix 时必须映射**：``failed`` -> ``blocked``，因为 Helix 的
``normalizeQualityStatus`` 不接受 ``failed``（详见设计文档 3.3）。
``to_helix_quality_status()`` 负责该映射。
"""

import logging
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Dict, List, Mapping, Optional, Sequence

from stocks.ddl_introspection import SAFE_IDENTIFIER, DdlIntrospectionError

logger = logging.getLogger(__name__)

# QWe 执行协议固定的日线字段投影，Manifest 不得覆盖或收窄。
REQUIRED_DAILY_COLUMNS = ("code", "date", "open", "high", "low", "close", "volume")

PASSED = "passed"
WARNING = "warning"
FAILED = "failed"

SEVERITY_BLOCKING = "blocking"
SEVERITY_WARNING = "warning"


class QualityCheckError(RuntimeError):
    """质量检查无法执行（区别于「检查发现数据有问题」）。"""


@dataclass(frozen=True)
class QualityIssue:
    """单条质量问题。"""

    code: str
    severity: str
    message: str
    table: Optional[str] = None

    def as_dict(self) -> Dict[str, object]:
        payload: Dict[str, object] = {
            "code": self.code,
            "severity": self.severity,
            "message": self.message,
        }
        if self.table:
            payload["table"] = self.table
        return payload


@dataclass(frozen=True)
class QualityReport:
    """质量检查结果。"""

    status: str
    issues: List[QualityIssue] = field(default_factory=list)
    row_counts: Dict[str, int] = field(default_factory=dict)
    date_ranges: Dict[str, Dict[str, str]] = field(default_factory=dict)

    @property
    def blocking_issues(self) -> List[QualityIssue]:
        return [i for i in self.issues if i.severity == SEVERITY_BLOCKING]

    @property
    def warning_issues(self) -> List[QualityIssue]:
        return [i for i in self.issues if i.severity == SEVERITY_WARNING]

    def as_dict(self) -> Dict[str, object]:
        return {
            "status": self.status,
            "issues": [i.as_dict() for i in self.issues],
            "rowCounts": dict(self.row_counts),
            "dateRanges": {k: dict(v) for k, v in self.date_ranges.items()},
        }


def to_helix_quality_status(status: str) -> str:
    """把内部判定映射为 Helix 接受并存储的取值。

    Helix 的 normalizeQualityStatus 接受 passed/passed_with_warnings/blocked，
    ``failed`` 会被拒绝，故映射为 ``blocked``。
    """
    mapping = {PASSED: "passed", WARNING: "passed_with_warnings", FAILED: "blocked"}
    if status not in mapping:
        raise QualityCheckError(f"未知的质量状态: {status!r}")
    return mapping[status]


def _require_identifier(value: str, field_name: str) -> str:
    if not isinstance(value, str) or not SAFE_IDENTIFIER.match(value):
        raise QualityCheckError(f"{field_name} 不是合法的 ClickHouse 标识符: {value!r}")
    return value


def _fetch_row_count(conn, database: str, table: str) -> int:
    rows = conn.execute(f"SELECT count() FROM {database}.{table}")
    if not rows:
        return 0
    return int(rows[0][0] or 0)


def _fetch_date_range(conn, database: str, table: str) -> Optional[tuple]:
    rows = conn.execute(f"SELECT min(date), max(date) FROM {database}.{table}")
    if not rows or rows[0][0] is None:
        return None
    return (rows[0][0], rows[0][1])


def _fetch_columns(conn, database: str, table: str) -> List[str]:
    rows = conn.execute(f"DESCRIBE TABLE {database}.{table}")
    return [str(row[0]) for row in rows or []]


def _as_date(value) -> Optional[date]:
    if value is None:
        return None
    # datetime 是 date 的子类，必须先判：ClickHouse 的 DateTime 列（如
    # stock_daily.date）会返回 datetime，直接返回会在与 date 比较时抛
    # TypeError（can't compare datetime.datetime to datetime.date）。
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).split(" ")[0].split("T")[0]
    try:
        year, month, day = text.split("-")
        return date(int(year), int(month), int(day))
    except (ValueError, AttributeError):
        return None


def check_dataset_quality(
    conn,
    tables: Mapping[str, str],
    coverage_start: date,
    coverage_end: date,
    database: str = "default",
    *,
    require_columns: bool = True,
) -> QualityReport:
    """对一组复权表做质量检查。

    Args:
        conn: ClickHouse 连接
        tables: 复权方式 -> 表名，如 {"none": "stock_daily", "qfq": ..., "hfq": ...}
        coverage_start / coverage_end: 该数据集声明的覆盖范围
        database: 库名，固定 default
        require_columns: 是否校验日线字段投影（非日线组件可关闭）

    Returns:
        QualityReport

    Raises:
        QualityCheckError: 表名为空或非法、检查无法执行
    """
    if not tables:
        raise QualityCheckError("未提供任何表映射")
    if coverage_start > coverage_end:
        raise QualityCheckError("coverage_start 不能晚于 coverage_end")
    _require_identifier(database, "database")

    issues: List[QualityIssue] = []
    row_counts: Dict[str, int] = {}
    date_ranges: Dict[str, Dict[str, str]] = {}

    for mode, table in tables.items():
        _require_identifier(mode, "adjustment mode")
        _require_identifier(table, "table")

        try:
            count = _fetch_row_count(conn, database, table)
        except DdlIntrospectionError:
            raise
        except Exception as exc:
            raise QualityCheckError(f"无法统计 {database}.{table}: {exc}") from exc

        row_counts[table] = count
        if count == 0:
            issues.append(QualityIssue(
                code="empty_table",
                severity=SEVERITY_BLOCKING,
                message=f"{table} 无数据，不能作为数据集发布",
                table=table,
            ))
            continue

        try:
            span = _fetch_date_range(conn, database, table)
        except Exception as exc:
            raise QualityCheckError(f"无法读取 {database}.{table} 的日期范围: {exc}") from exc

        if span is None:
            issues.append(QualityIssue(
                code="empty_table",
                severity=SEVERITY_BLOCKING,
                message=f"{table} 的 date 全为空",
                table=table,
            ))
            continue

        first, last = _as_date(span[0]), _as_date(span[1])
        date_ranges[table] = {
            "start": first.isoformat() if first else "",
            "end": last.isoformat() if last else "",
        }

        # 未来数据泄漏：不得超过声明的覆盖结束日
        if last and last > coverage_end:
            issues.append(QualityIssue(
                code="future_data",
                severity=SEVERITY_BLOCKING,
                message=f"{table} 含超出 coverage.end({coverage_end}) 的数据，最晚 {last}",
                table=table,
            ))

        # 覆盖起点：不得晚于声明的起始日
        if first and first > coverage_start:
            issues.append(QualityIssue(
                code="coverage_start_gap",
                severity=SEVERITY_WARNING,
                message=f"{table} 最早数据 {first} 晚于 coverage.start({coverage_start})",
                table=table,
            ))

        # 覆盖终点：声明覆盖到 coverage.end，就必须真有数据到那一天。只查「有没有
        # 超出 coverage.end 的数据」会放过另一种坏 Manifest——版本号发到 12-31，
        # 实际数据只到 10-20，下游按声明区间取数会拿到空区间。
        if last and last < coverage_end:
            issues.append(QualityIssue(
                code="coverage_end_gap",
                severity=SEVERITY_BLOCKING,
                message=f"{table} 最晚数据 {last} 未覆盖到 coverage.end({coverage_end})",
                table=table,
            ))

        if require_columns:
            try:
                columns = _fetch_columns(conn, database, table)
            except Exception as exc:
                raise QualityCheckError(f"无法读取 {database}.{table} 的列: {exc}") from exc
            missing = [c for c in REQUIRED_DAILY_COLUMNS if c not in columns]
            if missing:
                issues.append(QualityIssue(
                    code="missing_columns",
                    severity=SEVERITY_BLOCKING,
                    message=f"{table} 缺少必需字段: {', '.join(missing)}",
                    table=table,
                ))

    # 复权视图的日期范围不得短于不复权基表
    base = date_ranges.get(tables.get("none", ""), {})
    base_end = base.get("end")
    base_start = base.get("start")
    if base_end:
        for mode in ("qfq", "hfq"):
            table = tables.get(mode)
            if not table:
                continue
            span = date_ranges.get(table)
            if not span or not span.get("end"):
                continue
            if span["end"] < base_end:
                issues.append(QualityIssue(
                    code="adjustment_coverage_short",
                    severity=SEVERITY_WARNING,
                    message=(f"{mode} 视图 {table} 最晚 {span['end']} 早于基表 {base_end}，"
                             "复权因子可能未覆盖最新交易日"),
                    table=table,
                ))
            if base_start and span.get("start") and span["start"] > base_start:
                issues.append(QualityIssue(
                    code="adjustment_coverage_short",
                    severity=SEVERITY_WARNING,
                    message=f"{mode} 视图 {table} 最早 {span['start']} 晚于基表 {base_start}",
                    table=table,
                ))

    status = _status_for(issues)
    return QualityReport(status=status, issues=issues,
                         row_counts=row_counts, date_ranges=date_ranges)


def _status_for(issues: Sequence[QualityIssue]) -> str:
    if any(i.severity == SEVERITY_BLOCKING for i in issues):
        return FAILED
    if issues:
        return WARNING
    return PASSED


def assert_publishable(report: QualityReport, allow_failed: bool = False) -> None:
    """发布前的最后一道闸。

    默认拦截 failed（坏数据不进链路）；``allow_failed=True`` 供人工强制发布，
    此时调用方应把原因写入审计。
    """
    if report.status == FAILED and not allow_failed:
        detail = "；".join(i.message for i in report.blocking_issues)
        raise QualityCheckError(f"数据集质量检查未通过，拒绝发布: {detail}")
