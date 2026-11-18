"""数据集质量检查。

在生成 Manifest 前对 ClickHouse 数据集做一致性检查，结果写入
`qualityStatus` 与质量报告。检查项：

- 行数非零：每张 none/qfq/hfq 表都必须有数据
- 字段齐备：日线必须含 QWe 执行协议固定的字段投影
- 无未来数据泄漏：max(date) 不得超过 coverage.end
- 复权覆盖一致：qfq/hfq 的日期范围不得短于 none，且 raw 的每个
  ``(code, date)`` 键都必须在两个复权视图中存在；**确认停牌日除外**
  （只认 ``CONFIRMED_SOURCES``，弱证据 ``StockDailyGap`` 不算停牌）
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
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Dict, List, Mapping, Optional, Sequence, Set, Tuple

from stocks.ddl_introspection import SAFE_IDENTIFIER, DdlIntrospectionError

logger = logging.getLogger(__name__)

# QWe 执行协议固定的日线字段投影，Manifest 不得覆盖或收窄。
REQUIRED_DAILY_COLUMNS = ("code", "date", "open", "high", "low", "close", "volume")

PASSED = "passed"
WARNING = "warning"
FAILED = "failed"

SEVERITY_BLOCKING = "blocking"
SEVERITY_WARNING = "warning"

# 稳定视图会对全历史做 GROUP BY/ASOF JOIN，不能在其上执行无界聚合。质量检查
# 只探测声明区间的首尾窗口；复权键缺口也只检查最近一段可执行窗口。
_START_PROBE_DAYS = 31
_END_PROBE_DAYS = 31
_START_TOLERANCE_DAYS = 7
_RECENT_KEY_PROBE_DAYS = 31
# 复权键缺口先多取一些样本，再在 Python 里剔除确认停牌日；否则 SQL 的
# LIMIT 5 可能全被停牌日占满，把后面真实的缺口藏起来。
_ADJUSTMENT_KEY_SAMPLE_FETCH_LIMIT = 200
_ADJUSTMENT_KEY_SAMPLE_REPORT_LIMIT = 5

_OBJECT_REFERENCE_RE = re.compile(
    r"\b(?:FROM|JOIN)\s+("
    r"(?:`[^`]+`|\"[^\"]+\"|[A-Za-z_][A-Za-z0-9_]*)"
    r"(?:\.(?:`[^`]+`|\"[^\"]+\"|[A-Za-z_][A-Za-z0-9_]*))?"
    r")",
    re.IGNORECASE,
)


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


def _fetch_object_metadata(conn, database: str) -> Dict[str, Dict[str, object]]:
    """读取一次库内对象元数据，避免对每个视图重复查询 system.tables。"""
    rows = conn.execute(
        "SELECT name, engine, total_rows, create_table_query "
        "FROM system.tables WHERE database = %(database)s ORDER BY name",
        {"database": database},
    )
    metadata: Dict[str, Dict[str, object]] = {}
    for row in rows or []:
        if len(row) < 4:
            raise QualityCheckError("system.tables 返回了不完整的对象元数据")
        name = _require_identifier(str(row[0]), "object")
        metadata[name] = {
            "engine": str(row[1] or ""),
            "total_rows": None if row[2] is None else int(row[2]),
            "ddl": str(row[3] or ""),
        }
    return metadata


def _unquote_identifier(value: str) -> str:
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ('`', '"'):
        return value[1:-1]
    return value


_SQL_IDENTIFIER = r'(?:`[^`]+`|"[^"]+"|[A-Za-z_][A-Za-z0-9_]*)'
_CTE_DEFINITION_RE = re.compile(
    rf"(?:\bWITH\b|,)\s*({_SQL_IDENTIFIER})\s+"
    rf"(?:\([^)]*\)\s*)?(?:MATERIALIZED\s+)?AS\s*\(",
    re.IGNORECASE,
)


def _cte_names(ddl: str) -> set:
    """提取视图 DDL 中的 CTE 名称。

    ClickHouse 的 ``system.tables.create_table_query`` 保留原始 ``WITH``
    定义。CTE 是查询内的派生对象，不是物理表；递归计算 backing 行数时必须
    排除它们，同时仍要扫描 CTE 定义体中的真实表引用。
    """
    return {
        _unquote_identifier(match.group(1))
        for match in _CTE_DEFINITION_RE.finditer(ddl)
    }


def _view_dependencies(ddl: str, database: str) -> List[str]:
    """从视图 DDL 提取 backing 物理对象名；外库引用由调用方拒绝。"""
    dependencies: List[str] = []
    cte_names = _cte_names(ddl)
    for match in _OBJECT_REFERENCE_RE.finditer(ddl):
        reference = match.group(1)
        parts = [_unquote_identifier(part) for part in reference.split(".", 1)]
        if len(parts) == 2:
            referenced_database, name = parts
            if referenced_database != database:
                raise QualityCheckError(
                    f"视图引用跨库对象 {referenced_database}.{name}，无法建立本地行数上界"
                )
        else:
            name = parts[0]
        if name in cte_names:
            continue
        if name not in dependencies:
            dependencies.append(name)
    return dependencies


def _backing_row_scale(
    database: str,
    table: str,
    metadata: Mapping[str, Mapping[str, object]],
    cache: Dict[str, int],
    visiting: Optional[set] = None,
) -> int:
    """返回对象的保守物理行数上界，供 Manifest rowCounts 与超时估算使用。

    普通表的 ``total_rows`` 是物理行规模；稳定视图本身没有行数，递归取其
    backing 表中最大的物理规模。视图即使因 join 少行，这个值也不会低估读取量。
    """
    if table in cache:
        return cache[table]
    spec = metadata.get(table)
    if spec is None:
        raise QualityCheckError(f"{database}.{table} 不在 system.tables 中")

    visiting = set(visiting or ())
    if table in visiting:
        raise QualityCheckError(f"视图依赖存在循环: {database}.{table}")
    visiting.add(table)

    engine = str(spec.get("engine") or "")
    if "View" not in engine:
        scale = int(spec.get("total_rows") or 0)
    else:
        dependencies = _view_dependencies(str(spec.get("ddl") or ""), database)
        if not dependencies:
            raise QualityCheckError(f"无法从视图 DDL 解析 backing 表: {database}.{table}")
        scale = max(
            _backing_row_scale(database, dependency, metadata, cache, visiting)
            for dependency in dependencies
        )

    cache[table] = scale
    return scale


def _fetch_bounded_date_span(
    conn,
    database: str,
    table: str,
    *,
    window_start: date,
    window_end: date,
) -> Optional[tuple]:
    """读取窗口内的 min/max，绝不触发稳定视图的全历史聚合。"""
    rows = conn.execute(
        f"SELECT min(date), max(date) FROM {database}.{table} "
        f"WHERE date >= toDate('{window_start.isoformat()}') "
        f"AND date <= toDate('{window_end.isoformat()}')"
    )
    if not rows or rows[0][0] is None:
        return None
    return (rows[0][0], rows[0][1])


def _fetch_future_date(conn, database: str, table: str, coverage_end: date) -> Optional[date]:
    rows = conn.execute(
        f"SELECT date FROM {database}.{table} "
        f"WHERE date > toDate('{coverage_end.isoformat()}') LIMIT 1"
    )
    if not rows:
        return None
    return _as_date(rows[0][0])


def _fetch_date_probe_windows(
    conn,
    database: str,
    table: str,
    *,
    coverage_start: date,
    coverage_end: date,
) -> tuple:
    """一次扫描取得起始窗口、结束窗口和未来数据探测结果。

    稳定复权视图每次查询都会重新执行 join。把三个窗口合并成一个带条件聚合的
    查询，可避免同一视图在发布质量检查中被重复扫描。覆盖区间过短、首尾窗口
    重叠时仍退回三个独立查询，保证结果不因 bucket 归类而丢失。
    """
    _require_identifier(database, "database")
    _require_identifier(table, "table")
    start_window_end = coverage_start + timedelta(days=_START_PROBE_DAYS - 1)
    end_window_start = coverage_end - timedelta(days=_END_PROBE_DAYS - 1)

    if start_window_end >= end_window_start:
        return (
            _fetch_bounded_date_span(
                conn,
                database,
                table,
                window_start=coverage_start,
                window_end=start_window_end,
            ),
            _fetch_bounded_date_span(
                conn,
                database,
                table,
                window_start=end_window_start,
                window_end=coverage_end,
            ),
            _fetch_future_date(conn, database, table, coverage_end),
        )

    rows = conn.execute(
        f"""
        SELECT
            multiIf(
                date >= toDate('{coverage_start.isoformat()}')
                    AND date <= toDate('{start_window_end.isoformat()}'),
                'start',
                date >= toDate('{end_window_start.isoformat()}')
                    AND date <= toDate('{coverage_end.isoformat()}'),
                'end',
                date > toDate('{coverage_end.isoformat()}'),
                'future',
                'other'
            ) AS probe_bucket,
            min(date) AS min_date,
            max(date) AS max_date
        FROM {database}.{table}
        WHERE (
                date >= toDate('{coverage_start.isoformat()}')
                AND date <= toDate('{start_window_end.isoformat()}')
              )
           OR (
                date >= toDate('{end_window_start.isoformat()}')
                AND date <= toDate('{coverage_end.isoformat()}')
              )
           OR date > toDate('{coverage_end.isoformat()}')
        GROUP BY probe_bucket
        """
    ) or []

    buckets = {}
    for row in rows:
        if len(row) < 3:
            raise QualityCheckError(
                f"{database}.{table} 的日期探测返回了不完整结果"
            )
        buckets[str(row[0])] = (row[1], row[2])

    start_span = buckets.get("start")
    end_span = buckets.get("end")
    future_span = buckets.get("future")
    future_date = _as_date(future_span[0]) if future_span else None
    return start_span, end_span, future_date


def _fetch_columns(conn, database: str, table: str) -> List[str]:
    rows = conn.execute(f"DESCRIBE TABLE {database}.{table}")
    return [str(row[0]) for row in rows or []]


def load_confirmed_suspension_pairs(start: date, end: date) -> Set[Tuple[str, str]]:
    """读取发布窗口内的**确认停牌事实**，供「按交易日判缺口」时解释。

    判定集合只用 ``StockSuspension.CONFIRMED_SOURCES``（新浪实时观测 /
    东财停复牌公告 / 人工登记）。``StockDailyGap`` 是弱证据，只给巡检做
    「疑似停牌」解释，**绝不能**在这里当成停牌事实，否则真实的数据缺口会被
    静默放行。SQLite 不可用只是降级：记日志、返回空集合，不能让发布中断。
    """
    try:
        from stocks.models import StockSuspension

        return {
            (str(code), day.isoformat() if hasattr(day, "isoformat") else str(day)[:10])
            for code, day in (
                StockSuspension.objects
                .filter(
                    source__in=StockSuspension.CONFIRMED_SOURCES,
                    trade_date__gte=start,
                    trade_date__lte=end,
                )
                .values_list("code", "trade_date")
            )
        }
    except Exception as exc:  # noqa: BLE001
        # SimpleTestCase 会禁止任何 SQLite 查询；那是测试隔离噪音，不是业务故障。
        if exc.__class__.__name__ != "DatabaseOperationForbidden":
            logger.warning("[数据集质量] 读取确认停牌事实失败，停牌解释未生效: %s", exc)
        return set()


def _fetch_recent_missing_adjustment_key_samples(
    conn,
    database: str,
    raw_table: str,
    adjusted_table: str,
    start: date,
    end: date,
    *,
    excluded_pairs: Optional[Set[Tuple[str, str]]] = None,
) -> List[tuple]:
    """在最近一段日期内取缺失键样例，避免全历史 join 造成高内存占用。

    ``excluded_pairs`` 是窗口内的确认停牌日：全天停牌本就不该有成交/复权
    行，把它算成「缺数据」会让整批数据集发布被误阻断。
    """
    rows = conn.execute(
        "SELECT r.code, r.date "
        f"FROM (SELECT code, date FROM {database}.{raw_table} "
        f"WHERE date >= toDate('{start.isoformat()}') "
        f"AND date <= toDate('{end.isoformat()}')) AS r "
        f"LEFT ANTI JOIN (SELECT code, date FROM {database}.{adjusted_table} "
        f"WHERE date >= toDate('{start.isoformat()}') "
        f"AND date <= toDate('{end.isoformat()}')) AS a "
        "ON r.code = a.code AND r.date = a.date "
        "ORDER BY r.date DESC, r.code ASC "
        f"LIMIT {_ADJUSTMENT_KEY_SAMPLE_FETCH_LIMIT}"
    )
    samples: List[tuple] = []
    for row in rows or []:
        code = str(row[0])
        raw_day = row[1]
        parsed = _as_date(raw_day)
        key = (code, parsed.isoformat() if parsed else str(raw_day)[:10])
        if excluded_pairs and key in excluded_pairs:
            continue
        samples.append((code, raw_day))
        if len(samples) >= _ADJUSTMENT_KEY_SAMPLE_REPORT_LIMIT:
            break
    return samples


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
    suspension_pairs: Optional[Set[Tuple[str, str]]] = None,
) -> QualityReport:
    """对一组复权表做质量检查。

    Args:
        conn: ClickHouse 连接
        tables: 复权方式 -> 表名，如 {"none": "stock_daily", "qfq": ..., "hfq": ...}
        coverage_start / coverage_end: 该数据集声明的覆盖范围
        database: 库名，固定 default
        require_columns: 是否校验日线字段投影（非日线组件可关闭）
        suspension_pairs: 可选的确认停牌 ``(code, 'YYYY-MM-DD')`` 集合；默认
            从 SQLite 的 ``StockSuspension`` 按 ``CONFIRMED_SOURCES`` 自动载入。
            显式传入仅供离线测试注入，生产路径不要手传。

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

    try:
        metadata = _fetch_object_metadata(conn, database)
    except Exception as exc:
        raise QualityCheckError(f"无法读取 {database} 的对象元数据: {exc}") from exc
    row_scale_cache: Dict[str, int] = {}

    for mode, table in tables.items():
        _require_identifier(mode, "adjustment mode")
        _require_identifier(table, "table")

        try:
            count = _backing_row_scale(
                database, table, metadata, row_scale_cache,
            )
        except DdlIntrospectionError:
            raise
        except Exception as exc:
            raise QualityCheckError(f"无法读取 {database}.{table} 的物理行数上界: {exc}") from exc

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
            start_span, end_span, future_date = _fetch_date_probe_windows(
                conn,
                database,
                table,
                coverage_start=coverage_start,
                coverage_end=coverage_end,
            )
        except Exception as exc:
            raise QualityCheckError(f"无法探测 {database}.{table} 的日期覆盖: {exc}") from exc

        first = _as_date(start_span[0]) if start_span else None
        last = _as_date(end_span[1]) if end_span else None
        date_ranges[table] = {
            "start": first.isoformat() if first else "",
            "end": last.isoformat() if last else "",
        }

        if first is None:
            issues.append(QualityIssue(
                code="coverage_start_gap",
                severity=SEVERITY_BLOCKING,
                message=(
                    f"{table} 在 coverage.start({coverage_start}) 后 "
                    f"{_START_PROBE_DAYS} 天内没有数据"
                ),
                table=table,
            ))
        elif first > coverage_start + timedelta(days=_START_TOLERANCE_DAYS):
            issues.append(QualityIssue(
                code="coverage_start_gap",
                severity=SEVERITY_BLOCKING,
                message=(
                    f"{table} 最早数据 {first} 晚于 coverage.start({coverage_start}) "
                    f"超过 {_START_TOLERANCE_DAYS} 个自然日"
                ),
                table=table,
            ))

        # 未来数据泄漏：不得超过声明的覆盖结束日
        if future_date is not None:
            issues.append(QualityIssue(
                code="future_data",
                severity=SEVERITY_BLOCKING,
                message=(
                    f"{table} 含超出 coverage.end({coverage_end}) 的数据，"
                    f"至少存在 {future_date}"
                ),
                table=table,
            ))

        # 覆盖终点：声明覆盖到 coverage.end，就必须真有数据到那一天。只查「有没有
        # 超出 coverage.end 的数据」会放过另一种坏 Manifest——版本号发到 12-31，
        # 实际数据只到 10-20，下游按声明区间取数会拿到空区间。
        if last is None or last < coverage_end:
            issues.append(QualityIssue(
                code="coverage_end_gap",
                severity=SEVERITY_BLOCKING,
                message=f"{table} 最后 {_END_PROBE_DAYS} 天内没有数据覆盖到 coverage.end({coverage_end})",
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
    if base_end and ("qfq" in tables or "hfq" in tables):
        # 按交易日判定「复权键缺口」时，确认停牌日必须先被解释掉：全天停牌
        # 本就没有成交/复权行，把它算成缺数据会误阻断整批发布。只认
        # CONFIRMED_SOURCES，StockDailyGap 弱证据不参与。窗口用 base_end 推导，
        # 与下面真正的检查窗口完全一致。
        probe_end = _as_date(base_end) or coverage_end
        probe_start = probe_end - timedelta(days=_RECENT_KEY_PROBE_DAYS - 1)
        excluded_pairs = (
            set(suspension_pairs)
            if suspension_pairs is not None
            else load_confirmed_suspension_pairs(probe_start, probe_end)
        )
        if excluded_pairs:
            logger.info(
                "[数据集质量] 复权键检查窗口 %s~%s 已排除 %d 个确认停牌日",
                probe_start, probe_end, len(excluded_pairs),
            )
    else:
        excluded_pairs = set()
    if base_end:
        for mode in ("qfq", "hfq"):
            table = tables.get(mode)
            if not table:
                continue
            raw_table = tables.get("none")
            if raw_table:
                try:
                    sample_end = _as_date(base_end)
                    sample_start = sample_end - timedelta(days=_RECENT_KEY_PROBE_DAYS - 1)
                    samples = _fetch_recent_missing_adjustment_key_samples(
                        conn,
                        database,
                        raw_table,
                        table,
                        sample_start,
                        sample_end,
                        excluded_pairs=excluded_pairs,
                    )
                except Exception as exc:
                    raise QualityCheckError(
                        f"无法检查 {database}.{raw_table} 到 "
                        f"{database}.{table} 的复权键覆盖: {exc}"
                    ) from exc
                if samples:
                    formatted = ", ".join(
                        f"{code}@{_as_date(key_date) or key_date}"
                        for code, key_date in samples
                    )
                    issues.append(QualityIssue(
                        code="adjustment_key_coverage",
                        severity=SEVERITY_BLOCKING,
                        message=(
                            f"{mode} 视图 {table} 在最近 "
                            f"{_RECENT_KEY_PROBE_DAYS} 天缺少 raw {raw_table} "
                            f"的复权键；样例: {formatted}"
                        ),
                        table=table,
                    ))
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


def check_catalog_component_quality(
    conn,
    tables: Sequence[str],
    *,
    database: str = "default",
) -> QualityReport:
    """检查辅助组件中每张表的可访问性与非空性。

    辅助数据（维表、财务、行业、指数等）没有统一的 ``date`` 列，不能套用日线
    覆盖区间检查。这里只做不依赖业务字段的门禁；完整列与 DDL 由结构目录负责，
    时点限制由对象的语义元数据显式声明。
    """
    if not tables:
        raise QualityCheckError("未提供任何辅助数据表")
    _require_identifier(database, "database")

    issues: List[QualityIssue] = []
    row_counts: Dict[str, int] = {}
    try:
        metadata = _fetch_object_metadata(conn, database)
    except Exception as exc:
        raise QualityCheckError(f"无法读取 {database} 的对象元数据: {exc}") from exc
    row_scale_cache: Dict[str, int] = {}
    for table in tables:
        _require_identifier(table, "table")
        try:
            count = _backing_row_scale(
                database, table, metadata, row_scale_cache,
            )
        except Exception as exc:
            raise QualityCheckError(f"无法读取 {database}.{table} 的物理行数上界: {exc}") from exc
        row_counts[table] = count
        try:
            exists = bool(conn.execute(f"SELECT 1 FROM {database}.{table} LIMIT 1"))
        except Exception as exc:
            raise QualityCheckError(f"无法探测 {database}.{table} 是否有数据: {exc}") from exc
        if count == 0 or not exists:
            issues.append(QualityIssue(
                code="empty_table",
                severity=SEVERITY_BLOCKING,
                message=f"{table} 无数据，不能作为数据集发布",
                table=table,
            ))

    return QualityReport(
        status=_status_for(issues),
        issues=issues,
        row_counts=row_counts,
        date_ranges={},
    )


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
