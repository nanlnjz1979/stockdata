"""原地写回式修复：直接修改 ClickHouse 里的坏数据。

⚠️ **破坏性写操作**。与「重下补数」（`stocks/integrity_repair.py`，走既有下载链路）
不同，本模块对 `stock_daily` 做 mutation，绕过「写 CSV → 合并 → 导入」的链路。
仅在明确需要（源已无数据、需清除明确坏行）时使用，且必须人工确认。

设计取舍：

- **只支持「删除明确越界（价格非正 / high<low）的行」**——这类行无歧义，删除比
  保留更安全。删除后应重新补数（用 `integrity_repair` 生成补数任务）。
- **不实现「按日历补空行」**：那等于编造数据，风险高于收益。
- **不做「去重」**：`stock_daily` 是 `ReplacingMergeTree`，引擎负责按 `(code,date)`
  合并去重；需要时用 `OPTIMIZE ... FINAL` 触发合并，那是维护操作而非数据修复。

用法：见 `stocks/management/commands/repair_integrity_inplace.py`（默认 dry-run，
必须 `--confirm` 才执行）。不提供 Web 接口——破坏性操作要求服务器 shell 权限。
"""

import logging
import re
from typing import Dict, Iterable, List

from stocks.utils import sql_in_list

logger = logging.getLogger(__name__)

_TABLE = 'stock_daily'
_CODE_RE = re.compile(r'^\d{6}(\.SI)?$')

# 明确越界、可安全删除的条件。
# 与 IntegrityScanTask 的 bad_open / bad_close 判定保持一致：巡检会报
# open/close 落在 [low, high] 之外的行，原地修复必须能删掉同类脏行，
# 否则「巡检报警 → 点修复」会出现「报了却删不掉」的死循环。
BAD_PRICE_CONDITION = (
    "(open <= 0 OR close <= 0 OR high <= 0 OR low <= 0 OR high < low "
    "OR open < low OR open > high OR close < low OR close > high)"
)


def _valid_codes(codes: Iterable[str]) -> List[str]:
    out = []
    for code in codes:
        code = (code or '').strip()
        if _CODE_RE.match(code):
            out.append(code)
    return out


def _in_clause(codes: List[str]) -> str:
    """构造安全的 IN 列表（校验规则见 stocks/utils/sql.py）。"""
    return sql_in_list(codes)


def plan_drop_bad_price(conn, codes: Iterable[str]) -> Dict[str, int]:
    """预览：统计每只股票有多少条越界价记录会被删除。"""
    valid = _valid_codes(codes)
    if not valid:
        return {}
    rows = conn.execute(
        f"""SELECT code, count() FROM {_TABLE} FINAL
            WHERE code IN ({_in_clause(valid)}) AND {BAD_PRICE_CONDITION}
            GROUP BY code"""
    )
    return {code: int(n) for code, n in (rows or [])}


def apply_drop_bad_price(conn, codes: Iterable[str]) -> int:
    """执行：删除越界价记录。返回受影响的股票数（mutation 异步，不返回行数）。

    用 mutations_sync=1 等待 mutation 完成，便于调用方拿到确定结果。
    """
    valid = _valid_codes(codes)
    if not valid:
        return 0
    conn.execute(
        f"ALTER TABLE {_TABLE} DELETE WHERE code IN ({_in_clause(valid)}) "
        f"AND {BAD_PRICE_CONDITION}",
        settings={'mutations_sync': 1},
    )
    return len(valid)


def optimize_partitions(conn, partitions: Iterable[str]) -> int:
    """对给定分区（'YYYYMM'）触发合并。用于删除后归并、或例行去重。"""
    count = 0
    for part in partitions:
        if not re.match(r'^\d{6}$', str(part)):
            continue
        conn.execute(f"OPTIMIZE TABLE {_TABLE} PARTITION '{part}' FINAL")
        count += 1
    return count


def plan_drop_future(conn, latest_open) -> int:
    """预览：超出最新交易日的数据行数（date > latest_open）。"""
    day = latest_open.isoformat() if hasattr(latest_open, 'isoformat') else str(latest_open)
    rows = conn.execute(
        f"SELECT count() FROM {_TABLE} WHERE date > toDate('{day}')"
    )
    return int(rows[0][0]) if rows else 0


def apply_drop_future(conn, latest_open) -> None:
    """删除超出最新交易日的未来数据（如采集到未收盘/日历外的行）。"""
    day = latest_open.isoformat() if hasattr(latest_open, 'isoformat') else str(latest_open)
    conn.execute(
        f"ALTER TABLE {_TABLE} DELETE WHERE date > toDate('{day}')",
        settings={'mutations_sync': 1},
    )
