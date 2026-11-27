"""申万行业成分股抽屉（请求时计算，不落库）。

输入行业层级与行业名，输出该行业当前成分股的当日、5 日、20 日涨跌幅
以及行业汇总。数据全部来自既有表：

- ``sw_industry_stocks_v``：当前行业归属（已按代码取最新版本）；
- ``stock_daily``：日线收盘价与成交额（按 ``_version`` 去重）。

**不新建表、不写库**。5 日 / 20 日涨跌幅按个股自身的交易日下标回看，
历史不足返回 ``None``，不拿缺失数据硬算成 0。停牌或当日无行情的
成分股不参与上涨 / 下跌家数统计，页面上显示 ``--``。
"""

from __future__ import annotations

import logging
import statistics
from datetime import date, datetime, timedelta
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

CONTRACT_VERSION = "1.0.0"

# 行业名是用户输入，限制长度避免构造异常大的 SQL 参数/日志。
MAX_INDUSTRY_LENGTH = 40

# 20 个交易日约 28 个自然日；为长期停牌后复牌的个股留出足够的
# 历史行，查询范围取 400 个自然日。只按 code 主键过滤，代价可控。
LOOKBACK_CALENDAR_DAYS = 400

# (标签, 下限, 上限, 含下限, 含上限)。边界只在一个桶中计数：
# 平盘 0% 归入「0 ~ 5%」，5% 归入「≥ 5%」。
DISTRIBUTION_BUCKETS = (
    ("≤ -9%", None, -9.0, False, True),
    ("-9% ~ -5%", -9.0, -5.0, False, True),
    ("-5% ~ 0", -5.0, 0.0, False, False),
    ("0 ~ 5%", 0.0, 5.0, True, False),
    ("≥ 5%", 5.0, None, True, False),
)


class SwConstituentsError(RuntimeError):
    """成分股查询的参数或计算错误。"""


class ConstituentsNotFound(SwConstituentsError):
    """行业不存在，或所选日期没有任何可用行情。"""


def _to_date(value) -> Optional[date]:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if value is None:
        return None
    text = str(value).strip()[:10]
    for fmt in ("%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def _normalize_inputs(level, industry) -> Tuple[str, str]:
    normalized_level = str(level or "").strip()
    if normalized_level not in ("1", "2"):
        raise SwConstituentsError("level 只能是 1 或 2")

    normalized_industry = str(industry or "").strip()
    if not normalized_industry:
        raise SwConstituentsError("industry 不能为空")
    if len(normalized_industry) > MAX_INDUSTRY_LENGTH:
        raise SwConstituentsError(f"industry 长度不能超过 {MAX_INDUSTRY_LENGTH}")
    return normalized_level, normalized_industry


def _load_members(conn, level: str, industry: str) -> Tuple[List[Tuple[str, str]], str]:
    """读取行业当前成分股，并返回所属一级行业名。

    使用 ``sw_industry_stocks_v`` 而不是基表：视图对每个代码取最新版本，
    避免 ReplacingMergeTree 合并延迟期间同一代码出现多行、重复计数。
    """
    column = "sw_first_level" if level == "1" else "sw_second_level"
    rows = conn.execute(
        f"""
        SELECT code, stock_name, sw_first_level
        FROM sw_industry_stocks_v
        WHERE {column} = %(industry)s
        ORDER BY code
        """,
        {"industry": industry},
    )
    members = [(str(code), str(name)) for code, name, _parent in rows if code]
    if not members:
        raise ConstituentsNotFound(f"没有找到申万{'一' if level == '1' else '二'}级行业「{industry}」")
    parent = "" if level == "1" else str(rows[0][2] or "")
    return members, parent


def _load_history(conn, codes: Sequence[str], end: date) -> Dict[str, List[Tuple[str, float, float]]]:
    """读取成分股最近一段日线，按代码分组、日期升序。"""
    if not codes:
        return {}
    # 代码来自数据库（纯数字字符串）；仍做一次字符过滤，避免把外部输入
    # 拼进 IN 列表。这里不用参数数组是因为存量 ClickHouse 驱动版本对
    # Array(String) 的绑定行为不一致。
    safe_codes = [str(code).replace("'", "") for code in codes]
    code_list = ",".join("'%s'" % code for code in safe_codes)
    start = end - timedelta(days=LOOKBACK_CALENDAR_DAYS)
    rows = conn.execute(
        f"""
        SELECT code,
               toDate(date) AS day,
               argMax(close, _version) AS close,
               argMax(amount, _version) AS amount
        FROM stock_daily
        WHERE code IN ({code_list})
          AND date >= %(start)s
          AND date <= %(end)s
        GROUP BY code, date
        ORDER BY code, day
        """,
        {"start": start.isoformat(), "end": end.isoformat()},
    )
    history: Dict[str, List[Tuple[str, float, float]]] = {}
    for code, day, close, amount in rows:
        if close is None or float(close) <= 0:
            continue
        history.setdefault(str(code), []).append((
            str(day)[:10],
            float(close),
            float(amount or 0.0),
        ))
    return history


def _percent_return(series: Sequence[Tuple[str, float, float]], window: int) -> Optional[float]:
    """按个股交易日下标回看 N 个交易日涨跌幅（百分数）。"""
    if window < 1 or len(series) <= window:
        return None
    base = series[-1 - window][1]
    last = series[-1][1]
    if base <= 0:
        return None
    return round((last / base - 1.0) * 100, 2)


def _distribution(values: Iterable[float]) -> List[Dict]:
    values = list(values)
    result = []
    for label, minimum, maximum, include_lower, include_upper in DISTRIBUTION_BUCKETS:
        count = 0
        for value in values:
            lower_ok = minimum is None or (
                value >= minimum if include_lower else value > minimum
            )
            upper_ok = maximum is None or (
                value <= maximum if include_upper else value < maximum
            )
            if lower_ok and upper_ok:
                count += 1
        result.append({
            "label": label,
            "min": minimum,
            "max": maximum,
            "count": count,
        })
    return result


def build_payload(
    conn,
    level: str = "1",
    industry: str = "",
    end: Optional[date] = None,
) -> Dict:
    """生成 ``sw-constituents`` v1 契约响应体。"""
    level, industry = _normalize_inputs(level, industry)
    end = _to_date(end) or date.today()

    members, parent = _load_members(conn, level, industry)
    try:
        history = _load_history(conn, [code for code, _name in members], end)
    except Exception as exc:
        raise SwConstituentsError("读取成分股行情失败") from exc

    latest_day = max(
        (series[-1][0] for series in history.values() if series),
        default=None,
    )
    if latest_day is None:
        raise ConstituentsNotFound(f"行业「{industry}」在所选日期前没有可用行情")

    stocks: List[Dict] = []
    quoted_pct: List[float] = []
    amount_total = 0.0
    up = down = flat = no_quote = 0

    for code, name in members:
        series = history.get(code, [])
        if not series or series[-1][0] != latest_day:
            no_quote += 1
            stocks.append({
                "code": code,
                "name": name,
                "close": None,
                "amount": None,
                "pct1d": None,
                "pct5d": None,
                "pct20d": None,
            })
            continue

        _day, close, amount = series[-1]
        amount_yi = round(amount / 100_000_000.0, 2)
        pct1d = _percent_return(series, 1)
        pct5d = _percent_return(series, 5)
        pct20d = _percent_return(series, 20)
        amount_total += amount
        if pct1d is None:
            # 有当日行情但历史不足一日，无法判定涨跌，不参与家数统计。
            no_quote += 1
        else:
            quoted_pct.append(pct1d)
            if pct1d > 0:
                up += 1
            elif pct1d < 0:
                down += 1
            else:
                flat += 1
        stocks.append({
            "code": code,
            "name": name,
            "close": round(close, 2),
            "amount": amount_yi,
            "pct1d": pct1d,
            "pct5d": pct5d,
            "pct20d": pct20d,
        })

    # 默认按当日涨跌幅从强到弱；无行情个股沉底，前端分组时更容易阅读。
    stocks.sort(key=lambda item: (
        item["pct1d"] is None,
        -(item["pct1d"] or 0.0),
        item["code"],
    ))

    summary = {
        "up": up,
        "down": down,
        "flat": flat,
        "noQuote": no_quote,
        "medianPct1d": round(statistics.median(quoted_pct), 2) if quoted_pct else None,
        "avgPct1d": round(statistics.fmean(quoted_pct), 2) if quoted_pct else None,
        "amount": round(amount_total / 100_000_000.0, 2),
        "distribution": _distribution(quoted_pct),
    }

    return {
        "contractVersion": CONTRACT_VERSION,
        "success": True,
        "market": "CN_A",
        "date": latest_day,
        "level": level,
        "industry": industry,
        "parent": parent,
        "constituentCount": len(members),
        "quotedCount": len(quoted_pct),
        "summary": summary,
        "stocks": stocks,
    }
