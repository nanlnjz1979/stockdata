"""单只股票的日线序列（申万拥挤度抽屉展开用）。

按股票代码返回近 N 个交易日的 OHLC、成交量与换手率序列，供前端画
K 线 + 换手率 + 成交量三联图。

**为什么单独一个接口**：``sw-constituents`` 契约返回的是「当日一个截面」
（收盘价 + 1/5/20 日涨跌幅），没有时间序列。要看 K 线必须再取一段序列，
而抽屉展开的是**一只**股票（点击哪只取哪只），所以按需单取比在成分股
列表里塞全量序列更省：100 只成分股 × 30 日全量传一次没有意义。

**复权口径**：用**前复权**（``stock_daily_qfq_v``）。两个理由：
1. 不复权价在除权日会出现假跳空，K 线图上看着像暴跌，实际不是那么回事；
2. 前复权的**最新一根等于真实报价**，与成分股列表里的「现价」完全一致——
   后复权的最新价是历史价 × 累计因子（莲花控股 9.07 → 45.34），与列表并排
   出现会让人以为数据错了。

成交量与换手率是**不复权**的原始值（复权不影响成交额与换手率本身）。

数据全部来自既有表，不新建表、不写库。
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from typing import Dict, List, Optional

logger = logging.getLogger(__name__)

CONTRACT_VERSION = "1.0.0"

# 默认回看窗口：30 个交易日约 42 个自然日。留出余量以覆盖停牌与假期，
# 再按交易日下标截取最后 N 条。
DEFAULT_DAYS = 30
MAX_DAYS = 250

# 自然日回看上限：days 个交易日约 1.5 倍自然日，留出停牌缓冲。
_CALENDAR_DAYS_PER_TRADING_DAY = 1.5


class StockDailySeriesError(RuntimeError):
    """日线序列查询的参数或读取错误。"""


class StockDailySeriesNotFound(StockDailySeriesError):
    """该股票在所选区间内没有行情。"""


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


def _normalize_code(code) -> str:
    """校验股票代码：6 位数字。"""
    text = str(code or "").strip()
    if not text:
        raise StockDailySeriesError("code 不能为空")
    if not text.isdigit():
        raise StockDailySeriesError("code 必须是数字股票代码")
    if len(text) != 6:
        raise StockDailySeriesError("code 必须是 6 位股票代码")
    return text


def _normalize_days(value) -> int:
    if value in (None, ""):
        return DEFAULT_DAYS
    try:
        days = int(value)
    except (TypeError, ValueError):
        raise StockDailySeriesError("days 必须是整数")
    if days < 1:
        raise StockDailySeriesError("days 必须大于 0")
    return min(days, MAX_DAYS)


def load_series(conn, code: str, end: Optional[date] = None, days: int = DEFAULT_DAYS) -> Dict:
    """读取单只股票近 N 个交易日的日线序列。

    返回 ``{"code", "name", "date", "adjust", "series": [...]}``，series 每项为
    ``{date, open, high, low, close, volume, amount, turnover}``，按日期升序。

    ``stock_daily_qfq_v`` 内部已按 (code, date) 用 FINAL + ASOF JOIN 选好最新
    因子，直接读视图即可，不必再按 ``_version`` 去重。
    """
    end = end or date.today()
    days = max(1, min(int(days), MAX_DAYS))
    start = end - timedelta(days=int(days * _CALENDAR_DAYS_PER_TRADING_DAY) + 15)

    rows = conn.execute(
        """
        SELECT toDate(date) AS day,
               open, high, low, close,
               volume, amount, turnover
        FROM stock_daily_qfq_v
        WHERE code = %(code)s
          AND date >= %(start)s AND date <= %(end)s
        ORDER BY day ASC
        """,
        {"code": code, "start": start.isoformat(), "end": end.isoformat()},
    )

    series: List[Dict] = []
    for day, open_, high, low, close, volume, amount, turnover in rows:
        if close is None or float(close) <= 0:
            # 没有有效收盘价的行不入序列：K 线画出来是断的，比缺一条更糟。
            continue
        series.append({
            "date": str(day)[:10],
            "open": round(float(open_ or 0.0), 4),
            "high": round(float(high or 0.0), 4),
            "low": round(float(low or 0.0), 4),
            "close": round(float(close), 4),
            "volume": int(volume or 0),
            "amount": round(float(amount or 0.0), 2),
            "turnover": round(float(turnover or 0.0), 6),
        })

    if not series:
        raise StockDailySeriesNotFound(f"股票 {code} 在所选日期前没有可用行情")

    # 只保留最后 N 个交易日：查询窗口按自然日估算，实际交易日可能多于 N
    # （停牌少时），这里按交易日下标截断才是「近 N 个交易日」。
    series = series[-days:]

    # stock_info_v 是普通视图（没有 _version 列），本身已按代码取最新一条，
    # 直接取 name 即可。
    name_rows = conn.execute(
        "SELECT name FROM stock_info_v WHERE code = %(code)s LIMIT 1",
        {"code": code},
    )
    name = ""
    if name_rows and name_rows[0] and name_rows[0][0]:
        name = str(name_rows[0][0])

    return {
        "contractVersion": CONTRACT_VERSION,
        "success": True,
        "market": "CN_A",
        "code": code,
        "name": name,
        "date": series[-1]["date"],
        "adjust": "qfq",
        "series": series,
    }
