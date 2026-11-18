"""财务数据可见时点（point-in-time）计算。

财务报告期不等于可见时点。历史回测必须知道「某一天当时能看到哪一期报告」，
否则用后期修订值做早期信号就是前视偏差。

本模块只做纯计算，不碰网络与数据库，便于单测。

新浪的两个日期字段都不可靠（实测）：
- ``publish_date`` 按财年循环错位，同一披露日被复用到相邻年份的同期报告期；
- ``update_time`` 错位更轻，但仍有 1~8 年的年份偏差。

因此可见日由两个候选取更早者：
1. 法定最后披露日（Q1 +30 天、Q2 +60 天、Q3 +30 天、Q4 +120 天）；
2. 年差修正后的 ``update_time`` 日期 —— 同一季度序列里取年份差最小的那一期。

取更早者保证保守：可见日永不晚于真实可见时点。
"""

from __future__ import annotations

from collections.abc import Collection
from datetime import date, datetime, timedelta
from typing import Mapping, Optional, Sequence

# 新浪批量导入历史数据的时间戳。该日期之前的记录 update_time 全部相同，
# 无法定位真实可见时点，只能标记为 unverifiable。
BATCH_IMPORT_TIMESTAMP = date(2020, 3, 13)

# 各季度的法定最后披露日（A 股披露时限）。是**固定日历日**，不是「期末 + N 天」：
# Q1 一季报 4 月 30 日前、Q2 中报 8 月 31 日前、Q3 三季报 10 月 31 日前、
# Q4 年报次年 4 月 30 日前。年末报告期的法定截止日落在次年 4 月 30 日。
_STATUTORY_DEADLINES = {
    1: (4, 30),
    2: (8, 31),
    3: (10, 31),
    4: (4, 30),
}

# 修正后滞后天数落在该区间内才认为 update_time 可信（实测正常期 14~165 天）。
_MIN_TRUSTED_LAG_DAYS = 14
_MAX_TRUSTED_LAG_DAYS = 200

PIT_STATUS_VERIFIED = "verified"
PIT_STATUS_APPROX = "approx"
PIT_STATUS_UNVERIFIABLE = "unverifiable"


def statutory_deadline(report_period: date) -> date:
    """返回该报告期的法定最后披露日。

    Q1 4 月 30 日前、Q2 8 月 31 日前、Q3 10 月 31 日前、年报次年 4 月 30 日前。
    非季末的报告期退化为报告期末本身。
    """
    if report_period.month not in (3, 6, 9, 12) or report_period.day not in (28, 29, 30, 31):
        return report_period
    quarter = (report_period.month - 1) // 3 + 1
    month, day = _STATUTORY_DEADLINES[quarter]
    year = report_period.year + 1 if quarter == 4 else report_period.year
    return date(year, month, day)


def _quarter_key(report_period: date) -> str:
    return f"{(report_period.month - 1) // 3 + 1:02d}"


def repair_year_offset(
    periods,
) -> dict[date, date]:
    """修正 ``update_time`` 的年份错位。

    实测新浪会把某期的 update_time 写到别的年份上（年份比报告期年份大 1~8 年）。
    真实披露年份由**报告期季度**唯一决定：

    - Q1/Q2/Q3 在报告当年披露（一季报 4 月、中报 8 月、三季报 10 月）；
    - Q4 年报在**次年** 4 月披露。

    因此修正方法固定：月份日期取自 ``update_time``，年份按季度规则取
    报告期年份（Q4 取 +1）。这样 2025Q3 的 update_time 即使被写成 2026-10-30，
    也会被还原成 2025-10-30。

    入参可以是 (报告期, update_time) 序列，也可以是 {季度: 序列} 字典；
    返回 报告期 -> 修正后的披露日。
    """
    by_quarter: dict[str, list[tuple[date, datetime]]] = {}
    if isinstance(periods, Mapping):
        for quarter, entries in periods.items():
            bucket = by_quarter.setdefault(str(quarter), [])
            for report_period, update_time in entries or []:
                if update_time is not None:
                    bucket.append((report_period, update_time))
    else:
        for report_period, update_time in periods:
            if update_time is None:
                continue
            by_quarter.setdefault(_quarter_key(report_period), []).append((report_period, update_time))

    repaired: dict[date, date] = {}
    for entries in by_quarter.values():
        for report_period, update_time in entries:
            quarter = (report_period.month - 1) // 3 + 1
            year = report_period.year + 1 if quarter == 4 else report_period.year
            try:
                rebuilt = update_time.replace(year=year)
            except ValueError:  # 2/29 之类
                rebuilt = update_time.replace(year=year, day=28)
            repaired[report_period] = rebuilt.date()
    return repaired


def compute_visible_date(
    report_period: date,
    candidates: Sequence[date],
) -> tuple[date, str]:
    """从候选披露日中取最早可行日，并给出质量分级。

    候选为空时回退法定窗口并标记 approx。候选早于报告期属非法输入，
    同样忽略。落在 2020-03-13 批量导入期的候选标记 unverifiable。
    """
    deadline = statutory_deadline(report_period)
    valid = [
        candidate
        for candidate in candidates
        if candidate is not None and candidate > report_period
    ]
    if not valid:
        return deadline, PIT_STATUS_APPROX

    earliest = min(valid)
    if earliest == BATCH_IMPORT_TIMESTAMP:
        return earliest, PIT_STATUS_UNVERIFIABLE

    lag = (earliest - report_period).days
    if not (_MIN_TRUSTED_LAG_DAYS <= lag <= _MAX_TRUSTED_LAG_DAYS):
        # 超出可信滞后区间：退回法定窗口（更保守）
        return min(deadline, earliest), PIT_STATUS_APPROX
    if earliest > deadline:
        # 落在法定披露截止日之后 —— 说明这家确实逾期披露（真实存在，如
        # 延后披露中报的次新股）。可见日本身可信，但它晚于法定窗口，
        # 消费方应知道这期数据是「迟到的」，不能当作正常节奏使用。
        return earliest, PIT_STATUS_VERIFIED
    return earliest, PIT_STATUS_VERIFIED


def visible_date_for(
    report_period: date,
    update_time: Optional[datetime],
    quarterly_series: Optional[Mapping[str, list[tuple[date, datetime]]]] = None,
) -> tuple[date, str]:
    """计算单个报告期的可见日。

    ``quarterly_series`` 传入同股票同季度的历史 (报告期, update_time) 序列以做
    年差修正；为空时只用 ``update_time`` 自身判定。
    """
    candidates: list[date] = []
    if update_time is not None:
        if update_time.date() == BATCH_IMPORT_TIMESTAMP:
            # 批量导入时间戳必须原样保留，不能按报告期年份重写；否则会丢失
            # unverifiable 标记，把它误当成一次正常披露。
            candidates.append(update_time.date())
        elif quarterly_series:
            quarter = _quarter_key(report_period)
            series = list(quarterly_series.get(quarter, []))
            series.append((report_period, update_time))
            repaired = repair_year_offset(series)
            if report_period in repaired:
                candidates.append(repaired[report_period])
            else:
                candidates.append(update_time.date())
        else:
            candidates.append(update_time.date())
    return compute_visible_date(report_period, candidates)


def next_trading_day(
    effective_date: date,
    trading_days: Optional[Collection[date]] = None,
) -> date:
    """返回严格晚于有效披露日的第一个交易日。

    披露更新通常发生在盘后；若直接用 update_time 的日期，最早会在当天收盘
    信号里看到尚未公开的数据。生产抓取传入 ClickHouse 已发布交易日历；
    日历不可用时退化为跳过周末，至少不会落到周末。
    """
    candidate = effective_date + timedelta(days=1)
    if trading_days:
        for _ in range(15):
            if candidate in trading_days:
                return candidate
            candidate += timedelta(days=1)
        # 交易日历从 1990-12-19 开始；更早的报告期不在覆盖范围内。
        # 退化到跳过周末，避免因为无历史日历而拒绝整只股票。
        candidate = effective_date + timedelta(days=1)
    while candidate.weekday() >= 5:
        candidate += timedelta(days=1)
    return candidate
