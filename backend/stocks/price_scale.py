"""Decide whether a downloaded daily bar is still on the unadjusted price scale.

判断新下载的日线是否仍落在未复权（历史存储）的价格尺度上：若相邻收盘价出现
>=AMPLIFY_LIMIT 倍的跳变，说明该批数据被复权/换了尺度，不能直接落库。
"""

from datetime import date, datetime


# 相邻收盘价之比超过该倍数（或低于其倒数）即判为「尺度跳变」。
# 取 3.0：正常日涨跌幅远小于此，而前/后复权因子错位通常造成数倍差异。
AMPLIFY_LIMIT = 3.0


def _as_date(value):
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value)[:10]
    return datetime.strptime(text, "%Y-%m-%d").date()


def frame_first_close(frame):
    """Return the earliest close, accepting either AkShare column layout.

    兼容「date/close」与「日期/收盘」两套列名；无有效收盘价（非正/NaN/缺失）时返回 None。
    """
    if frame is None or getattr(frame, "empty", True):
        return None
    date_column = "date" if "date" in frame.columns else "日期" if "日期" in frame.columns else None
    close_column = "close" if "close" in frame.columns else "收盘" if "收盘" in frame.columns else None
    if date_column is None or close_column is None:
        return None
    ordered = frame.sort_values(date_column)
    close = ordered.iloc[0][close_column]
    try:
        close = float(close)
    except (TypeError, ValueError):
        return None
    if close != close or close <= 0:  # NaN or non-positive
        return None
    return close


def is_amplified(close, previous_close, limit=AMPLIFY_LIMIT):
    """A 3x jump or drop means this bar is not on the same scale as the stored history.

    判据为比值 > limit 或 < 1/limit；任一价格为非正或无法解析时返回 False。
    """
    if previous_close is None or close is None:
        return False
    try:
        previous = float(previous_close)
        current = float(close)
    except (TypeError, ValueError):
        return False
    if previous <= 0 or current <= 0:
        return False
    ratio = current / previous
    return ratio > limit or ratio < (1.0 / limit)


def select_unadjusted_frame(primary, alternate, previous_close, limit=AMPLIFY_LIMIT):
    """Keep a download only when its first close still matches the stored scale.

    When the first source is amplified, the other source is used if it matches.
    Both amplified, or no usable alternate, means the batch must not be stored.

    返回可用的 DataFrame；两个来源都被判为跳变（或备用不可用）时返回 None，
    表示该批数据不得落库。
    """
    if primary is None or getattr(primary, "empty", True):
        return None
    if not is_amplified(frame_first_close(primary), previous_close, limit):
        return primary
    if not is_amplified(frame_first_close(alternate), previous_close, limit):
        return alternate
    return None


def repair_ranges(points, limit=AMPLIFY_LIMIT):
    """Return inclusive ranges whose prices jumped onto another scale and later came back.

    ``points`` is ``(code, date, close)`` sorted by code and date. The repaired
    span starts on the jump and ends on the last amplified day, before the drop.

    按 code 分组扫描：出现 >=limit 倍上跳即开启区间，回落到 <1/limit 时收尾；
    未回落的区间延伸到该股票最后一天。返回 [start, end] 闭区间列表。
    """
    ranges = []
    current_code = None
    previous_close = None
    previous_day = None
    span_start = None
    for code, day, close in points:
        day = _as_date(day)
        close = float(close)
        if code != current_code:
            if span_start is not None and previous_day is not None:
                ranges.append((current_code, span_start, previous_day))
            current_code = code
            previous_close = None
            previous_day = None
            span_start = None
        if previous_close is not None and previous_close > 0 and close > 0:
            ratio = close / previous_close
            if span_start is None and ratio > limit:
                span_start = day
            elif span_start is not None and ratio < (1.0 / limit):
                ranges.append((code, span_start, previous_day))
                span_start = None
        previous_close = close
        previous_day = day
    if span_start is not None and previous_day is not None:
        ranges.append((current_code, span_start, previous_day))
    return ranges


def repair_ranges_from_breaks(breaks, limit=AMPLIFY_LIMIT):
    """Pair jump-up and jump-down boundaries into ranges.

    Each break is ``(code, day, previous_day, close, previous_close)``.
    A jump down ends the range on ``previous_day``. A jump that never comes
    back is returned with ``end=None`` so the caller can extend it to the
    stock's latest stored date.

    end=None 表示该区间尚未回落，调用方应延伸到该股票最新入库日期。
    """
    ranges = []
    current_code = None
    span_start = None
    for code, day, previous_day, close, previous_close in breaks:
        day = _as_date(day)
        previous_day = _as_date(previous_day)
        if code != current_code:
            if span_start is not None:
                ranges.append((current_code, span_start, None))
            current_code = code
            span_start = None
        if previous_close is None or float(previous_close) <= 0 or float(close) <= 0:
            continue
        ratio = float(close) / float(previous_close)
        if span_start is None and ratio > limit:
            span_start = day
        elif span_start is not None and ratio < (1.0 / limit):
            ranges.append((code, span_start, previous_day))
            span_start = None
    if span_start is not None:
        ranges.append((current_code, span_start, None))
    return ranges
