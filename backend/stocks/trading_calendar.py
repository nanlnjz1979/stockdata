"""Build, publish, and read the mainland China trading-day calendar."""

import logging
import threading
import time
import uuid
from datetime import date, datetime, timedelta

logger = logging.getLogger(__name__)

CALENDAR_TABLE = "cn_trade_calendar"
SNAPSHOT_TABLE = "cn_trade_calendar_snapshots"
DEFAULT_START_DATE = date(1990, 12, 19)

# 支持的日历年份。DEFAULT_END_DATE 与 OFFICIAL_CLOSURES_CN_A 都由它派生，
# 避免「常量改了假日表没改」的漂移（_validate_official_closures 会校验）。
#
# 为什么不能自动延长：akshare 的 tool_trade_date_hist_sina 目前只到 2026-12-31，
# 交易所次年的休市安排通常在前一年年末公布。数据源没有的年份无法可靠推算——
# build_calendar_rows 对超出官方日历的日期只做「工作日投影」，那会把节假日
# 误判为交易日。因此必须显式提升此年份并补齐假日表。
SUPPORTED_CALENDAR_YEAR = 2026
DEFAULT_END_DATE = date(SUPPORTED_CALENDAR_YEAR, 12, 31)

# 距覆盖结束日不足此天数时视为临近到期，状态接口与命令会告警。
EXPIRY_WARNING_DAYS = 90

INSERT_BATCH_SIZE = 1000
CALENDAR_CACHE_TTL_SECONDS = 300
CALENDAR_ERROR_CACHE_TTL_SECONDS = 30

CALENDAR_DDL = (
    f"""CREATE TABLE IF NOT EXISTS {CALENDAR_TABLE} (
        snapshot_id String,
        market LowCardinality(String),
        date Date,
        is_open UInt8,
        reason LowCardinality(String),
        holiday_name String,
        source LowCardinality(String),
        synced_at DateTime64(3)
    ) ENGINE = MergeTree
    PARTITION BY toYYYYMM(date)
    ORDER BY (market, snapshot_id, date)""",
    f"""CREATE TABLE IF NOT EXISTS {SNAPSHOT_TABLE} (
        snapshot_id String,
        market LowCardinality(String),
        coverage_start Date,
        coverage_end Date,
        row_count UInt32,
        open_day_count UInt32,
        source String,
        published_at DateTime64(3)
    ) ENGINE = ReplacingMergeTree(published_at)
    ORDER BY (market, published_at, snapshot_id)""",
)

# Exchange holidays announced for 2026. Weekend dates are included for clarity;
# weekend closure is enforced independently of make-up workday announcements.
OFFICIAL_CLOSURES_CN_A = {
    date(2026, 1, 1): "元旦",
    date(2026, 1, 2): "元旦",
    date(2026, 2, 16): "春节",
    date(2026, 2, 17): "春节",
    date(2026, 2, 18): "春节",
    date(2026, 2, 19): "春节",
    date(2026, 2, 20): "春节",
    date(2026, 2, 23): "春节",
    date(2026, 4, 6): "清明节",
    date(2026, 5, 1): "劳动节",
    date(2026, 5, 4): "劳动节",
    date(2026, 5, 5): "劳动节",
    date(2026, 6, 19): "端午节",
    date(2026, 9, 25): "中秋节",
    date(2026, 10, 1): "国庆节",
    date(2026, 10, 2): "国庆节",
    date(2026, 10, 5): "国庆节",
    date(2026, 10, 6): "国庆节",
    date(2026, 10, 7): "国庆节",
}

_calendar_cache = {}
_calendar_cache_expiry = 0.0
_calendar_cache_errors = {}
_calendar_cache_lock = threading.Lock()


class CalendarSyncError(RuntimeError):
    """Raised when a calendar snapshot cannot be safely built or published."""


def _validate_official_closures():
    """确认官方假日表确实覆盖 SUPPORTED_CALENDAR_YEAR。

    防止只改了年份常量却忘记补假日表：那样投影会把次年节假日当成交易日，
    而且不会有任何报错。此校验在导入时执行一次，属编码错误，直接抛错暴露。
    """
    years = {day.year for day in OFFICIAL_CLOSURES_CN_A}
    if SUPPORTED_CALENDAR_YEAR not in years:
        raise CalendarSyncError(
            f"OFFICIAL_CLOSURES_CN_A 未覆盖 {SUPPORTED_CALENDAR_YEAR} 年；"
            "提升 SUPPORTED_CALENDAR_YEAR 时必须同步补齐该年休市安排"
        )


_validate_official_closures()


def calendar_expiry_info(today=None):
    """返回日历覆盖到期情况，供状态接口与命令提示。

    交易日历到期后不会报错，而是静默降级：is_trading_day 抛异常，调用方
    （如完整性检查）捕获后跳过，缺失数据检测会无声失效。因此必须主动暴露
    剩余天数，让运维在到期前补数据。
    """
    today = today or date.today()
    days_left = (DEFAULT_END_DATE - today).days
    if days_left < 0:
        state = "expired"
    elif days_left <= EXPIRY_WARNING_DAYS:
        state = "expiring_soon"
    else:
        state = "ok"
    return {
        "supported_year": SUPPORTED_CALENDAR_YEAR,
        "coverage_end": DEFAULT_END_DATE.isoformat(),
        "days_remaining": days_left,
        "state": state,
        "warning_days": EXPIRY_WARNING_DAYS,
        "message": _expiry_message(state, days_left),
    }


def _expiry_message(state, days_left):
    if state == "expired":
        return (f"交易日历已于 {DEFAULT_END_DATE} 到期，超出范围的日期判断会失败，"
                "依赖交易日历的检查将静默跳过；请提升 SUPPORTED_CALENDAR_YEAR "
                "并补齐该年休市安排后重新同步")
    if state == "expiring_soon":
        return (f"交易日历将在 {days_left} 天后（{DEFAULT_END_DATE}）到期，"
                "请提前补充次年休市安排并重新同步")
    return f"交易日历覆盖至 {DEFAULT_END_DATE}，剩余 {days_left} 天"


def calendar_error_message(error):
    lines = [line.strip() for line in str(error).splitlines() if line.strip()]
    return " ".join(lines[:2])[:240]


def _as_date(value):
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()[:10]
    for fmt in ("%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    raise CalendarSyncError(f"无法解析交易日日期: {value!r}")


def build_calendar_rows(open_dates, start_date, end_date, official_closures=None):
    """Build one record per calendar day using source dates and explicit rules."""
    start_date = _as_date(start_date)
    end_date = _as_date(end_date)
    open_dates = {_as_date(day) for day in open_dates}
    if not open_dates:
        raise CalendarSyncError("AkShare交易日数据为空，拒绝生成日历")
    if end_date < start_date:
        raise CalendarSyncError("日历结束日期早于开始日期")
    if end_date > DEFAULT_END_DATE:
        raise CalendarSyncError(f"当前交易日历只支持同步到{DEFAULT_END_DATE}，更远日期需补充官方日历")

    source_start = min(open_dates)
    source_end = max(open_dates)
    if start_date < source_start:
        raise CalendarSyncError(
            f"请求开始日期{start_date}早于AkShare覆盖起点{source_start}，不能推算历史开市日"
        )
    closures = {_as_date(day): name for day, name in (official_closures or {}).items()}
    rows = []
    current = start_date
    while current <= end_date:
        holiday_name = closures.get(current, "")
        within_source = source_start <= current <= source_end
        if current.weekday() >= 5:
            is_open, reason, source = 0, "weekend", "calendar_rule"
        elif holiday_name:
            is_open, reason, source = 0, "official_holiday", "official_override"
        elif within_source:
            is_open = int(current in open_dates)
            reason = "" if is_open else "exchange_closed"
            source = "akshare"
        else:
            is_open, reason, source = 1, "", "weekday_projection"
        rows.append({
            "date": current,
            "is_open": is_open,
            "reason": reason,
            "holiday_name": holiday_name,
            "source": source,
        })
        current += timedelta(days=1)
    return rows


def ensure_calendar_tables(conn):
    for statement in CALENDAR_DDL:
        conn.execute(statement)


def publish_calendar_snapshot(conn, rows, market="CN_A", source="akshare+official+projection"):
    if not rows:
        raise CalendarSyncError("交易日历为空，拒绝发布")
    dates = [_as_date(row["date"]) for row in rows]
    if len(set(dates)) != len(dates):
        raise CalendarSyncError("交易日历包含重复日期，拒绝发布")
    expected_start, expected_end = min(dates), max(dates)
    snapshot_id = uuid.uuid4().hex
    synced_at = datetime.now()
    insert_rows = [
        (
            snapshot_id,
            market,
            _as_date(row["date"]),
            int(row["is_open"]),
            row.get("reason", ""),
            row.get("holiday_name", ""),
            row.get("source", source),
            synced_at,
        )
        for row in rows
    ]
    insert_sql = (
        f"INSERT INTO {CALENDAR_TABLE} "
        "(snapshot_id, market, date, is_open, reason, holiday_name, source, synced_at) VALUES"
    )
    for offset in range(0, len(insert_rows), INSERT_BATCH_SIZE):
        conn.execute(insert_sql, insert_rows[offset:offset + INSERT_BATCH_SIZE])
    verified = conn.execute(
        f"SELECT count(), uniqExact(date), min(date), max(date) FROM {CALENDAR_TABLE} "
        "WHERE market = %(market)s AND snapshot_id = %(snapshot_id)s",
        {"market": market, "snapshot_id": snapshot_id},
    )
    if not verified or tuple(verified[0]) != (len(rows), len(set(dates)), expected_start, expected_end):
        raise CalendarSyncError(f"快照校验失败，未发布 snapshot_id={snapshot_id}: {verified!r}")

    conn.execute(
        f"INSERT INTO {SNAPSHOT_TABLE} "
        "(snapshot_id, market, coverage_start, coverage_end, row_count, open_day_count, source, published_at) VALUES",
        [(
            snapshot_id,
            market,
            expected_start,
            expected_end,
            len(rows),
            sum(int(row["is_open"]) for row in rows),
            source,
            synced_at,
        )],
    )
    _clear_calendar_cache()
    return snapshot_id


def fetch_akshare_open_dates():
    try:
        import akshare as ak

        frame = ak.tool_trade_date_hist_sina()
    except Exception as exc:
        raise CalendarSyncError(f"获取AkShare交易日历失败: {exc}") from exc
    if frame is None or frame.empty:
        raise CalendarSyncError("AkShare交易日数据为空，拒绝同步")
    return {_as_date(value) for value in frame.iloc[:, 0].tolist()}


def sync_trading_calendar(
    conn,
    start_date=DEFAULT_START_DATE,
    end_date=DEFAULT_END_DATE,
    market="CN_A",
    open_dates=None,
    official_closures=None,
):
    open_dates = fetch_akshare_open_dates() if open_dates is None else open_dates
    rows = build_calendar_rows(
        open_dates,
        start_date,
        end_date,
        OFFICIAL_CLOSURES_CN_A if official_closures is None and market == "CN_A" else official_closures,
    )
    ensure_calendar_tables(conn)
    return publish_calendar_snapshot(conn, rows, market=market)


def _clear_calendar_cache():
    global _calendar_cache, _calendar_cache_expiry, _calendar_cache_errors
    with _calendar_cache_lock:
        _calendar_cache = {}
        _calendar_cache_expiry = 0.0
        _calendar_cache_errors = {}


def _load_published_calendar(conn, market):
    rows = conn.execute(
        f"""SELECT date, is_open
        FROM {CALENDAR_TABLE}
        WHERE market = %(market)s
          AND snapshot_id = (
              SELECT argMax(snapshot_id, published_at)
              FROM {SNAPSHOT_TABLE}
              WHERE market = %(market)s
          )
        ORDER BY date""",
        {"market": market},
    )
    return {_as_date(day): bool(is_open) for day, is_open in rows}


def get_calendar_snapshot_info(conn, market="CN_A"):
    rows = conn.execute(
        f"""SELECT snapshot_id, coverage_start, coverage_end, row_count,
                   open_day_count, source, published_at
        FROM {SNAPSHOT_TABLE}
        WHERE market = %(market)s
        ORDER BY published_at DESC
        LIMIT 1""",
        {"market": market},
    )
    if not rows:
        return None
    snapshot_id, coverage_start, coverage_end, row_count, open_day_count, source, published_at = rows[0]

    def iso(value):
        return value.isoformat() if hasattr(value, "isoformat") else str(value)

    return {
        "snapshot_id": str(snapshot_id),
        "coverage_start": iso(coverage_start),
        "coverage_end": iso(coverage_end),
        "row_count": int(row_count),
        "open_day_count": int(open_day_count),
        "source": str(source),
        "published_at": iso(published_at),
        # 支持年份与到期提醒：快照覆盖可能短于代码支持的范围
        "expiry": calendar_expiry_info(),
    }


def serialize_calendar_task(task):
    if task is None:
        return None
    if task.stopped is None:
        state = "running" if task.started is not None else "queued"
    else:
        state = "success" if task.success else "failed"
    return {
        "id": str(task.id),
        "status": state,
        "started": task.started.isoformat() if task.started else None,
        "stopped": task.stopped.isoformat() if task.stopped else None,
        "result": str(task.result) if task.result is not None else None,
    }


def get_published_calendar(market="CN_A", force_refresh=False):
    global _calendar_cache, _calendar_cache_expiry, _calendar_cache_errors
    now = time.monotonic()
    with _calendar_cache_lock:
        if not force_refresh and now < _calendar_cache_expiry and market in _calendar_cache:
            return _calendar_cache[market].copy()
        cached_error = _calendar_cache_errors.get(market)
        if not force_refresh and cached_error and now < cached_error[1]:
            raise CalendarSyncError(cached_error[0])
    from db.db_pool import get_conn, put_conn

    try:
        conn = get_conn()
        try:
            loaded = _load_published_calendar(conn, market)
        finally:
            put_conn(conn)
    except Exception as exc:
        message = f"读取ClickHouse交易日历失败: {exc}"
        with _calendar_cache_lock:
            _calendar_cache_errors[market] = (
                message,
                now + CALENDAR_ERROR_CACHE_TTL_SECONDS,
            )
        raise CalendarSyncError(message) from exc
    if not loaded:
        message = f"ClickHouse中没有已发布的{market}交易日历"
        with _calendar_cache_lock:
            _calendar_cache_errors[market] = (
                message,
                now + CALENDAR_ERROR_CACHE_TTL_SECONDS,
            )
        raise CalendarSyncError(message)
    with _calendar_cache_lock:
        _calendar_cache_errors.pop(market, None)
        _calendar_cache[market] = loaded
        _calendar_cache_expiry = now + CALENDAR_CACHE_TTL_SECONDS
    return loaded.copy()


def is_trading_day(day, market="CN_A"):
    day = _as_date(day)
    calendar = get_published_calendar(market)
    if day not in calendar:
        raise CalendarSyncError(f"日期{day}超出交易日历覆盖范围")
    return calendar[day]
