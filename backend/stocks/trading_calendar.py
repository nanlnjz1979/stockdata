"""Build, publish, and read the mainland China trading-day calendar."""

import logging
import threading
import time
import uuid
from bisect import bisect_right
from datetime import date, datetime, time as dtime, timedelta
from types import SimpleNamespace

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

CALENDAR_TABLE = "cn_trade_calendar"
SNAPSHOT_TABLE = "cn_trade_calendar_snapshots"
DEFAULT_START_DATE = date(1990, 12, 19)

# 股票日线计划更新时间，与 global_config/config.py 的 STOCK_Update(16:30) 对齐。
# 交易日此时间点前，当日数据尚未落库，基准日应回退到上一交易日。
DATA_UPDATE_TIME = dtime(16, 30)

# 日历覆盖边界由**数据源**决定，不再硬编码年份。
#
# 历史问题：原先用 SUPPORTED_CALENDAR_YEAR = 2026 常量限制边界，导致 akshare
# 一旦发布次年数据，代码仍拒绝同步（报「只支持到 2026-12-31」），必须改代码
# 才能解除。而 akshare 的 tool_trade_date_hist_sina 本身就是交易所公布的权威
# 日历（实测其休市安排与官方公告 100% 一致），无需人工维护年份。
#
# 现改为：边界 = max(数据源覆盖终点, 已公布休市安排的年份末)。
# - akshare 发布新年度数据后，覆盖范围自动扩展，无需改代码
# - 数据源未覆盖的年份仍拒绝投影（不猜），保持原有安全语义
# - OFFICIAL_CLOSURES_CN_A 降级为「节日名称补充」，不再是边界依据
EXPIRY_WARNING_DAYS = 90

INSERT_BATCH_SIZE = 1000
CALENDAR_CACHE_TTL_SECONDS = 300
CALENDAR_ERROR_CACHE_TTL_SECONDS = 30
AKSHARE_CALENDAR_TIMEOUT = (5, 20)
AKSHARE_CALENDAR_RETRY_TOTAL = 2
_akshare_calendar_request_lock = threading.Lock()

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
    ORDER BY (market, published_at, snapshot_id)
    SETTINGS min_age_to_force_merge_seconds = 60""",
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
# market -> 该快照中 source=weekday_projection 的日期集合。投影区只有工作日规则、
# 没有交易所公布的休市安排，属「不可判定」，与「超出覆盖范围」同等对待。
_calendar_projection_cache = {}
_calendar_cache_expiry = 0.0
_calendar_cache_errors = {}
_calendar_cache_lock = threading.Lock()


class CalendarSyncError(RuntimeError):
    """Raised when a calendar snapshot cannot be safely built or published."""


class CalendarArgumentError(ValueError):
    """请求参数非法（市场不支持、日期格式错误、区间逆序、超出 366 日、snapshotId 格式错误）。"""


class CalendarOutOfCoverage(RuntimeError):
    """请求区间超出已发布快照覆盖范围；上游映射为 422。"""


class CalendarSnapshotChanged(RuntimeError):
    """请求的 snapshotId 与最新已发布快照不一致；上游映射为 409。"""


def supported_calendar_end(source_end=None):
    """日历可同步的最晚日期。

    取「已公布休市安排的年份末」与「数据源覆盖终点」的较大者：

    - 只有数据源时，边界即数据源终点（akshare 未发布的年份不猜）
    - 有更新年份的休市安排时，边界随之扩展（即便数据源尚未跟上）

    这样 akshare 发布次年数据后无需修改代码即可同步，同时保留「不推算数据源
    未覆盖日期」的安全语义。
    """
    from_closures = None
    if OFFICIAL_CLOSURES_CN_A:
        from_closures = date(max(day.year for day in OFFICIAL_CLOSURES_CN_A), 12, 31)
    candidates = [d for d in (from_closures, source_end) if d is not None]
    if not candidates:
        raise CalendarSyncError("无法确定日历覆盖边界：既无数据源也无休市安排")
    return max(candidates)


def official_closure_years():
    """已公布休市安排覆盖的年份，供状态展示。"""
    return sorted({day.year for day in OFFICIAL_CLOSURES_CN_A})


def calendar_expiry_info(today=None, coverage_end=None):
    """返回日历覆盖到期情况，供状态接口与命令提示。

    交易日历到期后不会报错，而是静默降级：is_trading_day 抛异常，调用方
    （如完整性检查）捕获后跳过，缺失数据检测会无声失效。因此必须主动暴露
    剩余天数，让运维在到期前补数据。

    Args:
        today: 参照日期，默认今天（测试可注入）
        coverage_end: 实际覆盖终点。不传时用当前可用边界（数据源+休市安排）。
            状态接口应传入**已发布快照**的 coverage_end，那才是真正的可用范围。
    """
    today = today or date.today()
    if coverage_end is None:
        try:
            coverage_end = supported_calendar_end()
        except CalendarSyncError:
            coverage_end = None

    if coverage_end is None:
        return {
            "supported_year": None,
            "coverage_end": None,
            "days_remaining": None,
            "state": "unknown",
            "warning_days": EXPIRY_WARNING_DAYS,
            "message": "无法确定交易日历覆盖边界",
            "closure_years": official_closure_years(),
        }

    days_left = (coverage_end - today).days
    if days_left < 0:
        state = "expired"
    elif days_left <= EXPIRY_WARNING_DAYS:
        state = "expiring_soon"
    else:
        state = "ok"
    return {
        "supported_year": coverage_end.year,
        "coverage_end": coverage_end.isoformat(),
        "days_remaining": days_left,
        "state": state,
        "warning_days": EXPIRY_WARNING_DAYS,
        "message": _expiry_message(state, days_left, coverage_end),
        "closure_years": official_closure_years(),
    }


def _expiry_message(state, days_left, coverage_end):
    if state == "expired":
        return (f"交易日历已于 {coverage_end} 到期，超出范围的日期判断会失败，"
                "依赖交易日历的检查将静默跳过；请更新数据源并重新同步")
    if state == "expiring_soon":
        return (f"交易日历将在 {days_left} 天后（{coverage_end}）到期，"
                "请确认数据源已覆盖次年，并及时重新同步")
    return f"交易日历覆盖至 {coverage_end}，剩余 {days_left} 天"


def calendar_error_message(error):
    """把异常压成单行短消息，供状态接口展示（取前两行、最多 240 字符）。"""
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

    source_start = min(open_dates)
    source_end = max(open_dates)

    # 边界由数据源与已公布休市安排推导，不再依赖硬编码年份。
    # 超出边界的日期会落到 weekday_projection（把节假日当交易日），故必须拒绝。
    boundary = supported_calendar_end(source_end)
    if end_date > boundary:
        raise CalendarSyncError(
            f"请求结束日期{end_date}超出可用日历边界{boundary}"
            "（数据源与已公布休市安排均未覆盖），不能对未公布日期做工作日投影"
        )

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
    # 当前表只保留最新快照：每次同步整份重写，历史快照只在 SNAPSHOT_TABLE 留元数据。
    # 不清理的话每天多一份全量（实测同一日期已重复 13 次），既占空间，也让忘了带
    # snapshot_id 的查询看到重复行。
    conn.execute(
        f"ALTER TABLE {CALENDAR_TABLE} DELETE "
        "WHERE market = %(market)s AND snapshot_id != %(snapshot_id)s",
        {"market": market, "snapshot_id": snapshot_id},
    )
    _clear_calendar_cache()
    return snapshot_id


def fetch_akshare_open_dates():
    """读取 AkShare 的新浪交易日历，并为其底层请求提供有限重试。

    AkShare 当前版本的新浪实现没有暴露 timeout，也没有重试配置，直接使用
    ``requests.get``。这里仅在本次调用期间替换该函数所见的 requests 模块，
    不改 AkShare 的解析逻辑、不引入备用日期源，也不把网络失败伪装成成功。
    """
    try:
        import akshare as ak

        func = ak.tool_trade_date_hist_sina
        requests_globals = getattr(func, "__globals__", {}).get("requests")
        if requests_globals is None or not hasattr(requests_globals, "get"):
            frame = func()
        else:
            retry = Retry(
                total=AKSHARE_CALENDAR_RETRY_TOTAL,
                connect=AKSHARE_CALENDAR_RETRY_TOTAL,
                read=AKSHARE_CALENDAR_RETRY_TOTAL,
                status=AKSHARE_CALENDAR_RETRY_TOTAL,
                backoff_factor=0.5,
                status_forcelist=(429, 500, 502, 503, 504),
                allowed_methods=frozenset({"GET"}),
                raise_on_status=True,
            )
            with _akshare_calendar_request_lock:
                session = requests.Session()
                session.mount("https://", HTTPAdapter(max_retries=retry))
                session.mount("http://", HTTPAdapter(max_retries=retry))
                original_requests = func.__globals__["requests"]
                func.__globals__["requests"] = SimpleNamespace(
                    get=lambda *args, **kwargs: session.get(
                        *args, timeout=AKSHARE_CALENDAR_TIMEOUT, **kwargs
                    )
                )
                try:
                    frame = func()
                finally:
                    func.__globals__["requests"] = original_requests
                    session.close()
    except Exception as exc:
        raise CalendarSyncError(
            "获取AkShare新浪交易日历失败（超时%s秒，最多重试%s次）: %s"
            % (AKSHARE_CALENDAR_TIMEOUT[1], AKSHARE_CALENDAR_RETRY_TOTAL, exc)
        ) from exc
    if frame is None or frame.empty:
        raise CalendarSyncError("AkShare交易日数据为空，拒绝同步")
    return {_as_date(value) for value in frame.iloc[:, 0].tolist()}


def sync_trading_calendar(
    conn,
    start_date=DEFAULT_START_DATE,
    end_date=None,
    market="CN_A",
    open_dates=None,
    official_closures=None,
):
    """同步并发布交易日历快照。

    end_date 缺省时取当前可用边界（数据源覆盖终点与已公布休市安排的较大者），
    因此数据源更新后无需改代码即可同步到新年度。
    """
    open_dates = fetch_akshare_open_dates() if open_dates is None else open_dates
    if end_date is None:
        end_date = supported_calendar_end(max(open_dates) if open_dates else None)
    rows = build_calendar_rows(
        open_dates,
        start_date,
        end_date,
        OFFICIAL_CLOSURES_CN_A if official_closures is None and market == "CN_A" else official_closures,
    )
    ensure_calendar_tables(conn)
    return publish_calendar_snapshot(conn, rows, market=market)


def _clear_calendar_cache():
    global _calendar_cache, _calendar_cache_expiry, _calendar_cache_errors, _calendar_projection_cache
    with _calendar_cache_lock:
        _calendar_cache = {}
        _calendar_cache_expiry = 0.0
        _calendar_cache_errors = {}
        _calendar_projection_cache = {}


def _load_published_calendar(conn, market):
    """读取最新快照，返回 (日期→是否开市, 投影区日期集合)。

    投影区 = source 为 weekday_projection 的日期：数据源未覆盖、仅按工作日推算，
    需与「数据源覆盖的开市日」区分开，供 is_trading_day 判定为不可知。
    """
    rows = conn.execute(
        f"""SELECT date, is_open, source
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
    calendar = {}
    projected = set()
    for day, is_open, source in rows:
        current = _as_date(day)
        calendar[current] = bool(is_open)
        if str(source) == "weekday_projection":
            projected.add(current)
    return calendar, projected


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
        # 到期提醒以**已发布快照**的 coverage_end 为准——那才是当前实际可用的
        # 范围；代码支持的边界可能更远（如数据源已更新但尚未重新同步）。
        "expiry": calendar_expiry_info(coverage_end=_as_date(coverage_end)),
    }


def serialize_calendar_task(task):
    """把 TaskRun 序列化为前端所需的字典；task 为空返回 None。"""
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
            loaded, projected = _load_published_calendar(conn, market)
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
        _calendar_projection_cache[market] = projected
        _calendar_cache_expiry = now + CALENDAR_CACHE_TTL_SECONDS
    return loaded.copy()


def is_trading_day(day, market="CN_A"):
    """判断某日是否为交易日。

    日期超出已发布日历覆盖范围时抛 CalendarSyncError（而非返回 False），
    以免把「无法判断」误当成「非交易日」。

    投影区（source=weekday_projection，即数据源尚未覆盖、仅按工作日推算的日期）
    同样按「不可判定」处理：这些日期没有交易所公布的休市安排，若当成开市日会把
    未公布休市的未来日期误判为交易日，故一并抛 CalendarSyncError，交由调用方
    按「日历未知」保守跳过。
    """
    day = _as_date(day)
    calendar = get_published_calendar(market)
    if day not in calendar:
        raise CalendarSyncError(f"日期{day}超出交易日历覆盖范围")
    with _calendar_cache_lock:
        projected = day in _calendar_projection_cache.get(market, ())
    if projected:
        raise CalendarSyncError(f"日期{day}处于工作日投影区（数据源未覆盖），无法判定是否为交易日")
    return calendar[day]


def resolve_reference_date(now, open_days=None, calendar_available=False):
    """判定基准日：数据「本应更新到」的最新交易日。

    - 交易日 16:30 前：当日数据尚未落库，回退到上一交易日
    - 交易日 16:30 后：取当日
    - 非交易日（周末/法定节假日）：取最近一个交易日
    - 交易日历不可用时降级为最近工作日

    热力图的更新健康度判定与增量任务生成共用这一基准日，保证两边口径一致。
    """
    candidate = now.date()
    if now.time() < DATA_UPDATE_TIME:
        candidate -= timedelta(days=1)

    if calendar_available and open_days:
        idx = bisect_right(open_days, candidate) - 1
        if idx >= 0:
            return open_days[idx]

    # 降级：回退到最近的工作日
    while candidate.weekday() >= 5:
        candidate -= timedelta(days=1)
    return candidate


def latest_trading_day(now=None, market="CN_A"):
    """按交易日历返回「数据本应更新到」的最近交易日（date）。

    增量任务生成用它作结束日期：避免把假期/周末当成区间终点，也避免
    end_date 逐日漂移使去重失效。交易日历不可用时降级为最近工作日。

    投影区日期（source=weekday_projection，即数据源尚未覆盖、仅按工作日推算的
    日期）不作为基准日：这些日期没有交易所公布的休市安排，与 is_trading_day
    的「不可判定」语义保持一致，避免把投影出来的未来日期当成增量任务的结束日。
    排除后若无可用开市日，则与「日历不可用」一样降级为最近工作日。
    """
    now = now or datetime.now()
    try:
        calendar = get_published_calendar(market)
        # get_published_calendar 已把投影区写入缓存；此处读取同一份集合，
        # 保证与 is_trading_day 对「不可判定日期」的判定口径一致。
        with _calendar_cache_lock:
            projected = set(_calendar_projection_cache.get(market, ()))
        open_days = sorted(
            day for day, is_open in calendar.items() if is_open and day not in projected
        )
        calendar_available = bool(open_days)
    except Exception as exc:
        logger.warning("交易日历不可用，latest_trading_day 降级为最近工作日: %s", exc)
        open_days, calendar_available = None, False
    return resolve_reference_date(now, open_days, calendar_available)


def get_projected_days(market="CN_A"):
    """返回当前快照中处于「工作日投影区」的日期集合（副本）。

    投影区 = source=weekday_projection，即数据源尚未覆盖、仅按工作日推算的日期，
    属「不可判定」。调用方在取「最近开市日」（如自动发布、数据巡检）时应排除这些
    日期，否则会把投影出来的未来日期当成真实交易日——与 is_trading_day /
    latest_trading_day 的口径保持一致。

    需在 get_published_calendar 之后调用（投影区由它一并载入缓存）。加锁读取并返回
    副本，避免调用方误改缓存。
    """
    with _calendar_cache_lock:
        return set(_calendar_projection_cache.get(market, ()))


def _parse_calendar_date(value, field):
    """严格解析 YYYY-MM-DD；非法格式直接抛 CalendarArgumentError。"""
    if not isinstance(value, str) or not value.strip():
        raise CalendarArgumentError(f"{field} 不能为空")
    try:
        return datetime.strptime(value.strip(), "%Y-%m-%d").date()
    except ValueError as exc:
        raise CalendarArgumentError(f"{field} 格式必须为 YYYY-MM-DD，收到: {value!r}") from exc


def _validate_calendar_days_request(market, start, end, snapshot_id):
    """校验逐日查询入参；非法参数抛 CalendarArgumentError。"""
    if market != "CN_A":
        raise CalendarArgumentError(f"不支持的市场: {market!r}，仅接受 CN_A")
    start_date = _parse_calendar_date(start, "start")
    end_date = _parse_calendar_date(end, "end")
    if end_date < start_date:
        raise CalendarArgumentError(f"end({end_date}) 早于 start({start_date})")
    if (end_date - start_date).days > 365:
        raise CalendarArgumentError(
            f"查询区间最多 366 个自然日，收到 {(end_date - start_date).days + 1} 天")
    if snapshot_id is not None:
        if not (1 <= len(snapshot_id) <= 64) or not all(
            c.isalnum() or c in "_-" for c in snapshot_id
        ):
            raise CalendarArgumentError("snapshotId 必须为 1~64 位 [A-Za-z0-9_-] 字符")
    return start_date, end_date


def _map_calendar_day_row(date_value, is_open, reason, holiday_name, source):
    """把 ClickHouse 逐日行映射为契约 day 对象；投影区强制 unknown/null。"""
    current = _as_date(date_value)
    source = str(source)
    if source == "weekday_projection":
        # 投影区不可判定：丢弃内部 is_open，返回 unknown。
        return {
            "date": current.isoformat(),
            "state": "unknown",
            "isOpen": None,
            "reason": "weekday_projection",
            "holidayName": "",
            "source": "weekday_projection",
            "projected": True,
        }
    is_open_bool = bool(is_open)
    if source == "official_override":
        state = "closed"
        reason_text = str(reason) if reason else "official_holiday"
        holiday = str(holiday_name) if holiday_name else ""
    elif source == "calendar_rule":
        state = "closed"
        reason_text = "weekend"
        holiday = ""
    elif source == "akshare":
        state = "open" if is_open_bool else "closed"
        reason_text = "" if is_open_bool else "exchange_closed"
        holiday = ""
    else:
        state = "unknown"
        reason_text = str(reason) if reason else "unrecognized_source"
        holiday = ""
    return {
        "date": current.isoformat(),
        "state": state,
        "isOpen": is_open_bool if state != "unknown" else None,
        "reason": reason_text,
        "holidayName": holiday,
        "source": source,
        "projected": False,
    }


def get_calendar_days(market="CN_A", start=None, end=None, snapshot_id=None, conn=None):
    """返回 [start, end] 区间内逐日交易日历（含端点，按日期升序，无缺口无重复）。

    成功响应由调用方装配；本函数只负责取数、校验和映射。参数非法抛
    CalendarArgumentError（400）；区间超出快照覆盖抛 CalendarOutOfCoverage（422）；
    snapshotId 与最新快照不一致抛 CalendarSnapshotChanged（409）；无快照或查询失败抛
    CalendarSyncError（503）。
    """
    start_date, end_date = _validate_calendar_days_request(market, start, end, snapshot_id)

    # 连接池按需局部导入，与 get_published_calendar() 保持一致：避免模块导入期
    # 就初始化 Django 配置。调用方传入 conn 时只借用、不归还（owned=False）。
    from db.db_pool import get_conn, put_conn

    owned = conn is None
    if owned:
        conn = get_conn()
    try:
        snapshot = get_calendar_snapshot_info(conn, market)
        if snapshot is None:
            raise CalendarSyncError(f"ClickHouse 中没有已发布的{market}交易日历快照")
        coverage_start = _as_date(snapshot["coverage_start"])
        coverage_end = _as_date(snapshot["coverage_end"])
        if start_date < coverage_start or end_date > coverage_end:
            raise CalendarOutOfCoverage(
                f"请求区间 [{start_date}, {end_date}] 超出已发布快照覆盖范围 "
                f"[{coverage_start}, {coverage_end}]")
        latest_snapshot_id = snapshot["snapshot_id"]
        if snapshot_id is not None and snapshot_id != latest_snapshot_id:
            raise CalendarSnapshotChanged(
                f"snapshotId {snapshot_id} 与最新已发布快照 {latest_snapshot_id} 不一致")

        rows = conn.execute(
            f"""SELECT date, is_open, reason, holiday_name, source
            FROM {CALENDAR_TABLE}
            WHERE market = %(market)s AND snapshot_id = %(snapshot_id)s
              AND date BETWEEN %(start)s AND %(end)s
            ORDER BY date""",
            {
                "market": market,
                "snapshot_id": latest_snapshot_id,
                "start": start_date,
                "end": end_date,
            },
        )
        days = [_map_calendar_day_row(*row) for row in rows]
        if len(days) != (end_date - start_date).days + 1:
            # 快照元数据声称覆盖该区间，但查询缺日期：视为不可用，不返回部分数据。
            raise CalendarSyncError(
                f"交易日历快照日期不完整：期望 {(end_date - start_date).days + 1} 天，"
                f"实际 {len(days)} 天")
        return {
            "snapshot_id": latest_snapshot_id,
            "coverage_start": coverage_start.isoformat(),
            "coverage_end": coverage_end.isoformat(),
            "published_at": snapshot["published_at"],
            "days": days,
        }
    finally:
        if owned:
            put_conn(conn)
