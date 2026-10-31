"""数据完整性批量巡检任务（后端批量版，替代前端逐股轮询）。

背景：原先「数据状态」页由浏览器 for 循环逐只股票 POST 检查，4800 只股票至少
8 分钟，且关掉标签页就中断。本模块把巡检搬到服务端一次跑完，结果落 SQLite
（`IntegrityRun` / `IntegrityFinding`），前端只轮询进度、读历史。

检查维度（一次运行全跑）：
- 存在性：基础股票列表里有、但 `stock_daily` 里没有 → missing
- 时效性：最新数据日期距最近交易日过久 → partial
- 连续性：区间内缺失的交易日（走权威交易日历，不按周历近似）
- 值域/逻辑：价格非正、high<low、量额为负、open/close 越界
- 重复：同一 (code, date) 多版本

注意：本任务只读行情、不写行情。ClickHouse 连接从连接池取；交易日历一次性载入
（`get_published_calendar` 自带缓存），不逐日逐股重复读取。
"""

import json
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from typing import Dict, List, Optional

from django.utils import timezone

from db.db_pool import get_conn, put_conn
from stocks.integrity_scan_progress import (
    STAGE_CROSS_TABLE,
    STAGE_DONE,
    STAGE_PREPARING,
    STAGE_SCANNING,
    STAGE_SUMMARIZING,
    merge_run_summary,
    snapshot_from_run,
    snapshot_from_state,
)

logger = logging.getLogger(__name__)

# 批量巡检默认并发。4 个批次并行、每批 ClickHouse 2 个线程，
# 总查询线程控制在 8 左右；过高并发会让多个 FINAL 查询争抢内存并拖慢整体。
DEFAULT_SCAN_WORKERS = 4
# 每批股票数量：批量越大网络往返越少，但单次查询内存占用越高。
DEFAULT_SCAN_BATCH_SIZE = 500
# 单条批量查询交给 ClickHouse 的内部线程数。
BATCH_QUERY_THREADS = 2
# 相邻交易日间隔超过该天数才展开检查是否缺失
MAX_DATE_GAP_DAYS = 3
# 最新数据日期落后最近交易日超过该天数记为"更新不及时"
STALE_DAYS_THRESHOLD = 10

STATUS_COMPLETE = 'complete'
STATUS_PARTIAL = 'partial'
STATUS_MISSING = 'missing'

SEVERITY_WARNING = 'warning'
SEVERITY_FAILED = 'failed'

# 单例控制器：同一时刻只允许一次巡检在跑
_ctrl = {
    'thread': None,
    'stop_event': threading.Event(),
    'lock': threading.Lock(),
    'state': {
        'run_id': None,
        'running': False,
        'stopping': False,
        'total': 0,
        'checked': 0,
        'passed': 0,
        'warning': 0,
        'failed': 0,
        'errors': 0,
        'message': '空闲',
        'started_at': None,
        'ended_at': None,
        'status': 'success',
        'stage': 'done',
        'stage_started_at': None,
        'stage_timings': {},
        'dataset_checked': False,
        'dataset_issue_count': 0,
    },
}


def get_scan_ctrl():
    """供视图读取当前巡检状态。"""
    return _ctrl


def _transition_stage(stage, status=None, message=None, **updates):
    """原子更新阶段，并关闭上一个阶段的计时。"""
    now = timezone.now()
    with _ctrl['lock']:
        state = _ctrl['state']
        previous = state.get('stage')
        timings = dict(state.get('stage_timings') or {})
        if previous and previous in timings and not timings[previous].get('ended_at'):
            timings[previous] = {
                **timings[previous],
                'ended_at': now.isoformat(),
            }
        timing = dict(timings.get(stage) or {})
        timing.setdefault('started_at', now.isoformat())
        timing['ended_at'] = None
        timings[stage] = timing
        state.update({
            'stage': stage,
            'stage_started_at': now.isoformat(),
            'stage_timings': timings,
        })
        if status:
            state['status'] = status
        if message:
            state['message'] = message
        state.update(updates)
    return now


def _finish_scan_state(status, message):
    """结束当前阶段并返回持久化摘要所需的快照。"""
    now = timezone.now()
    with _ctrl['lock']:
        state = _ctrl['state']
        stage = state.get('stage') or STAGE_PREPARING
        timings = dict(state.get('stage_timings') or {})
        if stage in timings and not timings[stage].get('ended_at'):
            timings[stage] = {
                **timings[stage],
                'ended_at': now.isoformat(),
            }
        state.update({
            'running': False,
            'stopping': False,
            'status': status,
            'message': message,
            'ended_at': now.isoformat(),
            'stage_timings': timings,
        })
        return {
            'stage': stage,
            'stage_timings': timings,
            'ended_at': now,
            'started_at': state.get('started_at'),
        }


def _load_calendar_dates():
    """载入已发布交易日历（{date: is_open}）。日历不可用时返回 None。"""
    try:
        from stocks.trading_calendar import get_published_calendar

        calendar = get_published_calendar()
        if not calendar:
            return None
        return calendar
    except Exception as exc:
        logger.warning("[巡检] 读取交易日历失败: %s", exc)
        return None


def _projected_days():
    """读取交易日历的投影区日期集合（数据源未覆盖、仅按工作日推算，属不可判定）。

    需在 _load_calendar_dates 之后调用（投影区由 get_published_calendar 一并载入）。
    日历不可用时返回空集，与「无投影区」等价。
    """
    try:
        from stocks.trading_calendar import get_projected_days

        return get_projected_days()
    except Exception as exc:
        logger.warning("[巡检] 读取日历投影区失败: %s", exc)
        return set()


def _latest_open_day(calendar: Optional[Dict], projected=None) -> Optional[date]:
    """取「数据本应更新到」的最近交易日；日历缺失或无开市日返回 None。

    projected 为工作日投影区日期集合：这些日期不可判定，应从「最近开市日」中
    排除，避免把投影出来的未来日期当成真实交易日（与 latest_trading_day 口径一致）。

    还必须按「现在」截断：日历里带着到年底的未来开市日，直接取 max 会把
    2026-12-31 当成最新交易日，于是所有股票都被判成落后几十天（实测近 2 万条
    误报）。这里复用 resolve_reference_date，16:30 前自动回退到上一交易日。
    """
    if not calendar:
        return None
    projected = projected or ()
    open_days = sorted(
        day for day, is_open in calendar.items() if is_open and day not in projected
    )
    if not open_days:
        return None
    from stocks.trading_calendar import resolve_reference_date

    return resolve_reference_date(datetime.now(), open_days, True)


# 跨表一致性检查用到的表（固定常量，非用户输入，无注入风险）
_DAILY_TABLE = 'stock_daily'
_QFQ_VIEW = 'stock_daily_qfq_v'
_HFQ_VIEW = 'stock_daily_hfq_v'
_FACTOR_TABLE = 'fq_factor'
_INDUSTRY_TABLE = 'sw_industry_stocks'
_INDEX_TABLE = 'stock_index'
# 2026-10-23：ETF / 指数日线不在逐只扫描范围内（代码池是 A 股个股），
# 只能做数据集级的时效检查，否则这两张表停更了巡检也看不出来。
_ETF_TABLE = 'etf_daily'
_INDEX_DAILY_TABLE = 'index_daily'

# 复权因子按周刷新（周六 19:00），落后超过这个天数就说明刷新没跑成
FACTOR_STALE_DAYS = 10
# ETF / 指数日线与股票日线同一天交易，落后超过这个天数即为异常。
# 两边都按各自 max(date) 比较，长假不会误报。
SERIES_STALE_DAYS = 3
# 单只股票检查报错超过这个比例，整次巡检记为失败（少量瞬时错误不影响结论）
ERROR_FAIL_RATIO = 0.1

# 数据集级问题用保留代码，便于前端与导出时与个股 finding 区分
DATASET_CODE = '__dataset__'
DATASET_NAME = '数据集一致性'


def _max_date(conn, table: str) -> Optional[date]:
    """取某表 date 列的最大值并规整为 date；table 来自固定常量，非用户输入。"""
    rows = conn.execute(f"SELECT max(date) FROM {table}")
    if not rows or rows[0][0] is None:
        return None
    value = rows[0][0]
    if isinstance(value, str):
        try:
            return datetime.strptime(value.split()[0], '%Y-%m-%d').date()
        except ValueError:
            return None
    return value.date() if hasattr(value, 'date') else value


# 跨表缺失代码带回的上限（避免 finding 过大）
_MISSING_CODES_LIMIT = 1000


def _missing_code_summary(
    conn,
    source_table: str,
    *,
    known_stock_universe_only: bool = False,
    limit: int = _MISSING_CODES_LIMIT,
) -> tuple[int, List[str]]:
    """返回跨表缺失代码的完整计数和有限定位样本。

    finding 的 ``count`` 必须来自完整 DISTINCT 计数；``codes`` 仅用于界面定位，
    不能再用截断样本长度冒充缺失总数。指数成份表混有 ETF、基金、债券和指数
    代码，因此可限定到 stock_info 的 A 股证券集合后再比较。
    """
    universe_filter = (
        f"\n              AND s.code IN (SELECT DISTINCT code FROM stock_info FINAL)"
        if known_stock_universe_only else ""
    )
    count_rows = conn.execute(
        f"""SELECT count() FROM (
              SELECT DISTINCT code FROM {source_table}
            ) AS s
            WHERE s.code NOT IN (SELECT DISTINCT code FROM {_DAILY_TABLE}){universe_filter}"""
    )
    total = int(count_rows[0][0]) if count_rows else 0
    if total <= 0:
        return 0, []

    sample_rows = conn.execute(
        f"""SELECT s.code FROM (
              SELECT DISTINCT code FROM {source_table}
            ) AS s
            WHERE s.code NOT IN (SELECT DISTINCT code FROM {_DAILY_TABLE}){universe_filter}
            ORDER BY s.code
            LIMIT {int(limit)}"""
    )
    return total, [str(r[0]) for r in (sample_rows or [])]


def _missing_codes(conn, source_table: str, limit: int = _MISSING_CODES_LIMIT) -> List[str]:
    """兼容旧调用：只返回缺失代码的定位样本。"""
    _, codes = _missing_code_summary(conn, source_table, limit=limit)
    return codes


def _check_cross_table(conn, calendar: Optional[Dict],
                       latest_open: Optional[date]) -> Optional[dict]:
    """跨表一致性检查（数据集级，一次巡检跑一次）。

    检查项：未来数据泄漏 / 复权覆盖不足 / 行业归属缺失 / 成份股缺失。
    返回单条 finding（代码为 DATASET_CODE）；全部通过时返回 None。
    判定严重度对齐 dataset_quality：未来数据为阻断（failed），覆盖/归属为警告。
    """
    issues = []

    # 1. 未来数据泄漏：各表 max(date) 不得超过已发布的最新完整交易日
    if latest_open:
        for table in (_DAILY_TABLE, _QFQ_VIEW, _HFQ_VIEW):
            try:
                last = _max_date(conn, table)
            except Exception as exc:
                logger.warning("[巡检] 读取 %s 日期范围失败: %s", table, exc)
                continue
            if last and last > latest_open:
                issues.append({
                    'code': 'future_data',
                    'message': f'{table} 含超出最新交易日({latest_open})的数据，最晚 {last}',
                })

    # 2. 复权覆盖：qfq/hfq 视图最晚日期不得早于基表
    try:
        base_last = _max_date(conn, _DAILY_TABLE)
        if base_last:
            for view in (_QFQ_VIEW, _HFQ_VIEW):
                v_last = _max_date(conn, view)
                if v_last and v_last < base_last:
                    issues.append({
                        'code': 'adjustment_coverage_short',
                        'message': f'{view} 最晚 {v_last} 早于基表 {base_last}，复权因子可能未覆盖最新交易日',
                    })
    except Exception as exc:
        logger.warning("[巡检] 复权覆盖检查失败: %s", exc)

    # 2b. 复权因子时效：fq_factor 是 qfq/hfq 视图的输入，停更后视图日期仍跟着
    # 基表走，2 的检查看不出来，只能单独比因子表的最大日期。
    try:
        factor_last = _max_date(conn, _FACTOR_TABLE)
        base_last = _max_date(conn, _DAILY_TABLE)
        if factor_last and base_last:
            lag = (base_last - factor_last).days
            if lag > FACTOR_STALE_DAYS:
                issues.append({
                    'code': 'factor_stale',
                    'message': f'复权因子最晚 {factor_last}，比行情基表 {base_last} 落后 {lag} 天，'
                               f'qfq/hfq 视图会拿旧因子换算',
                })
    except Exception as exc:
        logger.warning("[巡检] 复权因子时效检查失败: %s", exc)

    # 2c. ETF / 指数日线时效：这两张表不在逐只扫描范围内，只能比最大日期
    try:
        base_last = _max_date(conn, _DAILY_TABLE)
    except Exception as exc:
        logger.warning("[巡检] 读取行情基表日期失败: %s", exc)
        base_last = None
    if base_last:
        for table, label in ((_ETF_TABLE, 'ETF 日线'), (_INDEX_DAILY_TABLE, '指数日线')):
            try:
                last = _max_date(conn, table)
                if last and (base_last - last).days > SERIES_STALE_DAYS:
                    issues.append({
                        'code': f'{table}_stale',
                        'message': f'{label}最晚 {last}，比股票日线 {base_last} 落后 '
                                   f'{(base_last - last).days} 天，对应更新任务可能没跑成',
                    })
            except Exception as exc:
                logger.warning("[巡检] %s 时效检查失败: %s", label, exc)

    # 3. 行业归属：sw_industry_stocks 的代码应都能在 stock_daily 找到
    try:
        total, codes = _missing_code_summary(
            conn, _INDUSTRY_TABLE, known_stock_universe_only=True
        )
        if total:
            issues.append({
                'code': 'industry_missing_data',
                'message': f'{total} 只申万行业归属股票在 stock_daily 中无数据',
                'count': total,
                'codes': codes,
                'codes_truncated': total > len(codes),
            })
    except Exception as exc:
        logger.warning("[巡检] 行业归属检查失败: %s", exc)

    # 4. 成份股齐全：stock_index 混有 ETF/基金/债券/指数代码，只检查
    # stock_info 中已确认的 A 股证券，避免把非股票代码当成缺失行情。
    try:
        total, codes = _missing_code_summary(
            conn, _INDEX_TABLE, known_stock_universe_only=True
        )
        if total:
            issues.append({
                'code': 'index_missing_data',
                'message': f'{total} 只指数成份股在 stock_daily 中无数据',
                'count': total,
                'codes': codes,
                'codes_truncated': total > len(codes),
            })
    except Exception as exc:
        logger.warning("[巡检] 成份股检查失败: %s", exc)

    if not issues:
        return None

    blocking_codes = {'future_data'}
    severity = SEVERITY_FAILED if any(i['code'] in blocking_codes for i in issues) else SEVERITY_WARNING
    return {
        'code': DATASET_CODE,
        'name': DATASET_NAME,
        'status': STATUS_PARTIAL,
        'severity': severity,
        'total_records': 0,
        'last_date': '',
        'issues': issues,
    }


def _find_missing_dates(sorted_days: List[date], calendar: Optional[Dict]) -> List[str]:
    """在已排序交易日序列里找缺失的交易日。

    calendar 为 {date: is_open}；为 None（日历不可用）时不据工作日推断，返回空。
    """
    if not calendar or len(sorted_days) <= 1:
        return []
    missing: List[str] = []
    for i in range(len(sorted_days) - 1):
        current_day = sorted_days[i]
        next_day = sorted_days[i + 1]
        if (next_day - current_day).days <= MAX_DATE_GAP_DAYS:
            continue
        cursor = current_day + timedelta(days=1)
        while cursor < next_day:
            if calendar.get(cursor):  # 日历判为开市、但数据里没有
                missing.append(cursor.strftime('%Y-%m-%d'))
            cursor += timedelta(days=1)
    return missing


def _normalize_days(rows) -> List[date]:
    """把查询返回的日期列统一成 date 并升序去重。"""
    days = []
    for row in rows:
        value = row[0]
        if isinstance(value, str):
            try:
                value = datetime.strptime(value.split()[0], '%Y-%m-%d').date()
            except ValueError:
                continue
        elif hasattr(value, 'date'):
            value = value.date()
        if value is not None:
            days.append(value)
    return sorted(set(days))


def _check_one(conn, code: str, name: str, calendar: Optional[Dict],
               latest_open: Optional[date]) -> Optional[dict]:
    """检查单只股票，返回 finding dict；无问题时返回 None。

    注意：`stock_daily` 是 `ReplacingMergeTree(_version)`，物理表在后台合并前，
    同一 `(code, date)` 可能有多版本行。所有读取都加 `FINAL` 取**逻辑行**，
    否则会把未合并的历史版本当成真实数据（记录数虚高、值域误报）。
    """
    issues = []

    # 记录数与日期范围（FINAL：按 (code,date) 去重后的逻辑行）
    result = conn.execute(
        "SELECT COUNT(*), MIN(date), MAX(date) FROM stock_daily FINAL WHERE code = %(code)s",
        {"code": code},
    )
    count = int(result[0][0]) if result else 0

    if count == 0:
        return {
            'code': code,
            'name': name,
            'status': STATUS_MISSING,
            'severity': SEVERITY_FAILED,
            'total_records': 0,
            'last_date': '',
            'issues': [{'code': 'no_data', 'message': '没有找到日数据记录'}],
        }

    max_date = result[0][2]
    max_day = max_date.date() if hasattr(max_date, 'date') else max_date
    last_date_str = max_day.strftime('%Y-%m-%d') if hasattr(max_day, 'strftime') else str(max_day)

    # 时效性
    if latest_open and max_day < latest_open:
        lag = (latest_open - max_day).days
        if lag > STALE_DAYS_THRESHOLD:
            issues.append({
                'code': 'stale',
                'message': f'数据更新不及时，最近数据日期为 {last_date_str}',
                'lag_days': lag,
            })

    # 连续性
    days_result = conn.execute(
        "SELECT DISTINCT CAST(date AS DATE) AS date FROM stock_daily FINAL "
        "WHERE code = %(code)s ORDER BY date",
        {"code": code},
    )
    missing_dates = _find_missing_dates(_normalize_days(days_result), calendar)
    if missing_dates:
        issues.append({
            'code': 'date_gap',
            'message': f'缺失交易日 {len(missing_dates)} 天',
            'dates': missing_dates,
        })

    # 值域/逻辑：一次聚合查询覆盖多种异常（FINAL：只看逻辑行）
    qa = conn.execute(
        """SELECT
             countIf(open <= 0 OR close <= 0 OR high <= 0 OR low <= 0) AS bad_price,
             countIf(high < low) AS bad_range,
             countIf(volume < 0 OR amount < 0) AS bad_trade,
             countIf(open < low OR open > high) AS bad_open,
             countIf(close < low OR close > high) AS bad_close
           FROM stock_daily FINAL WHERE code = %(code)s""",
        {"code": code},
    )
    if qa:
        bad_price, bad_range, bad_trade, bad_open, bad_close = [int(x) for x in qa[0]]
        if bad_price:
            issues.append({'code': 'bad_price', 'message': f'存在 {bad_price} 条价格异常记录', 'count': bad_price})
        if bad_range:
            issues.append({'code': 'bad_range', 'message': f'存在 {bad_range} 条 high<low 记录', 'count': bad_range})
        if bad_trade:
            issues.append({'code': 'bad_trade', 'message': f'存在 {bad_trade} 条量额异常记录', 'count': bad_trade})
        if bad_open:
            issues.append({'code': 'bad_open', 'message': f'存在 {bad_open} 条开盘价越界记录', 'count': bad_open})
        if bad_close:
            issues.append({'code': 'bad_close', 'message': f'存在 {bad_close} 条收盘价越界记录', 'count': bad_close})

    # 说明：不再做「重复交易日」检查。stock_daily 以 (code,date) 为 ReplacingMergeTree
    # 排序键，物理层的多版本行由引擎合并去重，FINAL 之后逻辑行唯一，不存在逻辑重复；
    # 若按物理行 count() 与 uniqExact(date) 相减，只会把未合并的历史版本误报成重复。

    if not issues:
        return None

    # 严重度：只有值域/逻辑类问题判 failed，其余（时效/连续性/重复）判 warning
    failed_codes = {'bad_price', 'bad_range', 'bad_trade', 'bad_open', 'bad_close'}
    severity = SEVERITY_FAILED if any(i['code'] in failed_codes for i in issues) else SEVERITY_WARNING

    return {
        'code': code,
        'name': name,
        'status': STATUS_PARTIAL,
        'severity': severity,
        'total_records': count,
        'last_date': last_date_str,
        'issues': issues,
    }


def _as_date(value) -> Optional[date]:
    """把 ClickHouse 返回的日期列统一成 date。"""
    if value is None:
        return None
    if isinstance(value, str):
        try:
            return datetime.strptime(value.split()[0], '%Y-%m-%d').date()
        except ValueError:
            return None
    if hasattr(value, 'date'):
        return value.date()
    if isinstance(value, date):
        return value
    return None


def _missing_dates_from_gaps(gaps, calendar: Optional[Dict]) -> List[str]:
    """把批量 SQL 返回的长间隔候选展开为真实缺失交易日。"""
    if not calendar or not gaps:
        return []
    missing: List[str] = []
    for gap in gaps:
        if not isinstance(gap, (list, tuple)) or len(gap) < 2:
            continue
        previous_day = _as_date(gap[0])
        next_day = _as_date(gap[1])
        if previous_day is None or next_day is None:
            continue
        cursor = previous_day + timedelta(days=1)
        while cursor < next_day:
            if calendar.get(cursor):
                missing.append(cursor.strftime('%Y-%m-%d'))
            cursor += timedelta(days=1)
    return missing


def _batch_stats_sql() -> str:
    """每批股票只扫描一次 FINAL，并一次算出所有值域指标。"""
    return """SELECT
        code,
        count() AS record_count,
        min(day) AS min_day,
        max(day) AS max_day,
        countIf(open <= 0 OR close <= 0 OR high <= 0 OR low <= 0) AS bad_price,
        countIf(high < low) AS bad_range,
        countIf(volume < 0 OR amount < 0) AS bad_trade,
        countIf(open < low OR open > high) AS bad_open,
        countIf(close < low OR close > high) AS bad_close
    FROM (
        SELECT
            code,
            toDate(date) AS day,
            open, high, low, close, volume, amount
        FROM stock_daily FINAL
        WHERE code IN %(codes)s
    )
    GROUP BY code"""


def _batch_gap_sql() -> str:
    """只返回跨度超过阈值的日期候选，减少传输和 Python 侧处理量。"""
    return f"""SELECT
        code,
        arrayFilter(
            gap -> gap.3 > {int(MAX_DATE_GAP_DAYS)},
            arrayZip(
                arrayPopBack(days),
                arrayPopFront(days),
                arrayPopFront(arrayDifference(days))
            )
        ) AS long_gaps
    FROM (
        SELECT code, arraySort(groupUniqArray(day)) AS days
        FROM (
            SELECT code, toDate(date) AS day
            FROM stock_daily FINAL
            WHERE code IN %(codes)s
        )
        GROUP BY code
    )"""


def _check_batch(conn, codes: List[str], name_map: Dict[str, str],
                 calendar: Optional[Dict], latest_open: Optional[date]) -> List[dict]:
    """批量检查一组股票，返回有问题的 finding。

    与逐股检查保持同一口径：记录数、最新日期、缺失交易日和五类值域指标
    都从批量结果构造；没有返回行的股票视为没有数据。
    """
    codes = [str(code) for code in (codes or [])]
    if not codes:
        return []

    params = {'codes': codes}
    settings = {'max_threads': BATCH_QUERY_THREADS}
    stats_rows = conn.execute(_batch_stats_sql(), params, settings=settings) or []
    stats = {str(row[0]): row[1:] for row in stats_rows}

    gaps_by_code = {}
    if calendar is not None:
        gap_rows = conn.execute(_batch_gap_sql(), params, settings=settings) or []
        gaps_by_code = {str(row[0]): (row[1] or []) for row in gap_rows}

    findings: List[dict] = []
    for code in codes:
        name = name_map.get(code, '')
        row = stats.get(code)
        if row is None:
            findings.append({
                'code': code,
                'name': name,
                'status': STATUS_MISSING,
                'severity': SEVERITY_FAILED,
                'total_records': 0,
                'last_date': '',
                'issues': [{'code': 'no_data', 'message': '没有找到日数据记录'}],
            })
            continue

        count = int(row[0] or 0)
        max_day = _as_date(row[2])
        last_date_str = max_day.strftime('%Y-%m-%d') if max_day else ''
        issues = []

        if latest_open and max_day and max_day < latest_open:
            lag = (latest_open - max_day).days
            if lag > STALE_DAYS_THRESHOLD:
                issues.append({
                    'code': 'stale',
                    'message': f'数据更新不及时，最近数据日期为 {last_date_str}',
                    'lag_days': lag,
                })

        missing_dates = _missing_dates_from_gaps(gaps_by_code.get(code), calendar)
        if missing_dates:
            issues.append({
                'code': 'date_gap',
                'message': f'缺失交易日 {len(missing_dates)} 天',
                'dates': missing_dates,
            })

        bad_price, bad_range, bad_trade, bad_open, bad_close = [
            int(value or 0) for value in row[3:8]
        ]
        if bad_price:
            issues.append({'code': 'bad_price', 'message': f'存在 {bad_price} 条价格异常记录', 'count': bad_price})
        if bad_range:
            issues.append({'code': 'bad_range', 'message': f'存在 {bad_range} 条 high<low 记录', 'count': bad_range})
        if bad_trade:
            issues.append({'code': 'bad_trade', 'message': f'存在 {bad_trade} 条量额异常记录', 'count': bad_trade})
        if bad_open:
            issues.append({'code': 'bad_open', 'message': f'存在 {bad_open} 条开盘价越界记录', 'count': bad_open})
        if bad_close:
            issues.append({'code': 'bad_close', 'message': f'存在 {bad_close} 条收盘价越界记录', 'count': bad_close})

        if not issues:
            continue

        failed_codes = {'bad_price', 'bad_range', 'bad_trade', 'bad_open', 'bad_close'}
        severity = SEVERITY_FAILED if any(i['code'] in failed_codes for i in issues) else SEVERITY_WARNING
        findings.append({
            'code': code,
            'name': name,
            'status': STATUS_PARTIAL,
            'severity': severity,
            'total_records': count,
            'last_date': last_date_str,
            'issues': issues,
        })

    return findings


def _persist_findings(run_id: int, findings: List[dict]) -> None:
    """批量把 findings 写入 SQLite。

    SQLite 写并发能力弱，多个 worker 线程各写一条会 "database table is locked"，
    因此 worker 只产出结果，由单一线程分批 bulk_create。
    """
    if not findings:
        return
    from stocks.models import IntegrityFinding

    IntegrityFinding.objects.bulk_create([
        IntegrityFinding(
            run_id=run_id,
            code=f['code'],
            name=f.get('name') or '',
            status=f['status'],
            severity=f['severity'],
            total_records=f.get('total_records') or 0,
            last_date=f.get('last_date') or '',
            issues=json.dumps(f.get('issues') or [], ensure_ascii=False),
        )
        for f in findings
    ])


def final_status(stopped, completed, total, checked, errors):
    """根据执行结果判定巡检状态。

    空跑（total/checked 为 0）与大面积检查失败都不能记成功——曾经出现过
    checked=0 却 success、errors=4866 却 success 的记录。
    """
    from stocks.models import IntegrityRun

    if stopped:
        return IntegrityRun.STATUS_STOPPED
    if not completed:
        return IntegrityRun.STATUS_FAILED
    if total == 0 or checked == 0:
        return IntegrityRun.STATUS_FAILED
    if errors and errors > checked * ERROR_FAIL_RATIO:
        return IntegrityRun.STATUS_FAILED
    return IntegrityRun.STATUS_SUCCESS


def run_scan(run_id: int, codes: List[str], name_map: Dict[str, str]) -> None:
    """执行一次巡检。在独立线程中运行。"""
    from stocks.models import IntegrityRun

    run = IntegrityRun.objects.get(pk=run_id)
    started_at = timezone.now()
    run.status = IntegrityRun.STATUS_RUNNING
    run.started = started_at
    run.total = len(codes)
    run.save(update_fields=['status', 'started', 'total'])

    with _ctrl['lock']:
        _ctrl['state'].update({
            'run_id': run_id,
            'running': True,
            'stopping': False,
            'status': IntegrityRun.STATUS_RUNNING,
            'stage': STAGE_PREPARING,
            'stage_started_at': started_at.isoformat(),
            'stage_timings': {
                STAGE_PREPARING: {
                    'started_at': started_at.isoformat(),
                    'ended_at': None,
                }
            },
            'dataset_checked': False,
            'dataset_issue_count': 0,
            'total': len(codes),
            'checked': 0,
            'passed': 0,
            'warning': 0,
            'failed': 0,
            'errors': 0,
            'message': '正在准备数据',
            'started_at': started_at,
            'ended_at': None,
        })

    calendar = None
    latest_open = None
    dataset_finding = None
    counters = {'checked': 0, 'passed': 0, 'warning': 0, 'failed': 0, 'errors': 0}
    completed = False
    failure_message = None
    pending_findings: List[dict] = []
    FLUSH_BATCH = 200

    def scan_batch(batch: List[str]):
        """查询一个批次；连接和查询异常由批次结果带回主线程计数。"""
        if _ctrl['stop_event'].is_set():
            return batch, [], False, True
        conn = None
        try:
            conn = get_conn()
            findings = _check_batch(conn, batch, name_map, calendar, latest_open)
            return batch, findings, False, False
        except Exception as exc:
            logger.error("[巡检] 检查批次 %s 失败: %s", batch[:1], exc)
            return batch, [], True, False
        finally:
            if conn:
                put_conn(conn)

    def flush_pending() -> None:
        batch = list(pending_findings)
        pending_findings.clear()
        if batch:
            try:
                _persist_findings(run_id, batch)
            except Exception as exc:
                logger.error("[巡检] 批量落库失败（%d 条）: %s", len(batch), exc)

    try:
        _transition_stage(
            STAGE_PREPARING,
            status=IntegrityRun.STATUS_RUNNING,
            message='正在准备数据',
        )
        calendar = _load_calendar_dates()
        latest_open = _latest_open_day(calendar, _projected_days() if calendar else None)
        if calendar is None:
            logger.warning("[巡检] 交易日历不可用，连续性检查将跳过（不据工作日推断）")

        _transition_stage(
            STAGE_CROSS_TABLE,
            status=IntegrityRun.STATUS_RUNNING,
            message='正在检查跨表一致性',
        )
        try:
            dconn = get_conn()
            try:
                dataset_finding = _check_cross_table(dconn, calendar, latest_open)
            finally:
                put_conn(dconn)
        except Exception as exc:
            logger.error("[巡检] 跨表一致性检查失败: %s", exc)

        dataset_issue_count = len(dataset_finding['issues']) if dataset_finding else 0
        if dataset_finding is not None:
            try:
                _persist_findings(run_id, [dataset_finding])
            except Exception as exc:
                logger.error("[巡检] 跨表 finding 落库失败: %s", exc)

        _transition_stage(
            STAGE_SCANNING,
            status=IntegrityRun.STATUS_RUNNING,
            message='正在扫描股票',
            dataset_checked=True,
            dataset_issue_count=dataset_issue_count,
        )

        batch_size = max(1, int(DEFAULT_SCAN_BATCH_SIZE))
        batches = [codes[index:index + batch_size]
                   for index in range(0, len(codes), batch_size)]
        max_workers = max(1, min(DEFAULT_SCAN_WORKERS, len(batches) or 1))
        interrupted = False
        futures = {}
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            for batch in batches:
                if _ctrl['stop_event'].is_set():
                    interrupted = True
                    break
                try:
                    future = executor.submit(scan_batch, batch)
                except RuntimeError as exc:
                    logger.warning("[巡检] 无法继续提交检查任务（进程关闭中）: %s", exc)
                    failure_message = f'巡检执行中断: {exc}'
                    interrupted = True
                    break
                futures[future] = batch

            for future in as_completed(futures):
                try:
                    batch, findings, errored, skipped = future.result()
                except Exception as exc:
                    logger.error("[巡检] 批量检查结果异常: %s", exc)
                    batch = futures[future]
                    findings = []
                    errored = True
                    skipped = False

                if skipped:
                    interrupted = True
                    continue

                batch_set = set(batch)
                by_code = {
                    finding['code']: finding
                    for finding in findings
                    if finding.get('code') in batch_set
                }
                with _ctrl['lock']:
                    counters['checked'] += len(batch)
                    if errored:
                        counters['errors'] += len(batch)
                    else:
                        for code in batch:
                            finding = by_code.get(code)
                            if finding is None:
                                counters['passed'] += 1
                            elif finding.get('severity') == SEVERITY_FAILED:
                                counters['failed'] += 1
                            else:
                                counters['warning'] += 1
                    _ctrl['state'].update(counters)
                    _ctrl['state']['message'] = (
                        f'正在扫描股票（{counters["checked"]}/{len(codes)}）'
                    )

                if by_code:
                    pending_findings.extend(by_code.values())
                if len(pending_findings) >= FLUSH_BATCH:
                    flush_pending()

        flush_pending()
        completed = not interrupted and not _ctrl['stop_event'].is_set()

        if completed:
            _transition_stage(
                STAGE_SUMMARIZING,
                status=IntegrityRun.STATUS_RUNNING,
                message='正在汇总巡检结果',
            )
    except Exception as exc:
        failure_message = f'巡检执行异常: {exc}'
        logger.exception("[巡检] 执行异常: %s", exc)
    finally:
        stopped = _ctrl['stop_event'].is_set()
        final_status_value = final_status(
            stopped=stopped,
            completed=completed and failure_message is None,
            total=run.total or 0,
            checked=counters['checked'],
            errors=counters['errors'],
        )

        if final_status_value == IntegrityRun.STATUS_SUCCESS:
            _transition_stage(
                STAGE_DONE,
                status=IntegrityRun.STATUS_SUCCESS,
                message='巡检完成',
            )
            finish_message = '巡检完成'
        elif final_status_value == IntegrityRun.STATUS_STOPPED:
            finish_message = '巡检已停止'
        else:
            finish_message = '巡检运行失败'

        finished = _finish_scan_state(final_status_value, finish_message)
        run.refresh_from_db()
        run.status = final_status_value
        run.finished = finished['ended_at']
        run.checked = counters['checked']
        run.passed = counters['passed']
        run.warning = counters['warning']
        run.failed = counters['failed']
        run.errors = counters['errors']
        elapsed = int((finished['ended_at'] - started_at).total_seconds())
        run.summary = merge_run_summary(run.summary, {
            'calendar_available': calendar is not None,
            'latest_open_day': latest_open.isoformat() if latest_open else None,
            'max_date_gap_days': MAX_DATE_GAP_DAYS,
            'stale_days_threshold': STALE_DAYS_THRESHOLD,
            'dataset_checked': True,
            'dataset_issue_count': (
                len(dataset_finding['issues']) if dataset_finding else 0
            ),
            'stage_timings': finished['stage_timings'],
            'final_stage': finished['stage'],
            'elapsed_seconds': elapsed,
            'failure_message': failure_message,
        })
        run.save(update_fields=[
            'status', 'finished', 'checked', 'passed', 'warning', 'failed',
            'errors', 'summary',
        ])

        with _ctrl['lock']:
            _ctrl['thread'] = None

        logger.info(
            "[巡检结束] run=%s status=%s stage=%s checked=%d passed=%d "
            "warning=%d failed=%d errors=%d",
            run_id, final_status_value, finished['stage'], counters['checked'],
            counters['passed'], counters['warning'], counters['failed'],
            counters['errors'],
        )

def start_scan(trigger: str = 'manual') -> dict:
    """创建一次巡检运行并在后台线程启动。返回 {started, run_id, ...}。"""
    from stocks.models import IntegrityRun
    from global_config.stock_info import StockInfo

    # 立即占位：置 running 后才创建线程，避免两次并发 start 都通过检查、跑起两次巡检
    with _ctrl['lock']:
        if _ctrl['state']['running']:
            return {
                'started': False,
                'already_running': True,
                'run_id': _ctrl['state'].get('run_id'),
                'message': '已有巡检在进行中',
            }
        now = timezone.now()
        _ctrl['state'].update({
            'running': True,
            'status': IntegrityRun.STATUS_QUEUED,
            'stage': STAGE_PREPARING,
            'stage_started_at': now.isoformat(),
            'stage_timings': {
                STAGE_PREPARING: {
                    'started_at': now.isoformat(),
                    'ended_at': None,
                }
            },
            'dataset_checked': False,
            'dataset_issue_count': 0,
            'started_at': now,
            'ended_at': None,
            'message': '巡检启动中',
        })

    try:
        # 取基础股票列表（存在性检查的基准）
        all_stocks = StockInfo.get_all_stocks()
        name_map = {s.get('code'): s.get('company_name') or '' for s in all_stocks if s.get('code')}
        codes = list(name_map.keys())

        run = IntegrityRun.objects.create(
            kind=IntegrityRun.KIND_MARKET,
            trigger=trigger,
            status=IntegrityRun.STATUS_QUEUED,
        )

        _ctrl['stop_event'].clear()
        thread = threading.Thread(
            target=run_scan, args=(run.id, codes, name_map),
            name=f"integrity-scan-{run.id}", daemon=True,
        )
        with _ctrl['lock']:
            _ctrl['thread'] = thread
            _ctrl['state']['run_id'] = run.id
        thread.start()
    except Exception:
        # 启动失败要释放占位，否则后续无法再启动
        with _ctrl['lock']:
            _ctrl['state']['running'] = False
            _ctrl['state']['message'] = '空闲'
        raise

    return {
        'started': True,
        'run_id': run.id,
        'total': len(codes),
        'message': '巡检已启动',
    }


def stop_scan() -> dict:
    """请求停止当前巡检。"""
    with _ctrl['lock']:
        if not _ctrl['state']['running']:
            return {'stopped': False, 'message': '当前没有巡检在进行'}
        _ctrl['state']['stopping'] = True
    _ctrl['stop_event'].set()
    return {'stopped': True, 'message': '已请求停止巡检'}


def get_scan_status(run_id: Optional[int] = None) -> dict:
    """查询巡检进度；无活动线程时返回最新一次运行。

    未结束但已没有执行线程的最新运行会由 snapshot_from_run 标成 interrupted，
    避免旧的中断记录压过之后已经成功完成的巡检。
    """
    from stocks.models import IntegrityRun

    with _ctrl['lock']:
        running = bool(_ctrl['state'].get('running'))
        current_run_id = _ctrl['state'].get('run_id')
        state = dict(_ctrl['state'])

    if running and (run_id is None or run_id == current_run_id):
        return {'success': True, 'data': snapshot_from_state(state)}

    if run_id is None:
        latest = IntegrityRun.objects.filter(
            kind=IntegrityRun.KIND_MARKET
        ).order_by('-id').first()
        if latest:
            return {'success': True, 'data': snapshot_from_run(latest)}

    target_id = run_id or current_run_id
    if not target_id:
        return {
            'success': True,
            'data': snapshot_from_state({
                'run_id': None,
                'running': False,
                'stopping': False,
                'status': IntegrityRun.STATUS_SUCCESS,
                'stage': 'unknown',
                'message': '空闲',
                'started_at': None,
                'ended_at': None,
            }),
        }

    run = IntegrityRun.objects.filter(
        pk=target_id, kind=IntegrityRun.KIND_MARKET
    ).first()
    if not run:
        return {'success': False, 'message': '未找到该次巡检'}
    return {'success': True, 'data': snapshot_from_run(run)}

def _alert_blocking_findings(run) -> None:
    """巡检结束后，把阻断级问题（failed）与检查失败（errors）推送到 webhook。

    告警是旁路，发送失败不影响调用方。
    """
    try:
        from stocks.notifications import send_alert

        failed = run.findings.filter(severity=SEVERITY_FAILED)
        count = failed.count()
        errors = run.errors or 0
        if count == 0 and errors == 0:
            return

        parts = []
        if count:
            samples = failed[:10]
            lines = [f"{f.code} {f.name or ''}".strip() for f in samples]
            more = f"（共 {count} 只，仅列前 {len(lines)} 只）" if count > len(lines) else ""
            parts.append(f"发现 {count} 只股票存在阻断级问题。\n" + "\n".join(lines) + more)
        if errors:
            parts.append(f"{errors} 只股票检查失败（查询异常等），这部分结果不可信。")

        message = f"数据巡检 run#{run.id}：" + "\n".join(parts)
        send_alert("数据巡检发现问题", message, level="error",
                   extra={'run_id': run.id, 'failed': count, 'errors': errors})
    except Exception as exc:
        logger.warning("[巡检] 告警发送失败（忽略）: %s", exc)


def integrity_scan_job() -> str:
    """调度器任务入口：同步跑完一次巡检，异常不外抛。

    与自动发布同构：调度器会把异常记为失败，但「巡检本身跑不通」与「巡检发现
    数据有问题」是两回事，故此处统一捕获并返回说明。
    """
    from stocks.models import IntegrityRun
    from global_config.stock_info import StockInfo

    with _ctrl['lock']:
        if _ctrl['state']['running']:
            return "skipped: 已有巡检在进行中"
        _ctrl['state']['running'] = True
        _ctrl['state']['message'] = '巡检启动中'

    try:
        all_stocks = StockInfo.get_all_stocks()
        name_map = {s.get('code'): s.get('company_name') or '' for s in all_stocks if s.get('code')}
        codes = list(name_map.keys())
        run = IntegrityRun.objects.create(
            kind=IntegrityRun.KIND_MARKET,
            trigger=IntegrityRun.TRIGGER_SCHEDULE,
            status=IntegrityRun.STATUS_QUEUED,
        )
        _ctrl['stop_event'].clear()
        with _ctrl['lock']:
            _ctrl['state']['run_id'] = run.id
        # 同步执行（调度器任务运行在独立线程里），完成后告警
        run_scan(run.id, codes, name_map)
        run.refresh_from_db()
        _alert_blocking_findings(run)
        return (f"{run.status}: checked={run.checked} passed={run.passed} "
                f"warning={run.warning} failed={run.failed} errors={run.errors}")
    except Exception as exc:
        logger.exception("[巡检] 定时任务异常")
        with _ctrl['lock']:
            _ctrl['state']['running'] = False
            _ctrl['state']['message'] = '空闲'
        return f"failed: {exc}"


# 巡检明细保留天数（超过则被清理）
RETENTION_DAYS = 90


def prune_old_runs(days: int = RETENTION_DAYS) -> int:
    """删除超过保留期的巡检运行（明细随外键 CASCADE 一并删除）。返回删除的运行数。"""
    from datetime import timedelta
    from stocks.models import IntegrityRun

    cutoff = timezone.now() - timedelta(days=days)
    stale = IntegrityRun.objects.filter(created_at__lt=cutoff)
    count = stale.count()
    if count:
        stale.delete()
    return count


def integrity_prune_job() -> str:
    """调度器任务入口：清理过期巡检记录，异常不外抛。"""
    try:
        deleted = prune_old_runs(RETENTION_DAYS)
        return f"pruned: {deleted} runs (retention={RETENTION_DAYS}d)"
    except Exception as exc:
        logger.exception("[巡检] 清理任务异常")
        return f"failed: {exc}"
