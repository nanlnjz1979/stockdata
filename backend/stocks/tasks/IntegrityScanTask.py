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

# 巡检只覆盖 2020-01-01 之后的行情：更早的日线既不复权规范化、也无涨跌停，
# 对回测没有价值，纳入检查只会产生大量「历史形态」告警。格式类检查不受影响。
MIN_SCAN_DATE = date(2020, 1, 1)

STATUS_COMPLETE = 'complete'
STATUS_PARTIAL = 'partial'
STATUS_MISSING = 'missing'
# 已解释：停牌 / 退市导致的「预期内没有数据」，不算缺陷
STATUS_SUSPENDED = 'suspended'
STATUS_DELISTED = 'delisted'

SEVERITY_WARNING = 'warning'
SEVERITY_FAILED = 'failed'
# 已解释项的严重度：不进 warning / failed 计数，单独累计到 explained
SEVERITY_INFO = 'info'

# 停牌证据回看窗口：巡检只看最近 3 年的停牌事实。更早的停牌对「现在缺不缺
# 数据」没有解释力，却会把一次巡检的预加载撑到几十万行。
SUSPENSION_LOOKBACK_DAYS = 365 * 3

# 只解释「没数据 / 缺口 / 滞后」，值域类问题不受停牌影响
EXPLAINED_ISSUE_CODES = {
    'suspended_no_data',
    'suspended_gap',
    'suspended_stale',
    'delisted_no_data',
    'delisted_stale',
}

# 证据来源的中文名，直接拼进 finding 消息，前端不必再维护一份映射
SOURCE_LABELS = {
    'sina_spot': '实时快照',
    'eastmoney_tfp': '东财停复牌公告',
    'manual': '人工登记',
    'inferred_no_trade': '无成交名单',
    # 弱证据来自独立的 stock_daily_gap 表，不是停牌事实
    'inferred_gap': '行情缺口（弱证据）',
}

# 确认停牌事实（强证据）。其余来源一律按弱证据处理，逐日判定不得混组。
STRONG_SOURCES = frozenset({
    'sina_spot', 'eastmoney_tfp', 'manual', 'inferred_no_trade',
})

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
# 申万指数行情（sw_index）：申万拥挤度与周期状态的**方向轴**输入。
# 它同样不在逐只扫描范围内（按指数代码，不是个股），所以只能做数据集级检查。
# 2026-11-22：这张表漏了一个交易日（2026-10-15）却没人发现 —— 拥挤度页面
# 10-15 与 11-12 两列都显示「未知」（后者是前者往后 20 个交易日的动量基准），
# 而巡检完全没有覆盖这张表。缺口检测不能只做「停更」（max date），还要做
# 「中间漏日」：停更能看出现在没人管，中间漏日只影响某一天的窗口。
_SW_INDEX_TABLE = 'sw_index'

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


# 一次 IN 查询里最多放多少 (code, date) 对，避免 SQL 过长
_SUSPENSION_CONFLICT_BATCH = 1500
# 冲突样本里最多回传多少个「代码 日期」，供前端定位
_SUSPENSION_CONFLICT_SAMPLE_LIMIT = 20


def _suspension_conflict_summary(
    conn, window_start: date, latest_open: date,
) -> tuple:
    """反向校验：登记为「确认停牌」的交易日，日线里不该有成交。

    2026-11-08 实测：东财停复牌事件的「停牌截止时间 / 预计复牌时间」是申报
    值，实际提前复牌时按区间展开会多出几天（2020 年以来 6,972 行事实里有
    14 行日线仍有成交）。这类行若被当成停牌，会把真实有成交的日子解释成
    「没数据属预期」。巡检原本只会「用停牌解释日线缺口」，缺少这个反向视角。

    只做**数据集级报告**，不改个股 finding 判定：单条数据口径差异不足以推翻
    整只股票的巡检结论，但必须让运维看得见。失败向上抛，由调用方兜底降级。

    Returns:
        ``(冲突行数, 冲突代码样本, ['代码 日期', ...] 样本)``
    """
    from stocks.models import StockSuspension

    pairs = [
        (str(code), day.isoformat() if hasattr(day, 'isoformat') else str(day))
        for code, day in (
            StockSuspension.objects
            .filter(
                source__in=StockSuspension.CONFIRMED_SOURCES,
                trade_date__gte=window_start,
                trade_date__lte=latest_open,
            )
            .values_list('code', 'trade_date')
        )
    ]
    if not pairs:
        return 0, [], []

    sql = """SELECT code, toString(toDate(date)) AS d
             FROM stock_daily FINAL
             WHERE date >= %(start)s
               AND (code, toDate(date)) IN %(pairs)s
             GROUP BY code, d
             HAVING sum(volume) > 0"""
    conflicts: List[tuple] = []
    for offset in range(0, len(pairs), _SUSPENSION_CONFLICT_BATCH):
        rows = conn.execute(sql, {
            'start': window_start.isoformat(),
            'pairs': pairs[offset:offset + _SUSPENSION_CONFLICT_BATCH],
        }) or []
        conflicts.extend((str(row[0]), str(row[1])) for row in rows)

    codes = sorted({code for code, _day in conflicts})
    examples = sorted(f'{code} {day}' for code, day in conflicts)
    return (
        len(conflicts),
        codes[:_SUSPENSION_CONFLICT_SAMPLE_LIMIT],
        examples[:_SUSPENSION_CONFLICT_SAMPLE_LIMIT],
    )


def _check_cross_table(conn, calendar: Optional[Dict],
                       latest_open: Optional[date]) -> Optional[dict]:
    """跨表一致性检查（数据集级，一次巡检跑一次）。

    检查项：未来数据泄漏 / 复权覆盖不足 / 复权因子时效 / ETF 与指数日线时效 /
    行业归属缺失 / 成份股缺失 / **停牌事实与日线成交冲突**。
    返回单条 finding（代码为 DATASET_CODE）；全部通过时返回 None。
    判定严重度对齐 dataset_quality：未来数据为阻断（failed），其余为警告。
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

    # 5. 停牌事实与日线成交冲突：确认停牌的交易日不该在 stock_daily 中有成交。
    # 与上面几项一样是「只报告、不阻断」的数据集级检查；SQLite / ClickHouse
    # 任一不可用都只记日志，不能让整轮巡检失败。
    if latest_open:
        try:
            conflict_count, conflict_codes, conflict_examples = (
                _suspension_conflict_summary(
                    conn,
                    latest_open - timedelta(days=SUSPENSION_LOOKBACK_DAYS),
                    latest_open,
                )
            )
            if conflict_count:
                issues.append({
                    'code': 'suspension_daily_conflict',
                    'message': (
                        f'{conflict_count} 个「确认停牌」交易日在 stock_daily 中'
                        f'仍有成交，停牌事件截止时间可能过度展开'
                    ),
                    'count': conflict_count,
                    'codes': conflict_codes,
                    'examples': conflict_examples,
                })
        except Exception as exc:  # noqa: BLE001
            logger.warning("[巡检] 停牌事实与日线成交冲突检查失败: %s", exc)

    # 4. 申万指数行情的**中间漏日**：时效检查（2c）只看 max(date)，
    #    停更能被发现，但「某一中间交易日整表缺失」发现不了 —— 而它会顺着
    #    20 日动量窗口往后传播（2026-10-15 漏了，10-15 与 11-12 两列都变未知）。
    #    这里按交易日历逐段比对，找出表里没有的交易日。
    try:
        missing_sw_days = _missing_dates_in_table(conn, _SW_INDEX_TABLE, calendar)
        if missing_sw_days:
            issues.append({
                'code': 'sw_index_missing_date',
                'dates': list(missing_sw_days),
                'message': f'sw_index 缺少 {len(missing_sw_days)} 个交易日的数据：'
                           f'{"、".join(missing_sw_days[:5])}'
                           + (f' 等 {len(missing_sw_days)} 天' if len(missing_sw_days) > 5 else '')
                           + '；申万拥挤度与周期状态在这几天会显示「未知」',
            })
    except Exception as exc:  # noqa: BLE001
        logger.warning("[巡检] 申万指数漏日检查失败: %s", exc)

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


def _missing_dates_in_table(conn, table: str, calendar: Optional[Dict]) -> List[str]:
    """找出「交易日历判为开市、但该表里没有数据」的交易日。

    与逐只扫描用的 ``_find_missing_dates`` 的区别：后者在**单只股票**已取回的
    日期序列里找洞（还要排除停牌、退市），本函数是**整表级**的：一张日频表
    漏掉某个交易日时，该表所有行在那天都不存在，逐只扫描根本碰不到。

    这里**不能**复用 ``_find_missing_dates`` 的间隔阈值：那个阈值
    (``MAX_DATE_GAP_DAYS = 3``) 是按自然日定的，用来放行周末造成的间隔；
    而「漏掉一个周中的交易日」只造成 2 个自然日的间隔，比周末还短，
    会被阈值直接跳过（2026-10-15 漏日就是这个形态）。
    所以这里做的是**集合比对**：把日历里的开市日与表内实际有的日期直接相减。

    只检查表内已有数据的**区间内**：表开始之前的空白是覆盖范围问题（不是漏日），
    表末尾之后的空白是停更问题（由时效检查负责），两者都不在本函数职责内。

    ``table`` 来自固定常量，非用户输入。
    """
    if not calendar:
        return []
    rows = conn.execute(f"SELECT DISTINCT toDate(date) FROM {table}")
    days = _normalize_days(rows)
    if len(days) < 2:
        return []
    present = set(days)
    missing = []
    for day in sorted(d for d, is_open in calendar.items() if is_open and days[0] <= d <= days[-1]):
        if day not in present:
            missing.append(day.strftime('%Y-%m-%d'))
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


def _load_delisted_codes() -> set:
    """已确认退市的代码集合。

    退市股永远没有行情，停牌解释会把「本该报」的问题洗成「已解释」，因此退市
    判断优先于停牌。读不出来时返回空集：宁可多报，不可漏报。
    """
    try:
        from stocks.models import DelistedStock

        return {
            item.code
            for item in DelistedStock.objects.filter(
                status=DelistedStock.STATUS_CONFIRMED
            )
        }
    except Exception as exc:  # noqa: BLE001
        logger.warning("[巡检] 读取退市登记表失败，退市解释未生效: %s", exc)
        return set()


def _load_suspension_map(
    window_start: Optional[date],
    latest_open: Optional[date],
    codes: Optional[List[str]] = None,
) -> Dict[str, Dict[date, str]]:
    """一次载入窗口内的停牌解释 ``{code: {trade_date: source}}``。

    巡检热路径必须零网络、零逐股查询：这里只有两条 SQLite 查询，之后全在内存
    里比对。2026-11-08 起分两类证据：

    - ``StockSuspension``：确认停牌事实（新浪观测 / 东财公告 / 人工），强证据；
    - ``StockDailyGap``：日线中间缺口，标成 ``inferred_gap`` 弱证据，只用来
      把「疑似停牌」和真漏洞区分开，**不参与下载跳过**。

    同一 ``(code, day)`` 两类都命中时确认事实优先。
    """
    from stocks.models import StockDailyGap, StockSuspension

    code_set = set(codes) if codes is not None else None
    out: Dict[str, Dict[date, str]] = {}
    try:
        qs = StockSuspension.objects.filter(
            source__in=StockSuspension.CONFIRMED_SOURCES,
        )
        if window_start:
            qs = qs.filter(trade_date__gte=window_start)
        if latest_open:
            qs = qs.filter(trade_date__lte=latest_open)
        for code, day, source in qs.values_list('code', 'trade_date', 'source'):
            code = str(code)
            if code_set is not None and code not in code_set:
                continue
            out.setdefault(code, {})[day] = source
    except Exception as exc:  # noqa: BLE001
        logger.warning("[巡检] 读取确认停牌事实失败，停牌解释未生效: %s", exc)
        # 不能提前 return：弱证据分支仍要独立尝试。否则主表一次查询抖动
        # 会把整轮巡检的停牌解释全部清空，所有缺失交易日都被报成 date_gap。
        # 这里保持 out 现状（此时为空），继续走下面的独立兜底。

    # 缺口表是弱证据，单独兜底：它失败不能连累上面已经加载好的确认事实。
    # 否则一次 SQLite 抖动就会把几千个真实停牌日全部误报成 date_gap
    # （「停牌的数据被判成缺数据」正是这里最怕出现的回归）。
    try:
        gaps = StockDailyGap.objects.all()
        if window_start:
            gaps = gaps.filter(trade_date__gte=window_start)
        if latest_open:
            gaps = gaps.filter(trade_date__lte=latest_open)
        for code, day in gaps.values_list('code', 'trade_date'):
            code = str(code)
            if code_set is not None and code not in code_set:
                continue
            out.setdefault(code, {}).setdefault(day, 'inferred_gap')
    except Exception as exc:  # noqa: BLE001
        logger.warning("[巡检] 读取行情缺口登记失败，弱解释未生效: %s", exc)
    return out


def _lookup_suspension_days(code: str, days) -> Dict[date, str]:
    """按需补查某只股票指定日期的停牌来源。

    历史缺口可能早于预加载窗口（3 年），逐股按日期查走 ``(code, trade_date)``
    索引，每次只回传命中的几行，不必把几十万行历史事实常驻内存。
    SQLite 的绑定参数上限是 999，这里按 400 一批切开。
    """
    from stocks.models import StockDailyGap, StockSuspension

    found: Dict[date, str] = {}
    ordered = list(days or ())
    for start in range(0, len(ordered), 400):
        chunk = ordered[start:start + 400]
        # 确认事实与弱证据各自独立兜底：任一条查询失败都不能连累另一条，
        # 更不能让「已加载的确认事实」被清掉。
        try:
            found.update(
                StockSuspension.objects
                .filter(code=code, trade_date__in=chunk,
                        source__in=StockSuspension.CONFIRMED_SOURCES)
                .values_list('trade_date', 'source')
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("[巡检] 补查确认停牌事实失败 code=%s: %s", code, exc)
        # 缺口表是弱证据；只在确认事实没命中时补上。它失败不影响已确认事实。
        try:
            for day in (
                StockDailyGap.objects
                .filter(code=code, trade_date__in=chunk)
                .values_list('trade_date', flat=True)
            ):
                found.setdefault(day, 'inferred_gap')
        except Exception as exc:  # noqa: BLE001
            logger.warning("[巡检] 补查行情缺口登记失败 code=%s: %s", code, exc)
    return found


def _trailing_days(calendar: Optional[Dict], after: Optional[date],
                   latest_open: Optional[date]) -> Optional[List[date]]:
    """返回 ``(after, latest_open]`` 内的开市日；日历不可用时返回 None。"""
    if not calendar or after is None or latest_open is None:
        return None
    return sorted(
        day for day, is_open in calendar.items()
        if is_open and after < day <= latest_open
    )


def _explained_severity(sources) -> str:
    """按证据强度判定已解释项的严重度：**全强才降级**。

    旧实现用 ``any(...)``：一组日期里只要有 1 天是公告确认，其余几百天行情
    缺口弱推断就跟着被判 ``info``，整条消息写成「均为停牌…属预期」，把真实
    数据漏洞伪装成预期现象。这里改成「只要掺进一条弱证据，整组保留 warning」，
    与 ``_gap_issues()`` 的逐日拆组互为兜底。
    """
    items = list(sources or ())
    if items and all(source in STRONG_SOURCES for source in items):
        return SEVERITY_INFO
    return SEVERITY_WARNING


def _source_text(sources) -> str:
    """把证据来源拼成可读文本，例如「实时快照/无成交名单」。"""
    labels = [SOURCE_LABELS.get(source, str(source)) for source in sources or ()]
    return '/'.join(labels)


def _date_span(dates) -> str:
    """把日期列表压成「首 ~ 尾」或短列表，避免 finding 消息过长。"""
    ordered = sorted(str(day) for day in dates or ())
    if not ordered:
        return ''
    if len(ordered) == 1:
        return ordered[0]
    if len(ordered) <= 3:
        return '、'.join(ordered)
    return f'{ordered[0]} ~ {ordered[-1]}'


def _gap_issues(missing_dates: List[str],
                suspended: Dict[date, str]) -> List[dict]:
    """逐日判定，把缺失交易日拆成「真缺口 / 强证据 / 弱证据」三类 issue。

    强弱证据必须分开成组：旧实现把整组 sources 取并集交给
    ``_explained_severity()``，只要组内掺进 1 天公告确认，其余几百天行情缺口
    弱推断就一起被写成「均为停牌…属预期」。现在强证据组写「属预期 / 已排除」，
    弱证据组写「疑似停牌…待核实」，两条都用 ``suspended_gap`` code，补数链路与
    前端遍历逻辑不用改。
    """
    if not missing_dates:
        return []
    remaining: List[str] = []
    strong: List[str] = []
    weak: List[str] = []
    for text in missing_dates:
        source = suspended.get(_as_date(text))
        if source is None:
            remaining.append(text)
        elif source in STRONG_SOURCES:
            strong.append(text)
        else:
            weak.append(text)

    issues: List[dict] = []
    if remaining:
        issues.append({
            'code': 'date_gap',
            'message': f'缺失交易日 {len(remaining)} 天',
            'dates': remaining,
        })
    for dates, is_strong in ((strong, True), (weak, False)):
        if not dates:
            continue
        sources = sorted({suspended[_as_date(text)] for text in dates})
        detail = f'（{_source_text(sources)}：{_date_span(dates)}）'
        if is_strong:
            message = (
                f'缺失的 {len(dates)} 天均为停牌{detail}，属预期'
                if not remaining
                else f'另有 {len(dates)} 天为停牌{detail}，已排除'
            )
        else:
            # 只有前后日线包夹，分不清「停牌」和「数据源漏数」，不能说属预期
            message = (
                f'缺失的 {len(dates)} 天疑似停牌（行情缺口）{detail}，待核实'
                if not remaining
                else f'另有 {len(dates)} 天疑似停牌（行情缺口）{detail}，待核实'
            )
        issues.append({
            'code': 'suspended_gap',
            'message': message,
            'dates': dates,
            'sources': sources,
            'evidence_level': 'strong' if is_strong else 'weak',
        })
    return issues


def _resolve_status(issues: List[dict], *, is_delisted: bool = False,
                    fallback: str = STATUS_PARTIAL) -> tuple:
    """根据 issues 判定 finding 的状态与严重度。

    只有「剩下的问题全部能被停牌/退市解释」才降级为已解释；退市股若还留着真
    缺口（``date_gap``），仍然是警告——退市只解释「以后没数据」，不解释历史漏洞。
    """
    failed_codes = {'bad_price', 'bad_range', 'bad_trade', 'bad_open', 'bad_close'}
    if any(issue['code'] in failed_codes for issue in issues):
        return fallback, SEVERITY_FAILED
    if issues and all(issue['code'] in EXPLAINED_ISSUE_CODES for issue in issues):
        if is_delisted or any(
            str(issue['code']).startswith('delisted_') for issue in issues
        ):
            return STATUS_DELISTED, SEVERITY_INFO
        sources = [
            source
            for issue in issues
            for source in (issue.get('sources') or [])
        ]
        return STATUS_SUSPENDED, _explained_severity(sources)
    return fallback, SEVERITY_WARNING


def _suspension_coverage(calendar: Optional[Dict], window_start: Optional[date],
                         latest_open: Optional[date]) -> dict:
    """统计窗口内停牌事实的覆盖天数，说明「已解释」有多可信。"""
    if not calendar or not window_start or not latest_open:
        return {}
    from stocks.models import StockSuspensionSyncRun

    days = {
        day for day, is_open in calendar.items()
        if is_open and window_start <= day <= latest_open
    }
    if not days:
        return {}
    try:
        rows = (
            StockSuspensionSyncRun.objects
            .filter(
                status=StockSuspensionSyncRun.STATUS_SUCCESS,
                trade_date__gte=window_start,
                trade_date__lte=latest_open,
            )
            .values_list('trade_date', 'source')
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("[巡检] 读取停牌覆盖记录失败: %s", exc)
        return {}
    observed, inferred = set(), set()
    for day, source in rows:
        if source == StockSuspensionSyncRun.SOURCE_SINA:
            observed.add(day)
        elif source == StockSuspensionSyncRun.SOURCE_INFERRED:
            inferred.add(day)
        # eastmoney_tfp 的覆盖记录是「全表回填水位线」一条汇总记录，
        # 不是逐日采集覆盖，故不参与这里的逐日统计。
    observed &= days
    inferred = (inferred & days) - observed
    return {
        'observed': len(observed),
        'inferred': len(inferred),
        'missing': len(days - observed - inferred),
    }


def _check_one(conn, code: str, name: str, calendar: Optional[Dict],
               latest_open: Optional[date],
               suspension_map: Optional[Dict[str, Dict[date, str]]] = None,
               delisted: Optional[set] = None) -> Optional[dict]:
    """检查单只股票，返回 finding dict；无问题时返回 None。

    注意：`stock_daily` 是 `ReplacingMergeTree(_version)`，物理表在后台合并前，
    同一 `(code, date)` 可能有多版本行。所有读取都加 `FINAL` 取**逻辑行**，
    否则会把未合并的历史版本当成真实数据（记录数虚高、值域误报）。
    """
    issues = []
    suspended = (suspension_map or {}).get(code) or {}
    is_delisted = code in (delisted or set())

    # 记录数与日期范围（FINAL：按 (code,date) 去重后的逻辑行）
    result = conn.execute(
        "SELECT COUNT(*), MIN(date), MAX(date) FROM stock_daily FINAL "
        "WHERE code = %(code)s AND toDate(date) >= toDate(%(min_scan_date)s)",
        {"code": code, "min_scan_date": MIN_SCAN_DATE.isoformat()},
    )
    count = int(result[0][0]) if result else 0

    if count == 0:
        if is_delisted:
            return {
                'code': code,
                'name': name,
                'status': STATUS_DELISTED,
                'severity': SEVERITY_INFO,
                'total_records': 0,
                'last_date': '',
                'issues': [{
                    'code': 'delisted_no_data',
                    'message': '已确认退市，没有日数据属预期',
                }],
            }
        if suspended:
            sources = sorted(set(suspended.values()))
            detail = f'（{_source_text(sources)}：{_date_span(suspended)}）'
            return {
                'code': code,
                'name': name,
                'status': STATUS_SUSPENDED,
                'severity': _explained_severity(sources),
                'total_records': 0,
                'last_date': '',
                'issues': [{
                    'code': 'suspended_no_data',
                    'message': (
                        f'窗口内停牌 {len(suspended)} 天{detail}，没有日数据属预期'
                        if _explained_severity(sources) == SEVERITY_INFO
                        else f'窗口内疑似停牌 {len(suspended)} 天{detail}，没有日数据'
                    ),
                    'suspended_days': len(suspended),
                    'last_suspended': max(suspended).isoformat(),
                    'sources': sources,
                }],
            }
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
            trailing = _trailing_days(calendar, max_day, latest_open)
            covered = (
                bool(trailing) and all(day in suspended for day in trailing)
                if trailing is not None
                else latest_open in suspended
            )
            if is_delisted:
                issues.append({
                    'code': 'delisted_stale',
                    'message': f'已确认退市，最近数据日期为 {last_date_str}',
                    'lag_days': lag,
                })
            elif covered:
                trailing_sources = sorted({
                    suspended[day] for day in (trailing or []) if day in suspended
                })
                label = (
                    '停牌'
                    if _explained_severity(trailing_sources) == SEVERITY_INFO
                    else '疑似停牌（弱推断）'
                )
                detail = (
                    f'（{_source_text(trailing_sources)}：'
                    f'{_date_span(trailing or [])}）'
                )
                issues.append({
                    'code': 'suspended_stale',
                    'message': (
                        f'此后连续{label}{detail}至最新交易日，'
                        f'最近数据日期为 {last_date_str}'
                    ),
                    'lag_days': lag,
                    'dates': [day.isoformat() for day in (trailing or [])],
                    'sources': trailing_sources,
                })
            else:
                issues.append({
                    'code': 'stale',
                    'message': f'数据更新不及时，最近数据日期为 {last_date_str}',
                    'lag_days': lag,
                })

    # 连续性
    days_result = conn.execute(
        "SELECT DISTINCT CAST(date AS DATE) AS date FROM stock_daily FINAL "
        "WHERE code = %(code)s AND toDate(date) >= toDate(%(min_scan_date)s) "
        "ORDER BY date",
        {"code": code, "min_scan_date": MIN_SCAN_DATE.isoformat()},
    )
    missing_dates = _find_missing_dates(_normalize_days(days_result), calendar)
    issues.extend(_gap_issues(missing_dates, suspended))

    # 值域/逻辑：一次聚合查询覆盖多种异常（FINAL：只看逻辑行）
    qa = conn.execute(
        """SELECT
             countIf(open <= 0 OR close <= 0 OR high <= 0 OR low <= 0) AS bad_price,
             countIf(high < low) AS bad_range,
             countIf(volume < 0 OR amount < 0) AS bad_trade,
             countIf(open < low OR open > high) AS bad_open,
             countIf(close < low OR close > high) AS bad_close
           FROM stock_daily FINAL WHERE code = %(code)s "
           "AND toDate(date) >= toDate(%(min_scan_date)s)""",
        {"code": code, "min_scan_date": MIN_SCAN_DATE.isoformat()},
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

    status, severity = _resolve_status(issues, is_delisted=is_delisted)

    return {
        'code': code,
        'name': name,
        'status': status,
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
    return f"""SELECT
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
          AND toDate(date) >= toDate('{MIN_SCAN_DATE.isoformat()}')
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
              AND toDate(date) >= toDate('{MIN_SCAN_DATE.isoformat()}')
        )
        GROUP BY code
    )"""


def _check_batch(conn, codes: List[str], name_map: Dict[str, str],
                 calendar: Optional[Dict], latest_open: Optional[date],
                 suspension_map: Optional[Dict[str, Dict[date, str]]] = None,
                 delisted: Optional[set] = None,
                 suspension_lookup=None) -> List[dict]:
    """批量检查一组股票，返回有问题的 finding。

    与逐股检查保持同一口径：记录数、最新日期、缺失交易日和五类值域指标
    都从批量结果构造；没有返回行的股票视为没有数据。

    ``suspension_lookup(code, days)`` 用于补查早于预加载窗口的停牌证据：历史
    缺口可能落在 3 年窗口之外，全局预加载不覆盖，又不能为此常驻几十万行。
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
        suspended = (suspension_map or {}).get(code) or {}
        is_delisted = code in (delisted or set())
        row = stats.get(code)
        if row is None:
            if is_delisted:
                findings.append({
                    'code': code,
                    'name': name,
                    'status': STATUS_DELISTED,
                    'severity': SEVERITY_INFO,
                    'total_records': 0,
                    'last_date': '',
                    'issues': [{
                        'code': 'delisted_no_data',
                        'message': '已确认退市，没有日数据属预期',
                    }],
                })
            elif suspended:
                sources = sorted(set(suspended.values()))
                detail = f'（{_source_text(sources)}：{_date_span(suspended)}）'
                findings.append({
                    'code': code,
                    'name': name,
                    'status': STATUS_SUSPENDED,
                    'severity': _explained_severity(sources),
                    'total_records': 0,
                    'last_date': '',
                    'issues': [{
                        'code': 'suspended_no_data',
                        'message': (
                            f'窗口内停牌 {len(suspended)} 天{detail}，没有日数据属预期'
                            if _explained_severity(sources) == SEVERITY_INFO
                            else f'窗口内疑似停牌 {len(suspended)} 天{detail}，没有日数据'
                        ),
                        'suspended_days': len(suspended),
                        'last_suspended': max(suspended).isoformat(),
                        'sources': sources,
                    }],
                })
            else:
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
                trailing = _trailing_days(calendar, max_day, latest_open)
                covered = (
                    bool(trailing) and all(day in suspended for day in trailing)
                    if trailing is not None
                    else latest_open in suspended
                )
                if is_delisted:
                    issues.append({
                        'code': 'delisted_stale',
                        'message': f'已确认退市，最近数据日期为 {last_date_str}',
                        'lag_days': lag,
                    })
                elif covered:
                    trailing_sources = sorted({
                        suspended[day] for day in (trailing or []) if day in suspended
                    })
                    label = (
                        '停牌'
                        if _explained_severity(trailing_sources) == SEVERITY_INFO
                        else '疑似停牌（弱推断）'
                    )
                    detail = (
                        f'（{_source_text(trailing_sources)}：'
                        f'{_date_span(trailing or [])}）'
                    )
                    issues.append({
                        'code': 'suspended_stale',
                        'message': (
                            f'此后连续{label}{detail}至最新交易日，'
                            f'最近数据日期为 {last_date_str}'
                        ),
                        'lag_days': lag,
                        'dates': [day.isoformat() for day in (trailing or [])],
                        'sources': trailing_sources,
                    })
                else:
                    issues.append({
                        'code': 'stale',
                        'message': f'数据更新不及时，最近数据日期为 {last_date_str}',
                        'lag_days': lag,
                    })

        missing_dates = _missing_dates_from_gaps(gaps_by_code.get(code), calendar)
        if missing_dates and suspension_lookup is not None:
            unknown = [
                day for day in (_as_date(text) for text in missing_dates)
                if day is not None and day not in suspended
            ]
            if unknown:
                try:
                    suspended = {**suspended, **(suspension_lookup(code, unknown) or {})}
                except Exception as exc:  # noqa: BLE001
                    logger.warning("[巡检] 补查停牌证据失败 code=%s: %s", code, exc)
        issues.extend(_gap_issues(missing_dates, suspended))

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

        status, severity = _resolve_status(issues, is_delisted=is_delisted)
        findings.append({
            'code': code,
            'name': name,
            'status': status,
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


def _batch_error_text(exc: BaseException, limit: int = 300) -> str:
    """把批次异常压成一行可读文本，供主线程写入失败原因。

    批次在线程池里执行，异常对象不方便跨线程传递；原先只写日志、丢弃文本，
    主线程只知道「这一批错了」，却不知道是 ClickHouse 拒连还是 SQL 写错。
    ClickHouse 驱动的异常字符串常带换行，这里压成单行并截断，避免把大段堆栈
    塞进 ``IntegrityRun.summary``。
    """
    text = ' '.join(str(exc).split())
    name = type(exc).__name__
    if not text:
        return name
    if text.startswith(name):
        return text[:limit]
    return f'{name}: {text}'[:limit]


def scan_failure_reason(errors, checked, samples=None) -> str:
    """把「巡检没跑成」转成可读的失败原因。

    这与「巡检发现了数据问题」是两回事：必须写明失败的检查数、首个错误原文
    和排查方向，否则明细表 0 条会被界面误读成「本次巡检没有发现问题」。
    """
    errors = int(errors or 0)
    checked = int(checked or 0)
    if errors:
        first = next(
            (str(sample).strip() for sample in (samples or []) if str(sample).strip()),
            '',
        )
        # 首个错误放在前面：界面会对长文本截断，原因不能被尾巴挤掉。
        parts = [f'检查执行失败 {errors}/{checked} 项']
        if first:
            parts.append(f'首个错误：{first}')
        parts.append('本次结果不可信，请检查数据源连接与服务端日志后重试')
        return '；'.join(parts)
    if checked == 0:
        return '巡检未产生任何检查结果，请查看服务端日志后重试'
    return '巡检未完成，请查看服务端日志后重试'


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
            'explained': 0,
            'errors': 0,
            'message': '正在准备数据',
            'started_at': started_at,
            'ended_at': None,
        })

    if not codes:
        failure_message = '股票列表为空，未执行巡检'
        logger.error('[巡检] %s', failure_message)
        finished = _finish_scan_state(IntegrityRun.STATUS_FAILED, failure_message)
        run.status = IntegrityRun.STATUS_FAILED
        run.finished = finished['ended_at']
        run.summary = merge_run_summary('', {
            'calendar_available': False,
            'dataset_checked': False,
            'dataset_issue_count': 0,
            'stage_timings': finished['stage_timings'],
            'final_stage': finished['stage'],
            'elapsed_seconds': int((finished['ended_at'] - started_at).total_seconds()),
            'failure_message': failure_message,
        })
        run.save(update_fields=['status', 'finished', 'summary'])
        with _ctrl['lock']:
            _ctrl['thread'] = None
        return

    calendar = None
    latest_open = None
    dataset_finding = None
    suspension_map: Dict[str, Dict[date, str]] = {}
    delisted_codes: set = set()
    suspension_coverage: dict = {}
    counters = {
        'checked': 0, 'passed': 0, 'warning': 0, 'failed': 0,
        'explained': 0, 'suspended': 0, 'delisted': 0, 'errors': 0,
    }
    completed = False
    failure_message = None
    pending_findings: List[dict] = []
    # 主线程串行收集批次异常文本：第一个非空样本会写进 failure_message。
    batch_errors: List[str] = []
    FLUSH_BATCH = 200

    def scan_batch(batch: List[str]):
        """查询一个批次；异常由批次结果带回主线程，连错误文本一起计数。

        返回 ``(batch, findings, errored, skipped, error_text)``。``error_text``
        必须回传：批量线程里只有日志，主线程原先只能记「这批错了」，落库时
        得不到任何原因，界面就成了「运行失败但啥都看不到」。
        """
        if _ctrl['stop_event'].is_set():
            return batch, [], False, True, None
        conn = None
        try:
            conn = get_conn()
            findings = _check_batch(
                conn, batch, name_map, calendar, latest_open,
                suspension_map, delisted_codes, _lookup_suspension_days,
            )
            return batch, findings, False, False, None
        except Exception as exc:
            logger.error("[巡检] 检查批次 %s 失败: %s", batch[:1], exc)
            return batch, [], True, False, _batch_error_text(exc)
        finally:
            if conn:
                put_conn(conn)
            # 批量线程里按需查过 SQLite（历史停牌证据），用完即关，
            # 避免反复巡检在同一批工作线程上累积连接。
            try:
                from django.db import connections

                connections.close_all()
            except Exception as exc:  # noqa: BLE001
                logger.warning("[巡检] 关闭线程数据库连接失败: %s", exc)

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
        # 停牌/退市证据一次预加载：之后的逐股判定全部在内存里完成，不碰网络。
        window_start = (
            latest_open - timedelta(days=SUSPENSION_LOOKBACK_DAYS)
            if latest_open else None
        )
        suspension_map = _load_suspension_map(window_start, latest_open, codes)
        delisted_codes = _load_delisted_codes()
        suspension_coverage = _suspension_coverage(
            calendar, window_start, latest_open,
        )
        logger.info(
            "[巡检] 停牌证据 code=%d 天=%d 退市=%d 覆盖=%s",
            len(suspension_map),
            sum(len(days) for days in suspension_map.values()),
            len(delisted_codes),
            suspension_coverage or '不可用',
        )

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
                    batch, findings, errored, skipped, error_text = future.result()
                except Exception as exc:
                    logger.error("[巡检] 批量检查结果异常: %s", exc)
                    batch = futures[future]
                    findings = []
                    errored = True
                    skipped = False
                    error_text = _batch_error_text(exc)

                if skipped:
                    interrupted = True
                    continue

                if errored and error_text:
                    batch_errors.append(error_text)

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
                            elif finding.get('severity') == SEVERITY_INFO:
                                counters['explained'] += 1
                                if finding.get('status') == STATUS_DELISTED:
                                    counters['delisted'] += 1
                                else:
                                    counters['suspended'] += 1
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

        # 错误比例过高、空跑或执行中断都会判 failed，但原先只有顶层异常才写
        # failure_message，于是 summary 是 null、界面只剩一句「运行失败」。
        # 这里统一兜底，把批次带回的错误原文写进本次运行。
        if failure_message is None and final_status_value == IntegrityRun.STATUS_FAILED:
            failure_message = scan_failure_reason(
                counters['errors'], counters['checked'], batch_errors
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
            finish_message = failure_message or '巡检运行失败'

        finished = _finish_scan_state(final_status_value, finish_message)
        run.refresh_from_db()
        run.status = final_status_value
        run.finished = finished['ended_at']
        run.checked = counters['checked']
        run.passed = counters['passed']
        run.warning = counters['warning']
        run.failed = counters['failed']
        run.explained = counters['explained']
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
            'explained': counters['explained'],
            'suspended': counters['suspended'],
            'delisted': counters['delisted'],
            'suspension_coverage': suspension_coverage,
            'stage_timings': finished['stage_timings'],
            'final_stage': finished['stage'],
            'elapsed_seconds': elapsed,
            'failure_message': failure_message,
        })
        run.save(update_fields=[
            'status', 'finished', 'checked', 'passed', 'warning', 'failed',
            'explained', 'errors', 'summary',
        ])

        with _ctrl['lock']:
            _ctrl['thread'] = None

        logger.info(
            "[巡检结束] run=%s status=%s stage=%s checked=%d passed=%d "
            "warning=%d failed=%d explained=%d errors=%d",
            run_id, final_status_value, finished['stage'], counters['checked'],
            counters['passed'], counters['warning'], counters['failed'],
            counters['explained'], counters['errors'],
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
        summary = json.loads(run.summary or '{}')
        failure_message = summary.get('failure_message')
        if failure_message:
            return f"failed: {failure_message}"
        return (f"{run.status}: checked={run.checked} passed={run.passed} "
                f"warning={run.warning} failed={run.failed} "
                f"explained={run.explained} errors={run.errors}")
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
