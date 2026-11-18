"""历史日线缺口登记：把「中间缺一个交易日」记进 ``StockDailyGap``。

## 2026-11-08 改造：不再冒充停牌

15:40 的停牌历史回填已改为东方财富停复牌公告（见
``stocks.eastmoney_suspension``）。日线缺口是**弱证据**：真停牌和数据源漏数
在日线上长得一模一样，把它写进 ``StockSuspension`` 会让下载链路把正常在市
股票跳过、造成静默漏数。所以这条链路现在只登记到独立表 ``stock_daily_gap``，
供巡检解释行情缺口，**不挂日常调度**，需要时手工跑
``python manage.py backfill_daily_gaps``。

原有的 487,776 行历史缺口已由 0027 迁移搬到该表。

## 为什么按「代码批」而不是「日期批」

判断某天是不是中间缺口，必须同时看到它前一个和后一个有数据的交易日。按日期
切块会让缺口的两侧落到不同分块里，判不出来；按代码切块则一只票的整段历史
始终在同一批里，缺口两侧天然可见。

## 安全规则（宁可漏判，不可误判）

- **只推断中间缺口**：缺口日必须严格位于「前一个有数据的交易日」和「后一个
  有数据的交易日」之间。末尾之后没有数据仍然交给巡检的 ``stale`` 报出来，
  否则真漏数会被洗成「疑似停牌」而永远修不掉。
- **不在最新交易日推断**：当天行情往往还没抓完，推断会掩盖真问题；最新交易日
  只认 15:20 的观测。
- **无成交名单有成交即否决**：``StockNoTradeDaily`` 显示当天 ``volume > 0``，
  说明确实有成交，绝不登记缺口。
- **退市股不推断**：退市股永远没有行情，交给「退市」语义解释。
- **观测覆盖优先**：已有 ``sina_spot`` 观测的日期整日跳过；已存在的缺口记录
  不覆盖、不删除。

## 增量语义

- 观测覆盖（``sina_spot`` 成功）的日期直接跳过，那是权威事实。
- 缺口覆盖的日期仍然会重跑：一只票停牌三个月后才复牌，缺口在被登记之后的
  某一天才变成「中间缺口」。重跑是幂等的（唯一键 + ``ignore_conflicts``）。
- 覆盖记录（``StockSuspensionSyncRun``）每个日期只写一次成功记录，避免日常
  重跑把记录表撑爆。
"""

from __future__ import annotations

import json
import logging
from bisect import bisect_left
from datetime import date, datetime, timedelta
from typing import Dict, Iterable, List, Optional, Sequence, Set

from django.utils import timezone

from db.db_pool import get_conn, put_conn
from stocks.models import (
    DelistedStock,
    StockDailyGap,
    StockNoTradeDaily,
    StockSuspensionSyncRun,
)
from stocks.security_codes import infer_a_share_market, is_a_share_code
from stocks.suspension_sync import record_sync_run as _record_sync_run

logger = logging.getLogger(__name__)

# 每批股票数量：单批要装下这些票的完整日期序列，300 只约为数十万行，内存可控。
DEFAULT_CODE_BATCH_SIZE = 300
# 日常增量回填窗口（自然日）。窗口外的历史缺口由手工 ``--all`` 负责。
DEFAULT_INCREMENTAL_DAYS = 90


def _as_date(value) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return datetime.strptime(value.split()[0], '%Y-%m-%d').date()
        except ValueError:
            return None
    return None


def _calendar_days():
    """返回 (已发布日历, 投影区日期集合)。日历不可用时抛异常，由调用方降级。"""
    from stocks.trading_calendar import get_projected_days, get_published_calendar

    calendar = get_published_calendar()
    if not calendar:
        raise RuntimeError('交易日历为空')
    return calendar, set(get_projected_days())


def _latest_open_day(open_days: Sequence[date]) -> Optional[date]:
    if not open_days:
        return None
    from stocks.trading_calendar import resolve_reference_date

    return resolve_reference_date(datetime.now(), list(open_days), True)


def _resolve_window(
    start: Optional[date],
    end: Optional[date],
    days: Optional[int],
) -> Dict[str, object]:
    """把调用参数规整成回填窗口与目标日期。

    ``target_days`` 已经排除：非交易日、日历投影区、最新交易日。
    """
    calendar, projected = _calendar_days()
    open_days = sorted(
        day for day, is_open in calendar.items() if is_open and day not in projected
    )
    if not open_days:
        raise RuntimeError('交易日历中没有开市日')
    latest_open = _latest_open_day(open_days) or open_days[-1]

    resolved_end = _as_date(end) or latest_open
    if resolved_end > latest_open:
        resolved_end = latest_open
    if days:
        resolved_start = resolved_end - timedelta(days=max(1, int(days)))
    else:
        resolved_start = _as_date(start) or open_days[0]
    if resolved_end < resolved_start:
        resolved_start, resolved_end = resolved_end, resolved_start

    # 最新交易日只认观测：当天行情往往还没抓完，推断会把真缺口洗成停牌。
    target_days = [
        day for day in open_days
        if resolved_start <= day <= resolved_end and day < latest_open
    ]
    return {
        'latest_open': latest_open,
        'start': resolved_start,
        'end': resolved_end,
        'target_days': target_days,
    }


def _load_observed_days(start: date, end: date) -> Set[date]:
    """已有观测覆盖的日期（新浪快照成功过一次即为权威事实）。"""
    return set(
        StockSuspensionSyncRun.objects.filter(
            source=StockSuspensionSyncRun.SOURCE_SINA,
            status=StockSuspensionSyncRun.STATUS_SUCCESS,
            trade_date__gte=start,
            trade_date__lte=end,
        ).values_list('trade_date', flat=True)
    )


def _load_inferred_days(start: date, end: date) -> Set[date]:
    """已有推断覆盖的日期，用于避免重复写覆盖记录（不用于跳过推断）。"""
    return set(
        StockSuspensionSyncRun.objects.filter(
            source=StockSuspensionSyncRun.SOURCE_INFERRED,
            status=StockSuspensionSyncRun.STATUS_SUCCESS,
            trade_date__gte=start,
            trade_date__lte=end,
        ).values_list('trade_date', flat=True)
    )


def _load_delisted_codes() -> Set[str]:
    """已确认退市的代码：行情永远没有，交给退市语义，不做停牌推断。"""
    try:
        return {
            item.code
            for item in DelistedStock.objects.filter(
                status=DelistedStock.STATUS_CONFIRMED
            )
        }
    except Exception as exc:  # noqa: BLE001
        logger.warning("[缺口登记] 读取退市登记表失败，退市过滤未生效: %s", exc)
        return set()


def _load_a_share_codes(conn) -> List[str]:
    """从行情表取全部 A 股代码。

    用行情表自己的代码集合而不是 ``stock_info``：没有任何行情记录的代码本来
    就构不成「中间缺口」，且历史退市股可能已经不在基础信息表里。
    """
    rows = conn.execute("SELECT DISTINCT code FROM stock_daily") or []
    codes = {str(row[0]).strip() for row in rows if row and row[0]}
    return sorted(code for code in codes if is_a_share_code(code))


def _load_window_days(conn, codes: Sequence[str], start: date,
                      end: date) -> Dict[str, List[date]]:
    """取这批代码在窗口内的交易日序列（一次查询，按 code 归并）。"""
    sql = """
        SELECT code, arraySort(groupUniqArray(toDate(date))) AS days
        FROM stock_daily FINAL
        WHERE code IN %(codes)s AND date >= %(start)s AND date <= %(end)s
        GROUP BY code
    """
    rows = conn.execute(sql, {'codes': list(codes), 'start': start, 'end': end}) or []
    out: Dict[str, List[date]] = {}
    for row in rows:
        day_list = [_as_date(value) for value in (row[1] or [])]
        out[str(row[0])] = [day for day in day_list if day is not None]
    return out


def _load_edges(conn, codes: Sequence[str], start: date, end: date) -> tuple:
    """取窗口左右两侧最近的交易日。

    判断窗口首日的「前一个有数据的交易日」必须看窗口之外，所以单独取 max/min；
    只回传两个日期，传输量很小。
    """
    prev_sql = """
        SELECT code, max(toDate(date)) AS day
        FROM stock_daily FINAL
        WHERE code IN %(codes)s AND date < %(start)s
        GROUP BY code
    """
    next_sql = """
        SELECT code, min(toDate(date)) AS day
        FROM stock_daily FINAL
        WHERE code IN %(codes)s AND date > %(end)s
        GROUP BY code
    """
    prev_rows = conn.execute(prev_sql, {'codes': list(codes), 'start': start}) or []
    next_rows = conn.execute(next_sql, {'codes': list(codes), 'end': end}) or []
    prev_by_code = {
        str(row[0]): _as_date(row[1]) for row in prev_rows if _as_date(row[1])
    }
    next_by_code = {
        str(row[0]): _as_date(row[1]) for row in next_rows if _as_date(row[1])
    }
    return prev_by_code, next_by_code


def _load_no_trade(codes: Sequence[str], start: date, end: date) -> Dict[tuple, int]:
    """一次取回这批代码在窗口内的无成交名单事实：``{(code, day): volume}``。"""
    rows = (
        StockNoTradeDaily.objects
        .filter(code__in=list(codes), trade_date__gte=start, trade_date__lte=end)
        .values_list('code', 'trade_date', 'volume')
    )
    return {(str(code), day): int(volume or 0) for code, day, volume in rows}


def _existing_pairs(codes: Sequence[str], start: date, end: date) -> Set[tuple]:
    """窗口内已经登记过缺口的 ``(day, code)``，用于跳过已存在的行。"""
    rows = (
        StockDailyGap.objects
        .filter(code__in=list(codes), trade_date__gte=start, trade_date__lte=end)
        .values_list('trade_date', 'code')
    )
    return {(day, str(code)) for day, code in rows}


def _mid_gap_days(days: Sequence[date], target_days: Iterable[date]) -> List[tuple]:
    """返回该代码的中间缺口 ``[(day, prev_day, next_day), ...]``。

    ``days`` 是「窗口内交易日 + 窗口左右最近交易日」的升序序列，因此
    ``bisect_left`` 找到的左右邻居就是全历史口径下的真实邻居。
    """
    gaps: List[tuple] = []
    if len(days) < 2:
        return gaps
    for target in target_days:
        index = bisect_left(days, target)
        if index <= 0 or index >= len(days):
            continue
        if days[index] == target:
            continue
        gaps.append((target, days[index - 1], days[index]))
    return gaps


def _infer_batch(
    *,
    codes: Sequence[str],
    days_by_code: Dict[str, List[date]],
    prev_by_code: Dict[str, date],
    next_by_code: Dict[str, date],
    target_days: Sequence[date],
    no_trade: Dict[tuple, int],
    existing: Set[tuple],
) -> tuple:
    """推算一批股票在窗口内的行情缺口行。

    返回 ``(rows, stats)``：``rows`` 是待写入的 ``StockDailyGap``，
    ``stats`` 按日期累计 gap / no_trade / 已存在 / 被否决数量。
    缺口类型写在 ``evidence`` JSON 里，不再用 ``source`` 区分——这张表本来
    就没有任何一种证据足以判定「停牌」。
    """
    rows: List[StockDailyGap] = []
    stats: Dict[date, Dict[str, int]] = {
        day: {'gap': 0, 'no_trade': 0, 'existing': 0, 'vetoed': 0}
        for day in target_days
    }

    for code in codes:
        days = list(days_by_code.get(code) or [])
        prev_day = prev_by_code.get(code)
        next_day = next_by_code.get(code)
        if prev_day is not None:
            days.insert(0, prev_day)
        if next_day is not None:
            days.append(next_day)
        if len(days) < 2:
            continue

        for day, before, after in _mid_gap_days(days, target_days):
            volume = no_trade.get((code, day))
            if volume is not None and volume > 0:
                # 无成交名单显示当天有成交 → 不是停牌，绝不用缺口洗白真漏数。
                stats[day]['vetoed'] += 1
                continue
            if (day, code) in existing:
                stats[day]['existing'] += 1
                continue

            no_trade_day = volume is not None
            rows.append(StockDailyGap(
                trade_date=day,
                market=(infer_a_share_market(code) or '').lower(),
                code=code,
                evidence=json.dumps({
                    'prev_date': before.isoformat(),
                    'next_date': after.isoformat(),
                    'no_trade': no_trade_day,
                    'kind': 'no_trade' if no_trade_day else 'gap',
                }, ensure_ascii=False),
            ))
            stats[day]['no_trade' if no_trade_day else 'gap'] += 1

    return rows, stats


def _merge_stats(target: Dict[date, Dict[str, int]],
                 batch: Dict[date, Dict[str, int]]) -> None:
    for day, counts in batch.items():
        bucket = target.setdefault(
            day, {'gap': 0, 'no_trade': 0, 'existing': 0, 'vetoed': 0},
        )
        for key, value in counts.items():
            bucket[key] += value


def backfill_daily_gaps(
    start: Optional[date] = None,
    end: Optional[date] = None,
    *,
    days: Optional[int] = None,
    dry_run: bool = False,
    code_batch_size: int = DEFAULT_CODE_BATCH_SIZE,
    codes: Optional[Sequence[str]] = None,
) -> Dict[str, object]:
    """登记历史行情缺口（**不写停牌事实表**）。

    Args:
        start / end: 日期窗口；``end`` 缺省为最近交易日，``start`` 缺省为日历最早日。
        days: 以「最近 N 个自然日」代替 start（日常增量用）。
        dry_run: 只统计不写库。
        code_batch_size: 每批代码数。
        codes: 只处理指定代码（测试或定向修复用）。

    Returns:
        统计字典，含处理日期数、按来源写入数、跳过分类与状态。
    """
    started_at = timezone.now()
    window = _resolve_window(start, end, days)
    latest_open: date = window['latest_open']  # type: ignore[assignment]
    resolved_start: date = window['start']     # type: ignore[assignment]
    resolved_end: date = window['end']         # type: ignore[assignment]
    target_days: List[date] = list(window['target_days'])  # type: ignore[arg-type]

    observed_days = _load_observed_days(resolved_start, resolved_end)
    inferred_days = _load_inferred_days(resolved_start, resolved_end)
    working_days = [day for day in target_days if day not in observed_days]
    if not working_days:
        logger.info(
            "[缺口登记] 窗口内没有待推断日期 start=%s end=%s observed=%d",
            resolved_start, resolved_end, len(observed_days),
        )
        return {
            'status': 'skipped',
            'reason': 'no_pending_days',
            'start': resolved_start.isoformat(),
            'end': resolved_end.isoformat(),
            'latest_open': latest_open.isoformat(),
            'dates_total': len(target_days),
            'dates_processed': 0,
            'dates_observed_skipped': len(observed_days),
            'codes_scanned': 0,
            'skipped_delisted': 0,
            'skipped_non_stock': 0,
            'inserted': 0,
            'inferred_gap': 0,
            'inferred_no_trade': 0,
            'skipped_existing': 0,
            'skipped_vetoed': 0,
            'dry_run': bool(dry_run),
            'elapsed_seconds': 0,
        }

    delisted = _load_delisted_codes()
    conn = get_conn()
    totals: Dict[date, Dict[str, int]] = {}
    inserted = 0
    skipped_delisted = 0
    skipped_non_stock = 0
    codes_scanned = 0
    batch_size = max(1, int(code_batch_size or DEFAULT_CODE_BATCH_SIZE))
    try:
        universe = list(codes) if codes is not None else _load_a_share_codes(conn)
        batch_codes: List[str] = []
        for code in universe:
            code = str(code or '').strip()
            if not code:
                continue
            if code in delisted:
                skipped_delisted += 1
                continue
            if not is_a_share_code(code):
                skipped_non_stock += 1
                continue
            batch_codes.append(code)

        win_start, win_end = min(working_days), max(working_days)
        for offset in range(0, len(batch_codes), batch_size):
            batch = batch_codes[offset:offset + batch_size]
            codes_scanned += len(batch)
            days_by_code = _load_window_days(conn, batch, win_start, win_end)
            prev_by_code, next_by_code = _load_edges(conn, batch, win_start, win_end)
            no_trade = _load_no_trade(batch, win_start, win_end)
            existing = _existing_pairs(batch, win_start, win_end)
            rows, batch_stats = _infer_batch(
                codes=batch,
                days_by_code=days_by_code,
                prev_by_code=prev_by_code,
                next_by_code=next_by_code,
                target_days=working_days,
                no_trade=no_trade,
                existing=existing,
            )
            _merge_stats(totals, batch_stats)
            if rows:
                if not dry_run:
                    StockDailyGap.objects.bulk_create(rows, ignore_conflicts=True)
                inserted += len(rows)
            logger.info(
                "[缺口登记] 批次 %d/%d 代码=%d 推断=%d",
                offset // batch_size + 1,
                (len(batch_codes) + batch_size - 1) // batch_size,
                len(batch), len(rows),
            )
    finally:
        put_conn(conn)

    inferred_gap = sum(counts['gap'] for counts in totals.values())
    inferred_no_trade = sum(counts['no_trade'] for counts in totals.values())
    skipped_existing = sum(counts['existing'] for counts in totals.values())
    skipped_vetoed = sum(counts['vetoed'] for counts in totals.values())

    # 一只代码都没扫到（行情表空/全被过滤）时不能写覆盖记录：没有证据的日期
    # 一旦被记成「已推断」，以后增量就不会再补它了。
    if not dry_run and codes_scanned:
        for day in working_days:
            if day in inferred_days:
                # 覆盖记录每个日期只写一次；后续补出的行不再新增记录，避免
                # 日常重跑把 stock_suspension_sync_run 撑爆。
                continue
            counts = totals.get(day) or {}
            _record_sync_run(
                trade_date=day,
                source=StockSuspensionSyncRun.SOURCE_INFERRED,
                status=StockSuspensionSyncRun.STATUS_SUCCESS,
                suspended_count=counts.get('gap', 0) + counts.get('no_trade', 0),
                inferred_gap_count=counts.get('gap', 0),
                inferred_no_trade_count=counts.get('no_trade', 0),
                started_at=started_at,
            )

    elapsed = int((timezone.now() - started_at).total_seconds())
    logger.info(
        "[缺口登记] 完成 start=%s end=%s 日期=%d/%d 代码=%d 写入=%d "
        "缺口=%d 无成交=%d 已存在=%d 否决=%d 退市=%d",
        resolved_start, resolved_end, len(working_days), len(target_days),
        codes_scanned, inserted, inferred_gap, inferred_no_trade,
        skipped_existing, skipped_vetoed, skipped_delisted,
    )
    return {
        'status': 'success' if codes_scanned else 'skipped',
        **({'reason': 'no_codes'} if not codes_scanned else {}),
        'start': resolved_start.isoformat(),
        'end': resolved_end.isoformat(),
        'latest_open': latest_open.isoformat(),
        'dates_total': len(target_days),
        'dates_processed': len(working_days),
        'dates_observed_skipped': len(observed_days),
        'codes_scanned': codes_scanned,
        'skipped_delisted': skipped_delisted,
        'skipped_non_stock': skipped_non_stock,
        'inserted': inserted,
        'inferred_gap': inferred_gap,
        'inferred_no_trade': inferred_no_trade,
        'skipped_existing': skipped_existing,
        'skipped_vetoed': skipped_vetoed,
        'dry_run': bool(dry_run),
        'elapsed_seconds': elapsed,
    }


def backfill_daily_gap_job(days: int = DEFAULT_INCREMENTAL_DAYS) -> str:
    """手工调度入口：只登记最近 ``days`` 天的行情缺口（不挂内置计划）。"""
    try:
        stats = backfill_daily_gaps(days=days)
    except Exception as exc:  # noqa: BLE001
        logger.exception("[缺口登记] 定时任务异常")
        return f"failed: {exc}"
    return (
        f"{stats['status']}: dates={stats['dates_processed']}/{stats['dates_total']} "
        f"inserted={stats['inserted']} gap={stats['inferred_gap']} "
        f"no_trade={stats['inferred_no_trade']}"
    )
