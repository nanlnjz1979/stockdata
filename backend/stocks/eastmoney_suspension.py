"""东方财富停复牌公告：权威停牌事实的采集、展开与回填。

## 数据源口径（2026-11-08 实测）

``akshare.stock_tfp_em(date=...)`` 返回的是**当前在册的停复牌事件快照**，不是
「查某一天」的接口：

- ``date='20100101'`` 一次可拿到底层全表约 4310 个事件，最早 2012-02-22；
- ``date`` 换成任意历史日期，返回集合里依然含 2026 年的最新事件，所以**不能
  逐日循环重建历史**；
- 事件复牌后会从快照里消失，且没有公告日 / 更新时间字段，因此**不能靠每日
  累积来补历史**，只能一次拉全表并按交易日历展开；
- 实测 T+1 滞后：``date=20261108`` 时最新停牌时间只到 2026-11-03，
  ``date=20261106`` 时最新到 2026-11-05。

因此本模块只负责**历史权威事实**（``trade_date < 今天``）。当天是否停牌仍由
15:20 的新浪实时零成交观测判定，见 ``stocks.tasks.stock_suspension``。

## 为什么不把「盘中停牌」写进主表

``stock_suspension`` 的消费方是下载链路：命中即跳过当日抓取。东财事件里的
「盘中停牌 / 停牌半天 / 停牌一小时」当天仍有成交，把它们展开成日粒度事实会
让增量更新静默漏数。所以默认只纳入全天停牌（``连续停牌`` / ``停牌一天``），
其余只做统计、不入库。

## 一行一个事实

展开后一行 = 一只股票某一个交易日的确认停牌事实，唯一键
``(trade_date, code)``。事件级字段（起始日、截止日、原因、预计复牌日）冗余
挂在每一行上，便于直接回答「为什么停牌」。
"""

from __future__ import annotations

import csv
import json
import logging
import threading
import time
from bisect import bisect_left, bisect_right
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Dict, Iterable, List, Mapping, Optional, Sequence

from django.db import transaction
from django.utils import timezone

from stocks.security_codes import infer_a_share_market
from stocks.suspension_sync import record_sync_run

logger = logging.getLogger(__name__)

# 实测 date 参数取一个足够早的日期，可一次拿到东财底层全表事件
DEFAULT_QUERY_DATE = '20100101'
# 全天停牌：可以安全地让下载链路跳过当日抓取
FULL_DAY_KINDS = frozenset({'连续停牌', '停牌一天'})
# 盘中/半天/一小时停牌：当天有成交，不能进主表
INTRADAY_KINDS = frozenset({'盘中停牌', '停牌半天', '停牌一小时'})
# 单事件最多展开的交易日数，防超长停牌把一次回填撑爆
DEFAULT_MAX_SPAN = 400
# 日常增量回填窗口（自然日）
DEFAULT_INCREMENTAL_DAYS = 90

MARKET_LABELS = {
    '上交所主板': 'sh',
    '上交所科创板': 'sh',
    '上交所风险警示板': 'sh',
    '深交所主板': 'sz',
    '深交所创业板': 'sz',
    '深交所风险警示板': 'sz',
    '北京证券交易所': 'bj',
}

CSV_FACT_COLUMNS = (
    'trade_date', 'code', 'name', 'market', 'suspend_start', 'suspend_end',
    'expanded_until', 'suspend_kind', 'suspend_reason', 'expected_resume',
    'evidence_source',
)

# 15:20 采集与「生成核心增量任务」都会读东财在册事件。它是 T+1 快照，
# 一小时内重复拉没有意义；进程内缓存只为减少请求，不参与事实判定。
_EVENT_CACHE = {'at': 0.0, 'events': None}
_EVENT_CACHE_LOCK = threading.Lock()
EVENT_CACHE_TTL_SECONDS = 3600


def _as_date(value) -> Optional[date]:
    """把 pandas Timestamp / date / 字符串统一成 date；无法解析返回 None。"""
    if value is None:
        return None
    # pandas.NaT / float('nan')：与自身不相等，且 NaT 是 datetime 的子类，
    # 不先挡掉会走到 value.date() 再把 NaT 传下去，比较时抛 TypeError。
    try:
        if value != value:
            return None
    except (TypeError, ValueError):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text or text in ('NaT', 'nan', 'None', '0000-00-00'):
        return None
    try:
        return date.fromisoformat(text.split()[0][:10])
    except ValueError:
        return None


def valid_stock_code(code: str) -> bool:
    """东财停复牌公告里的代码本身就是股票代码，用 6 位数字校验即可。

    不能套 ``is_a_share_code``：那份白名单是为「行情 CSV 里混进债券」准备的，
    会把 B 股（200/201/900 开头）挡掉，而 B 股同样有权威停牌事实。
    """
    value = str(code or '').strip()
    return len(value) == 6 and value.isdigit()


def market_code(label: str, code: str) -> str:
    """把东财「所属市场」中文标签映射成库内 ``sh`` / ``sz`` / ``bj``。

    代码前缀推断作为兜底：标签新增或改字时仍能给出合法值；两者都判断不了
    时返回空串，由调用方丢弃该行（DB 层有 ``market`` CHECK 约束）。
    """
    mapped = MARKET_LABELS.get(str(label or '').strip(), '')
    if mapped:
        return mapped
    inferred = infer_a_share_market(code)
    return inferred.lower() if inferred else ''


def fetch_events(query_date: str = DEFAULT_QUERY_DATE) -> List[dict]:
    """拉东财停复牌事件全表并标准化成字典列表；失败直接抛错，不写半份结果。"""
    import akshare as ak

    frame = ak.stock_tfp_em(date=str(query_date))
    if frame is None or getattr(frame, 'empty', True):
        raise RuntimeError(f'东财停复牌接口返回空表 (date={query_date})')
    required = {
        '代码', '名称', '停牌时间', '停牌截止时间', '停牌期限',
        '停牌原因', '所属市场', '预计复牌时间',
    }
    missing = required - set(frame.columns)
    if missing:
        raise RuntimeError(f'东财接口字段变化，缺少: {sorted(missing)}')
    return [parse_event(record) for record in frame.to_dict('records')]


def fetch_events_cached(
    query_date: str = DEFAULT_QUERY_DATE,
    *,
    ttl: int = EVENT_CACHE_TTL_SECONDS,
    force: bool = False,
) -> List[dict]:
    """带进程内 TTL 缓存地拉东财全表；失败向上抛，由调用方决定降级。"""
    now = time.monotonic()
    with _EVENT_CACHE_LOCK:
        cached = _EVENT_CACHE['events']
        if (not force and cached is not None
                and now - float(_EVENT_CACHE['at']) < ttl):
            return list(cached)
    events = fetch_events(query_date)
    with _EVENT_CACHE_LOCK:
        _EVENT_CACHE['at'] = now
        _EVENT_CACHE['events'] = list(events)
    return events


def fetch_events_safe(query_date: str = DEFAULT_QUERY_DATE) -> List[dict]:
    """当天采集链路用：东财不可用一律降级成「没有权威事件」，绝不阻断主链路。"""
    try:
        return fetch_events_cached(query_date)
    except Exception as exc:  # noqa: BLE001
        logger.warning('[停牌] 东财在册事件拉取失败，本次跳过交叉校验: %s', exc)
        return []


def clear_event_cache() -> None:
    """清空东财事件缓存（测试与手工刷新用）。"""
    with _EVENT_CACHE_LOCK:
        _EVENT_CACHE['at'] = 0.0
        _EVENT_CACHE['events'] = None


def active_events_for_day(
    events: Iterable[Mapping],
    day: date,
    *,
    include_intraday: bool = False,
) -> Dict[str, dict]:
    """返回 ``day`` 当天仍处在公告停牌区间内的**全天停牌**事件 ``{code: event}``。

    只用于交叉校验与补事件字段，**不用于把代码加入当天停牌名单**：东财是
    T+1 在册快照，当天新停牌不在里面；反过来它含盘中停牌（当天有成交），
    直接用它判停牌会让下载链路静默漏数。
    """
    out: Dict[str, dict] = {}
    for event in events:
        code = str(event.get('code') or '').strip()
        kind = str(event.get('suspend_kind') or '').strip()
        start = _as_date(event.get('suspend_start'))
        end = _as_date(event.get('suspend_end')) or start
        if not code or start is None or end is None:
            continue
        if not include_intraday and (kind in INTRADAY_KINDS
                                    or kind not in FULL_DAY_KINDS):
            continue
        if start <= day <= end and code not in out:
            out[code] = dict(event)
    return out


def parse_event(record: Mapping) -> dict:
    """把东财一行事件标准化为内部字典。"""
    code = str(record.get('代码') or '').strip()
    start = _as_date(record.get('停牌时间'))
    end_raw = (
        _as_date(record.get('停牌截止时间'))
        or _as_date(record.get('预计复牌时间'))
        or start
    )
    if end_raw and start and end_raw < start:
        end_raw = start
    return {
        'code': code,
        'name': str(record.get('名称') or '').strip(),
        'market': str(record.get('所属市场') or '').strip(),
        'suspend_start': start,
        'suspend_end': end_raw,
        'suspend_kind': str(record.get('停牌期限') or '').strip(),
        'suspend_reason': str(record.get('停牌原因') or '').strip(),
        'expected_resume': _as_date(record.get('预计复牌时间')),
    }


def load_trading_days(start: date, end: date) -> List[date]:
    """从已发布交易日历取 ``[start, end]`` 内的开市日（升序）。

    走 ``stocks.trading_calendar`` 而不是直连 ClickHouse：日历模块自带缓存、
    投影区判定和「日历不可用要抛错」的语义，避免用工作日近似展开脏数据。
    """
    from stocks.trading_calendar import get_projected_days, get_published_calendar

    calendar = get_published_calendar()
    if not calendar:
        raise RuntimeError('交易日历为空，拒绝用工作日近似展开')
    projected = set(get_projected_days())
    days = sorted(
        day for day, is_open in calendar.items()
        if is_open and day not in projected and start <= day <= end
    )
    if not days:
        raise RuntimeError(f'{start} ~ {end} 内没有已发布的开市日')
    return days


def expand_events(
    events: Iterable[Mapping],
    trading_days: Sequence[date],
    window_start: date,
    window_end: date,
    *,
    max_span: int = DEFAULT_MAX_SPAN,
    include_intraday: bool = False,
) -> tuple:
    """把事件区间按交易日历展开成日粒度事实。

    返回 ``(records, stats)``。同一个 ``(trade_date, code)`` 只保留一条；
    起点落在非交易日时顺延到之后的第一个交易日。
    """
    day_list = [day for day in trading_days if window_start <= day <= window_end]
    iso_list = [day.isoformat() for day in day_list]
    stats: Dict[str, int] = {}
    seen: Dict[tuple, dict] = {}

    def bump(key: str, size: int = 1) -> None:
        stats[key] = stats.get(key, 0) + size

    for event in events:
        code = str(event.get('code') or '').strip()
        start = event.get('suspend_start') or _as_date(event.get('suspend_start'))
        if not code or start is None or not valid_stock_code(code):
            bump('skipped_bad_event')
            continue
        kind = str(event.get('suspend_kind') or '').strip()
        if not include_intraday and kind in INTRADAY_KINDS:
            bump('skipped_intraday')
            continue
        market = market_code(str(event.get('market') or ''), code)
        if not market:
            bump('skipped_bad_market')
            continue

        end_raw = event.get('suspend_end') or start
        end = min(end_raw, window_end)
        lo = bisect_left(iso_list, start.isoformat())
        hi = bisect_right(iso_list, end.isoformat())
        days = day_list[lo:hi]
        if not days and start <= window_end and lo < len(day_list):
            # 停牌起点落在非交易日（公告常在周末），顺延到之后第一个交易日；
            # 限制 4 天内，避免把「远早于窗口起点」的老事件错挂到窗口首日。
            candidate = day_list[lo]
            if candidate <= window_end and (candidate - start).days <= 4:
                days = [candidate]
        if not days:
            bump('skipped_out_of_window')
            continue
        if len(days) > max_span:
            bump('truncated_events')
            days = days[:max_span]

        bump('events_used')
        expanded_until = days[-1].isoformat()
        for day in days:
            key = (day.isoformat(), code)
            if key in seen:
                bump('duplicate_day_code')
                continue
            seen[key] = {
                'trade_date': day.isoformat(),
                'code': code,
                'name': str(event.get('name') or '')[:64],
                'market': market,
                'suspend_start': start.isoformat(),
                'suspend_end': end_raw.isoformat() if end_raw else '',
                'expanded_until': expanded_until,
                'suspend_kind': kind[:32],
                'suspend_reason': str(event.get('suspend_reason') or '')[:128],
                'expected_resume': (
                    event['expected_resume'].isoformat()
                    if event.get('expected_resume') else ''
                ),
                'evidence_source': 'eastmoney_tfp',
            }
    records = sorted(seen.values(), key=lambda r: (r['trade_date'], r['code']))
    stats['rows'] = len(records)
    return records, stats


def read_fact_csv(path, *, include_intraday: bool = False) -> tuple:
    """读取导出脚本产出的干净停牌 CSV，忽略末尾的对账列。

    返回 ``(records, stats)``；CSV 里的 ``db_status/db_source/db_evidence``
    是导出时与旧库的对账结果，不属于事实本身，导入时一律丢弃。
    """
    csv_path = Path(path)
    if not csv_path.exists():
        raise RuntimeError(f'CSV 不存在: {csv_path}')
    records: List[dict] = []
    stats: Dict[str, int] = {}
    with csv_path.open('r', encoding='utf-8-sig', newline='') as handle:
        reader = csv.DictReader(handle)
        missing = set(CSV_FACT_COLUMNS) - set(reader.fieldnames or ())
        if missing:
            raise RuntimeError(f'CSV 缺少字段: {sorted(missing)}')
        for raw in reader:
            kind = str(raw.get('suspend_kind') or '').strip()
            if not include_intraday and kind in INTRADAY_KINDS:
                stats['skipped_intraday'] = stats.get('skipped_intraday', 0) + 1
                continue
            code = str(raw.get('code') or '').strip()
            day = _as_date(raw.get('trade_date'))
            market = market_code(str(raw.get('market') or ''), code)
            if not code or day is None or not valid_stock_code(code) or not market:
                stats['skipped_bad_row'] = stats.get('skipped_bad_row', 0) + 1
                continue
            records.append({
                'trade_date': day.isoformat(),
                'code': code,
                'name': str(raw.get('name') or '')[:64],
                'market': market,
                'suspend_start': str(raw.get('suspend_start') or '')[:10],
                'suspend_end': str(raw.get('suspend_end') or '')[:10],
                'expanded_until': str(raw.get('expanded_until') or '')[:10],
                'suspend_kind': kind[:32],
                'suspend_reason': str(raw.get('suspend_reason') or '')[:128],
                'expected_resume': str(raw.get('expected_resume') or '')[:10],
                'evidence_source': str(raw.get('evidence_source') or 'eastmoney_tfp')[:32],
            })
    stats['rows'] = len(records)
    return records, stats


def upsert_records(records: Sequence[Mapping], *, dry_run: bool = False) -> dict:
    """把日粒度事实幂等写入 ``stock_suspension``。

    - 新 ``(trade_date, code)``：插入 ``source=eastmoney_tfp``；
    - 已有行（含 15:20 的 ``sina_spot`` 与人工登记）：**保留原 source 与观测
      字段**，只补齐事件级字段（原因、期限、预计复牌日等）；
    - 从不删除任何已有行，也不改写历史日期以外的记录。
    """
    from stocks.models import StockSuspension

    if not records:
        return {'inserted': 0, 'enriched': 0, 'unchanged': 0, 'total': 0}

    keys = [(r['trade_date'], r['code']) for r in records]
    existing: Dict[tuple, object] = {}
    # 按 trade_date 区间一次取回，避免 N 次单点查询
    days = [r['trade_date'] for r in records]
    qs = StockSuspension.objects.filter(
        trade_date__gte=min(days), trade_date__lte=max(days),
    ).only(
        'id', 'trade_date', 'code', 'source', 'evidence', 'suspend_start',
        'suspend_end', 'suspend_kind', 'suspend_reason', 'expected_resume',
    )
    for row in qs:
        existing[(row.trade_date.isoformat(), row.code)] = row

    by_key = {(r['trade_date'], r['code']): r for r in records}
    now = timezone.now()
    to_create: List[StockSuspension] = []
    to_update: List[StockSuspension] = []
    for key, record in by_key.items():
        payload = {
            'suspend_start': _as_date(record.get('suspend_start')),
            'suspend_end': _as_date(record.get('suspend_end')),
            'suspend_kind': record.get('suspend_kind') or '',
            'suspend_reason': record.get('suspend_reason') or '',
            'expected_resume': _as_date(record.get('expected_resume')),
            'evidence_source': record.get('evidence_source') or 'eastmoney_tfp',
        }
        row = existing.get(key)
        if row is None:
            to_create.append(StockSuspension(
                trade_date=_as_date(key[0]),
                code=key[1],
                market=record.get('market') or '',
                name=record.get('name') or '',
                source=StockSuspension.SOURCE_EASTMONEY_TFP,
                evidence=json.dumps(
                    {'expanded_until': record.get('expanded_until') or ''},
                    ensure_ascii=False,
                ),
                collected_at=now,
                **payload,
            ))
            continue
        changed = False
        for field, value in payload.items():
            if getattr(row, field, None) != value:
                setattr(row, field, value)
                changed = True
        evidence = json.dumps(
            {'expanded_until': record.get('expanded_until') or ''},
            ensure_ascii=False,
        )
        if row.evidence != evidence:
            row.evidence = evidence
            changed = True
        if changed:
            to_update.append(row)

    if not dry_run:
        with transaction.atomic():
            if to_create:
                StockSuspension.objects.bulk_create(
                    to_create, batch_size=500, ignore_conflicts=True,
                )
            if to_update:
                StockSuspension.objects.bulk_update(
                    to_update,
                    ['suspend_start', 'suspend_end', 'suspend_kind',
                     'suspend_reason', 'expected_resume', 'evidence_source',
                     'evidence'],
                    batch_size=500,
                )
    return {
        'inserted': len(to_create),
        'enriched': len(to_update),
        'unchanged': len(by_key) - len(to_create) - len(to_update),
        'total': len(by_key),
    }


def _record_coverage(records: Sequence[Mapping], stats: Mapping,
                     result: Mapping, *, source_label: str) -> None:
    """写一条 ``eastmoney_tfp`` 覆盖记录，作为权威源的水位线。

    ``trade_date`` 取本次导入事实的最新交易日；窗口、事件数、跳过数写在
    ``error_message``（成功时也用作备注），避免为 3500 个交易日各写一行。
    """
    if not records or result.get('total', 0) == 0:
        return
    latest = max(_as_date(r['trade_date']) for r in records)
    if latest is None:
        return
    note = (
        f'{source_label}: rows={result.get("total", 0)} '
        f'inserted={result.get("inserted", 0)} '
        f'enriched={result.get("enriched", 0)} '
        f'intraday_skipped={stats.get("skipped_intraday", 0)}'
    )
    record_sync_run(
        trade_date=latest,
        source='eastmoney_tfp',
        status='success',
        suspended_count=int(result.get('total', 0)),
        started_at=timezone.now(),
        error_message=note[:2000],
    )


def import_suspensions_csv(
    path,
    *,
    include_intraday: bool = False,
    dry_run: bool = False,
) -> dict:
    """用已导出的干净 CSV 填充停牌事实表（用户指定的一次性填库入口）。"""
    started = timezone.now()
    records, stats = read_fact_csv(path, include_intraday=include_intraday)
    result = upsert_records(records, dry_run=dry_run)
    if not dry_run:
        _record_coverage(records, stats, result, source_label='csv_import')
    return {
        'status': 'success',
        'source': 'csv',
        'path': str(Path(path).resolve()),
        'window_start': min((r['trade_date'] for r in records), default=''),
        'window_end': max((r['trade_date'] for r in records), default=''),
        'events_used': stats.get('events_used', 0),
        'skipped_intraday': stats.get('skipped_intraday', 0),
        'skipped_bad_row': stats.get('skipped_bad_row', 0),
        'rows': stats.get('rows', 0),
        'dry_run': bool(dry_run),
        'elapsed_seconds': int((timezone.now() - started).total_seconds()),
        **result,
    }


def backfill_suspensions(
    start: Optional[date] = None,
    end: Optional[date] = None,
    *,
    days: Optional[int] = None,
    dry_run: bool = False,
    query_date: str = DEFAULT_QUERY_DATE,
    include_intraday: bool = False,
    max_span: int = DEFAULT_MAX_SPAN,
    events: Optional[Sequence[Mapping]] = None,
    trading_days: Optional[Sequence[date]] = None,
) -> dict:
    """从东财停复牌公告补全**历史**停牌事实。

    东财是 T+1 在册快照，窗口终点固定不晚于「昨天」；当天是否停牌由 15:20
    的新浪观测负责，两条链路互不覆盖。

    ``events`` / ``trading_days`` 可注入，供离线测试与 CSV 复现使用。
    """
    started = timezone.now()
    now = timezone.now()
    today = now.date() if timezone.is_naive(now) else timezone.localdate(now)
    hard_end = today - timedelta(days=1)
    resolved_end = min(_as_date(end) or hard_end, hard_end)
    if days:
        resolved_start = resolved_end - timedelta(days=max(1, int(days)))
    else:
        resolved_start = _as_date(start) or date(2012, 1, 1)
    if resolved_end < resolved_start:
        return {
            'status': 'skipped', 'reason': 'window_before_today',
            'start': resolved_start.isoformat(), 'end': resolved_end.isoformat(),
            'rows': 0, 'inserted': 0, 'enriched': 0, 'unchanged': 0,
            'events_used': 0, 'skipped_intraday': 0, 'dry_run': bool(dry_run),
            'elapsed_seconds': 0,
        }

    src_events = list(events) if events is not None else fetch_events(query_date)
    src_days = (
        list(trading_days) if trading_days is not None
        else load_trading_days(date(1990, 12, 19), resolved_end)
    )
    records, stats = expand_events(
        src_events, src_days, resolved_start, resolved_end,
        max_span=max_span, include_intraday=include_intraday,
    )
    result = upsert_records(records, dry_run=dry_run)
    if not dry_run:
        _record_coverage(records, stats, result, source_label='eastmoney_tfp')
    logger.info(
        "[停牌回填] 东财窗口 %s ~ %s 事件=%d 事实=%d 新增=%d 补字段=%d 盘中跳过=%d",
        resolved_start, resolved_end, stats.get('events_used', 0),
        stats.get('rows', 0), result['inserted'], result['enriched'],
        stats.get('skipped_intraday', 0),
    )
    return {
        'status': 'success' if stats.get('events_used') else 'skipped',
        'source': 'eastmoney_tfp',
        'start': resolved_start.isoformat(),
        'end': resolved_end.isoformat(),
        'events_used': stats.get('events_used', 0),
        'skipped_intraday': stats.get('skipped_intraday', 0),
        'skipped_bad_event': stats.get('skipped_bad_event', 0),
        'skipped_bad_market': stats.get('skipped_bad_market', 0),
        'truncated_events': stats.get('truncated_events', 0),
        'rows': stats.get('rows', 0),
        'dry_run': bool(dry_run),
        'elapsed_seconds': int((timezone.now() - started).total_seconds()),
        **result,
    }


def backfill_suspension_job(days: int = DEFAULT_INCREMENTAL_DAYS) -> str:
    """调度入口：15:40 用东财公告补最近 ``days`` 天的历史权威事实。"""
    try:
        stats = backfill_suspensions(days=days)
    except Exception as exc:  # noqa: BLE001
        logger.exception('[停牌回填] 东财回填定时任务异常')
        return f'failed: {exc}'
    return (
        f"{stats['status']}: window={stats['start']}~{stats['end']} "
        f"events={stats['events_used']} rows={stats['rows']} "
        f"inserted={stats['inserted']} enriched={stats['enriched']}"
    )
