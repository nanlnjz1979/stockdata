"""停牌名单采集与登记（新浪实时观测 + 东财公告交叉校验）。

## 职责边界

- **当天判定**：15:20 从新浪实时行情（``akshare.stock_zh_a_spot()``）识别
  当日零成交的股票，写进 ``StockSuspension`` 表；这是当天唯一的判定依据。
- **东财交叉校验**：同一次采集顺带拉东财 ``stock_tfp_em`` 在册事件，给当天
  事实补齐停牌原因 / 期限 / 预计复牌日，并记录两源差异。**不会**把东财代码
  加入当天停牌名单——东财是 T+1 快照（当天新停牌查不到），且含盘中停牌
  （当天有成交），直接拿它判停牌会让下载链路静默漏数。
- **历史补全**：走 ``stocks.eastmoney_suspension`` 的东财全表回填，见 15:40
  的 ``BACKFILL_STOCK_SUSPENSION``。
- **登记**：表里的事实供下载链路与巡检链路查询，回答「这只票今天停牌吗」。

## 失败语义

新浪采集失败**不覆盖**上一次的成功结果；东财拉取失败只降级（跳过交叉校验），
绝不影响当天名单。证据缺失宁可空着，也不能用半份数据把正常在市股票标成停牌。
"""

from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Callable, Dict, List, Optional

from django.db import transaction
from django.utils import timezone

from stocks import suspension
from stocks.models import StockSuspension, StockSuspensionSyncRun
from stocks.security_codes import infer_a_share_market
from stocks.suspension_sync import (
    next_attempt_no as _next_attempt_no,
    record_sync_run as _record_sync_run,
)
from stocks.trading_calendar import is_trading_day

logger = logging.getLogger(__name__)


def _today() -> date:
    now = timezone.now()
    if timezone.is_naive(now):
        return now.date()
    return timezone.localdate(now)


def _number(value) -> Optional[float]:
    try:
        if value is None or value == '':
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def _cross_check_eastmoney(
    *,
    trade_date: date,
    sina_codes: set,
    raw_events,
    live: bool,
) -> dict:
    """用东财在册事件给当天事实补字段、记录双源差异、写覆盖记录。

    ``raw_events`` 显式传入（哪怕是空列表）时表示「本次已有事件数据/明确不做
    校验」，不发网络请求；只有「真实调度且未注入」时才实时拉，失败静默降级。
    """
    from stocks import eastmoney_suspension as em

    checked = raw_events is not None or live
    events = list(raw_events) if raw_events is not None else (
        em.fetch_events_safe() if live else []
    )
    info: dict = {
        'checked': checked,
        'event_count': len(events),
        'active_count': 0,
        'only_eastmoney': [],
        'only_sina': [],
        'enriched': 0,
        'degraded': bool(live and raw_events is None and not events),
    }
    if not checked:
        return info

    active = em.active_events_for_day(events, trade_date)
    info['active_count'] = len(active)
    info['only_eastmoney'] = sorted(set(active) - set(sina_codes))
    info['only_sina'] = sorted(set(sina_codes) - set(active))

    if active:
        dirty = []
        rows = list(StockSuspension.objects.filter(
            trade_date=trade_date, code__in=list(active),
        ))
        for row in rows:
            event = active.get(row.code)
            if not event:
                continue
            changed = False
            pairs = (
                ('suspend_start', em._as_date(event.get('suspend_start'))),
                ('suspend_end', em._as_date(event.get('suspend_end'))),
                ('suspend_kind', str(event.get('suspend_kind') or '')[:32]),
                ('suspend_reason', str(event.get('suspend_reason') or '')[:128]),
                ('expected_resume', em._as_date(event.get('expected_resume'))),
            )
            for field, value in pairs:
                if value and not getattr(row, field, None):
                    setattr(row, field, value)
                    changed = True
            if not row.evidence_source:
                row.evidence_source = 'eastmoney_tfp'
                changed = True
            if changed:
                dirty.append(row)
        if dirty:
            StockSuspension.objects.bulk_update(
                dirty,
                ['suspend_start', 'suspend_end', 'suspend_kind',
                 'suspend_reason', 'expected_resume', 'evidence_source'],
                batch_size=200,
            )
        info['enriched'] = len(dirty)

    note = (
        f"eastmoney_cross_check: events={len(events)} active={len(active)} "
        f"only_eastmoney={len(info['only_eastmoney'])} "
        f"only_sina={len(info['only_sina'])} enriched={info['enriched']}"
    )
    _record_sync_run(
        trade_date=trade_date,
        source=StockSuspensionSyncRun.SOURCE_EASTMONEY_TFP,
        status=(StockSuspensionSyncRun.STATUS_SUCCESS if events
                else StockSuspensionSyncRun.STATUS_PARTIAL),
        suspended_count=len(active),
        started_at=timezone.now(),
        error_message=note[:2000],
    )
    if info['only_eastmoney']:
        logger.info(
            "[停牌采集] 东财在册但新浪当日有成交/未检出（不入库）date=%s codes=%s",
            trade_date, ','.join(info['only_eastmoney'][:30]),
        )
    return info


def collect_suspensions(
    trade_date: Optional[date] = None,
    fetch: Optional[Callable[[], object]] = None,
    eastmoney_events=None,
) -> dict:
    """采集并登记指定交易日的停牌名单。

    返回 ``{status, trade_date, suspended_count, codes, added, removed, error,
    eastmoney}``。

    ``fetch`` 是新浪实时行情注入口；测试/离线调用传了 ``fetch`` 时**不发东财
    网络请求**，只有真实调度（``fetch is None``）才做双源交叉校验。
    ``eastmoney_events`` 可显式注入东财事件列表用于校验逻辑测试。

    ``status`` 取值：

    - ``success``：采集成功且已写入；
    - ``failed``：数据源不可用，**不覆盖**已有数据；
    - ``skipped``：非交易日或日历不可用。
    """
    started_at = timezone.now()
    trade_date = trade_date or _today()

    try:
        trading = is_trading_day(trade_date)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[停牌采集] 交易日历不可用，跳过 date=%s error=%s", trade_date, exc)
        _record_sync_run(
            trade_date=trade_date,
            source=StockSuspensionSyncRun.SOURCE_SINA,
            status=StockSuspensionSyncRun.STATUS_SKIPPED,
            started_at=started_at,
            error_message=f'calendar_unavailable: {exc}',
        )
        return {
            'status': suspension.STATUS_SKIPPED,
            'trade_date': trade_date.isoformat(),
            'suspended_count': 0,
            'codes': [],
            'reason': 'calendar_unavailable',
            'error': str(exc),
        }
    if not trading:
        return {
            'status': suspension.STATUS_SKIPPED,
            'trade_date': trade_date.isoformat(),
            'suspended_count': 0,
            'codes': [],
            'reason': 'non_trading_day',
        }

    # 实时快照只能代表「现在」。拿今天的成交状态回填历史日会把停牌事实写错，
    # 历史停牌必须走离线回填，这里直接拒绝。
    if fetch is None and trade_date != _today():
        logger.warning(
            "[停牌采集] 拒绝用实时快照回填历史 date=%s today=%s",
            trade_date, _today(),
        )
        _record_sync_run(
            trade_date=trade_date,
            source=StockSuspensionSyncRun.SOURCE_SINA,
            status=StockSuspensionSyncRun.STATUS_SKIPPED,
            started_at=started_at,
            error_message='stale_snapshot',
        )
        return {
            'status': suspension.STATUS_SKIPPED,
            'trade_date': trade_date.isoformat(),
            'suspended_count': 0,
            'codes': [],
            'reason': 'stale_snapshot',
            'error': '实时行情只能采集当天，历史停牌请用回填任务',
        }

    try:
        quotes = suspension.fetch_sina_spot_quotes(fetch=fetch)
    except Exception as exc:  # noqa: BLE001
        logger.exception("[停牌采集] 新浪实时行情采集失败 date=%s", trade_date)
        _record_sync_run(
            trade_date=trade_date,
            source=StockSuspensionSyncRun.SOURCE_SINA,
            status=StockSuspensionSyncRun.STATUS_FAILED,
            started_at=started_at,
            error_message=str(exc),
        )
        return {
            'status': suspension.STATUS_FAILED,
            'trade_date': trade_date.isoformat(),
            'suspended_count': 0,
            'codes': [],
            'error': str(exc),
        }

    if not quotes:
        # 一次都没取到行情：数据源不可用，不能当成「今天没有停牌股」。
        logger.warning("[停牌采集] 新浪实时行情为空，保留既有名单 date=%s", trade_date)
        _record_sync_run(
            trade_date=trade_date,
            source=StockSuspensionSyncRun.SOURCE_SINA,
            status=StockSuspensionSyncRun.STATUS_FAILED,
            started_at=started_at,
            error_message='新浪实时行情为空',
        )
        return {
            'status': suspension.STATUS_FAILED,
            'trade_date': trade_date.isoformat(),
            'suspended_count': 0,
            'codes': [],
            'error': '新浪实时行情为空',
        }

    # 新浪偶尔返回行数正常、但所有成交字段均为 0 的失真快照。仅判断非空会把
    # 全市场误标为停牌并清空既有名单，因此至少要求一条记录有真实成交量或成交额。
    def _has_trade(quote) -> bool:
        for field in ('volume', 'amount'):
            try:
                if float(quote.get(field) or 0) > 0:
                    return True
            except (AttributeError, TypeError, ValueError):
                continue
        return False

    if not any(_has_trade(quote) for quote in quotes.values()):
        logger.warning("[停牌采集] 新浪实时行情无有效成交，保留既有名单 date=%s", trade_date)
        _record_sync_run(
            trade_date=trade_date,
            source=StockSuspensionSyncRun.SOURCE_SINA,
            status=StockSuspensionSyncRun.STATUS_FAILED,
            started_at=started_at,
            error_message='新浪实时行情快照无有效成交',
        )
        return {
            'status': suspension.STATUS_FAILED,
            'trade_date': trade_date.isoformat(),
            'suspended_count': 0,
            'codes': [],
            'error': '新浪实时行情快照无有效成交',
        }

    suspended = suspension.detect_suspended_codes(quotes)
    suspended = {
        code for code in suspended
        if infer_a_share_market(code) is not None
    }

    # 只写变化：同一天重采时，新增的插入、本链路登记过但已复牌的删除，
    # 未变化的行原样保留；其他交易日的记录永远不动（复牌不代表过去没停牌）。
    existing = {
        row.code: row.source
        for row in StockSuspension.objects.filter(trade_date=trade_date)
    }
    added_codes = suspended - set(existing)
    removed_codes = {
        code for code, source in existing.items()
        if source == StockSuspension.SOURCE_SINA and code not in suspended
    }

    rows = []
    for code in sorted(added_codes):
        quote = quotes.get(code) or {}
        market = (infer_a_share_market(code) or '').lower()
        rows.append(StockSuspension(
            trade_date=trade_date,
            market=market,
            code=code,
            name=str(quote.get('name') or '')[:64],
            prev_close=_number(quote.get('prev_close')),
            quote_time=str(quote.get('quote_time') or '')[:32],
            source=StockSuspension.SOURCE_SINA,
        ))

    with transaction.atomic():
        if rows:
            StockSuspension.objects.bulk_create(rows, ignore_conflicts=True)
        if removed_codes:
            StockSuspension.objects.filter(
                trade_date=trade_date, code__in=removed_codes,
            ).delete()

    _record_sync_run(
        trade_date=trade_date,
        source=StockSuspensionSyncRun.SOURCE_SINA,
        status=StockSuspensionSyncRun.STATUS_SUCCESS,
        suspended_count=len(suspended),
        started_at=started_at,
    )

    # 让进程内缓存与刚落库的事实一致，避免同一轮队列里出现两套判断。
    suspension.clear_cache()
    suspension.prime_cache(trade_date, suspended, 'registry')

    # 双源：东财在册事件只做交叉校验与字段补充，不改变当天判定结果。
    try:
        eastmoney_info = _cross_check_eastmoney(
            trade_date=trade_date,
            sina_codes=suspended,
            raw_events=eastmoney_events,
            live=fetch is None,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning('[停牌采集] 东财交叉校验异常，当天名单不受影响: %s', exc)
        eastmoney_info = {'checked': False, 'error': str(exc)}

    logger.info(
        "[停牌采集] 完成 date=%s 停牌 %d 只（新增 %d、复牌 %d）: %s",
        trade_date, len(suspended), len(added_codes), len(removed_codes),
        ','.join(sorted(suspended)) or '(无)',
    )
    return {
        'status': suspension.STATUS_SUCCESS,
        'trade_date': trade_date.isoformat(),
        'suspended_count': len(suspended),
        'codes': sorted(suspended),
        'added': sorted(added_codes),
        'removed': sorted(removed_codes),
        'eastmoney': eastmoney_info,
    }


def sync_stock_suspension_job(
    trade_date: Optional[date] = None,
    fetch: Optional[Callable[[], object]] = None,
) -> dict:
    """调度入口：采集当日停牌名单。"""
    result = collect_suspensions(trade_date=trade_date, fetch=fetch)
    if result['status'] == suspension.STATUS_FAILED:
        from stocks.notifications import send_alert

        send_alert(
            '停牌名单采集失败',
            f"{result.get('trade_date')} 停牌名单采集失败：{result.get('error')}",
            level='error',
        )
    return result


def suspended_codes_for_day(trade_date: Optional[date] = None) -> List[str]:
    """返回指定日期登记在册的停牌代码（只认确认来源）。"""
    day = trade_date or _today()
    return sorted(
        StockSuspension.objects.filter(
            trade_date=day,
            source__in=StockSuspension.CONFIRMED_SOURCES,
        ).values_list('code', flat=True)
    )
