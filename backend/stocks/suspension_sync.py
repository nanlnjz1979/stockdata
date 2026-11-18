"""停牌覆盖记录（``stock_suspension_sync_run``）的公共写入口。

单独成模块是为了断开循环依赖：15:20 的新浪采集、15:40 的东财历史回填、
离线缺口登记三条链路都要写覆盖记录，其中东财回填还会被新浪采集链路调用
做交叉校验。把写入口放在 ``stocks.tasks.stock_suspension`` 里会让两边互相
import。
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Optional

from django.utils import timezone

from stocks.models import StockSuspensionSyncRun

logger = logging.getLogger(__name__)


def next_attempt_no(trade_date, source: str) -> int:
    """同一交易日、同一覆盖来源的下一个尝试序号。"""
    latest = (
        StockSuspensionSyncRun.objects
        .filter(trade_date=trade_date, source=source)
        .order_by('-attempt_no')
        .values_list('attempt_no', flat=True)
        .first()
    )
    return int(latest or 0) + 1


def record_sync_run(
    *,
    trade_date,
    source: str,
    status: str,
    suspended_count: int = 0,
    inferred_gap_count: int = 0,
    inferred_no_trade_count: int = 0,
    started_at: Optional[datetime] = None,
    error_message: str = '',
) -> None:
    """写一条采集/回填覆盖记录；失败只记日志，不能反过来让采集本身失败。"""
    try:
        StockSuspensionSyncRun.objects.create(
            trade_date=trade_date,
            source=source,
            attempt_no=next_attempt_no(trade_date, source),
            status=status,
            suspended_count=suspended_count,
            inferred_gap_count=inferred_gap_count,
            inferred_no_trade_count=inferred_no_trade_count,
            started_at=started_at or timezone.now(),
            finished_at=timezone.now(),
            error_message=str(error_message or '')[:2000],
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning('[停牌覆盖] 写记录失败 date=%s source=%s: %s',
                       trade_date, source, exc)


# 兼容旧调用点（stocks.tasks.stock_suspension / stocks.daily_gap_backfill）
_record_sync_run = record_sync_run
_next_attempt_no = next_attempt_no
