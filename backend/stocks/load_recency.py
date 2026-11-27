"""最近一次成功装载的时间：快照型数据集「到底刷没刷新」的唯一可靠信号。

复权因子这类快照表的 ``date`` 是业务日期而不是刷新日期：

* 股票 ``fq_factor`` 只存除权/分红事件点（600000 全历史只有 30 行，最后一条是
  2026-07-16 的分红），``max(date)`` 回答的是「最近一次除权发生在哪天」；
* ETF ``etf_fq_factor`` 虽是逐日行，但单只新 ETF 的补刷就能把全表 ``max(date)``
  拉新，掩盖其余上千只已经落后的情况。

所以「数据新不新鲜」改看 ``load_jobs`` 里最近一次 **completed** 的装载时间。
两个调度任务（股票因子、ETF 因子）和页面卡片共用这里的口径，避免各自演化。
"""

from typing import Optional

from django.utils import timezone


def last_completed_load(table_name: str):
    """返回 ``table_name`` 最近一次成功装载的结束时间；从未装载过时返回 None。

    ``ended_at`` 理论上 completed 都有，老记录可能为空，退回 ``updated_at``
    （auto_now，完成时就是最后一次写入时间）。
    """
    from stocks.models import LoadJob

    row = (LoadJob.objects
           .filter(table_name=table_name, status=LoadJob.STATUS_COMPLETED)
           .order_by('-updated_at')
           .values('ended_at', 'updated_at')
           .first())
    if not row:
        return None
    return row['ended_at'] or row['updated_at']


def days_since(value, now=None) -> Optional[int]:
    """按日历天计算 ``value`` 距今天数；``value`` 为空时返回 None。"""
    if value is None:
        return None
    now = now or timezone.now()
    return max(0, (now.date() - value.date()).days)
