"""停牌名单接口。

供前端查看当日停牌股票、手工触发采集。停牌名单由 15:20 的定时计划从新浪
实时行情采集、并用东财在册事件交叉校验（见
``stocks.tasks.stock_suspension``），历史事实由 15:40 的东财回填补齐。
这里只做查询与手工重采的入口。
"""

from __future__ import annotations

import logging
from datetime import date

from django.utils import timezone
from rest_framework.response import Response
from rest_framework.views import APIView

from stocks.models import StockSuspension

logger = logging.getLogger(__name__)


def _today() -> date:
    now = timezone.now()
    if timezone.is_naive(now):
        return now.date()
    return timezone.localdate(now)


class SuspensionListView(APIView):
    """GET 当日（或指定日期）的停牌名单。

    查询参数：

    - ``trade_date``：``YYYY-MM-DD``，缺省为今天；
    - ``market``：``sh`` / ``sz`` / ``bj``，缺省为全部。

    返回 ``{success, trade_date, count, items[]}``，每项含 code/name/market/
    prev_close/quote_time。
    """

    def get(self, request):
        raw_date = (request.query_params.get('trade_date') or '').strip()
        if raw_date:
            try:
                trade_date = date.fromisoformat(raw_date)
            except ValueError:
                return Response(
                    {'success': False, 'error': f'日期格式错误: {raw_date}'},
                    status=400,
                )
        else:
            trade_date = _today()

        market = (request.query_params.get('market') or '').strip().lower()
        queryset = StockSuspension.objects.filter(
            trade_date=trade_date,
            source__in=StockSuspension.CONFIRMED_SOURCES,
        )
        if market:
            queryset = queryset.filter(market=market)

        items = [
            {
                'code': row.code,
                'name': row.name,
                'market': row.market,
                'prevClose': row.prev_close,
                'quoteTime': row.quote_time,
                'source': row.source,
                'suspendStart': row.suspend_start,
                'suspendEnd': row.suspend_end,
                'suspendKind': row.suspend_kind,
                'suspendReason': row.suspend_reason,
                'expectedResume': row.expected_resume,
                'evidenceSource': row.evidence_source,
            }
            for row in queryset.order_by('market', 'code')
        ]
        return Response({
            'success': True,
            'tradeDate': trade_date.isoformat(),
            'count': len(items),
            'items': items,
        })


class SuspensionSyncView(APIView):
    """POST 手工重采当日停牌名单。

    定时计划 15:20 每天跑一次；手工入口用于「临时停牌后想立刻让下载链路
    跳过」的场景。
    """

    def post(self, request):
        from stocks.tasks.stock_suspension import sync_stock_suspension_job

        raw_date = (request.data.get('trade_date') or '').strip() if request.data else ''
        trade_date = None
        if raw_date:
            try:
                trade_date = date.fromisoformat(raw_date)
            except ValueError:
                return Response(
                    {'success': False, 'error': f'日期格式错误: {raw_date}'},
                    status=400,
                )

        result = sync_stock_suspension_job(trade_date=trade_date)
        return Response({
            'success': result.get('status') == 'success',
            'status': result.get('status'),
            'tradeDate': result.get('trade_date'),
            'count': result.get('suspended_count', 0),
            'codes': result.get('codes', []),
            'added': result.get('added', []),
            'removed': result.get('removed', []),
            'reason': result.get('reason'),
            'error': result.get('error'),
        })
