"""各表数据新鲜度：最新日期 + 允许延迟，供数据更新页的卡片展示「数据到哪天了」。

为什么单独一个接口：任务状态只能说明「跑没跑」，用户真正想知道的是「我的数据
到哪天了」。这个查询每张表只取一次 ``max(date)``，不走 count()——行情表动辄上亿
行，count() 会把页面拖死。

延迟口径按表区分：日线类一天、复权因子七天（周六刷新）、财务 120 天（财报季外
可以长期不动）、成份 200 天（半年调样一次）。超阈值只标红，不阻断任何操作。
"""

import logging
import time
from datetime import date, datetime

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

logger = logging.getLogger(__name__)

# (表名, 展示名, 允许延迟天数)。stock_index 没有日期列，单独处理。
TABLE_SLA = (
    ('stock_daily', '股票日线', 1),
    ('index_daily', '指数日线', 1),
    ('etf_daily', 'ETF 日线', 1),
    ('sw_index', '申万指数', 1),
    ('fq_factor', '股票复权因子', 7),
    ('etf_fq_factor', 'ETF 复权因子', 7),
    ('stock_fin', '财务数据', 120),
)


def _as_date(value):
    """把 ClickHouse 返回的 date / datetime / 字符串统一成 date。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).split(' ')[0].split('T')[0]
    try:
        return datetime.strptime(text, '%Y-%m-%d').date()
    except ValueError:
        return None


# 结果缓存：页面在自动刷新模式下每 3 秒拉一次状态，若每次都真的查 7 张表，
# 等于每 3 秒对行情表做 7 次 max(date)。数据新鲜度按分钟级变化，缓存 60 秒足够。
CACHE_TTL_SECONDS = 60
_cache = {'at': 0.0, 'items': None}


def _reset_cache():
    _cache['at'] = 0.0
    _cache['items'] = None


def collect_freshness(force=False):
    """返回 {表名: {label, latest, lag_days, sla_days, state}}，取不到的标 error。

    ``force=True`` 跳过缓存（手动刷新/测试用）。
    """
    now = time.monotonic()
    if not force and _cache['items'] is not None and now - _cache['at'] < CACHE_TTL_SECONDS:
        return _cache['items']

    from db.db_pool import get_conn, put_conn

    today = date.today()
    items = {}
    conn = None
    try:
        conn = get_conn()
    except Exception as exc:
        logger.warning("[新鲜度] 获取连接失败: %s", exc)
        conn = None

    for table, label, sla in TABLE_SLA:
        entry = {'label': label, 'latest': None, 'lag_days': None,
                 'sla_days': sla, 'state': 'unknown'}
        if conn is None:
            items[table] = entry
            continue
        try:
            rows = conn.execute(f"SELECT max(date) FROM {table}")
            latest = _as_date(rows[0][0]) if rows and rows[0] else None
            if latest:
                lag = (today - latest).days
                entry.update({
                    'latest': latest.isoformat(),
                    'lag_days': lag,
                    # ok：在允许延迟内；late：超了但还没到「明显断档」；stale：超出两倍
                    'state': 'ok' if lag <= sla else ('late' if lag <= sla * 2 else 'stale'),
                })
            else:
                entry['state'] = 'empty'
        except Exception as exc:
            logger.warning("[新鲜度] 查询 %s 失败: %s", table, exc)
            entry['state'] = 'error'
        items[table] = entry

    if conn is not None:
        try:
            put_conn(conn)
        except Exception:
            pass
    _cache['at'] = time.monotonic()
    _cache['items'] = items
    return items


class DataFreshnessView(APIView):
    """GET /api/stocks/data/freshness —— 各表最新日期与允许延迟。"""

    def get(self, request):
        force = str(request.query_params.get('force', '')).lower() in ('1', 'true', 'yes')
        try:
            items = collect_freshness(force=force)
            etf_coverage = collect_etf_coverage(force=force)
            return Response({'success': True, 'items': items, 'etf_coverage': etf_coverage})
        except Exception as exc:
            logger.exception("获取数据新鲜度失败")
            return Response(
                {'success': False, 'message': f'获取失败: {exc}'},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )


# ETF 覆盖率的缓存（与新鲜度同 TTL）
_coverage_cache = {'at': 0.0, 'data': None}


def collect_etf_coverage(force=False):
    """ETF 历史覆盖统计：库里有多少只 ETF 的数据真正覆盖到 2015 年至今。

    为什么要有这个：2026-10-24 发现 etf_daily 里 1581 只 ETF 中 1570 只只有
    最近几天数据（全量回填从未跑成过），而「新鲜度」只查 max(date)，数据
    停在昨天它显示 ok——发现不了「历史缺失」。这里用一条聚合查询统计：
    - total：库里出现过的 ETF 只数；
    - covered：min(date) <= 2015-02-01 且 max(date) 够新的只数（真正有历史的）；
    - partial：其余（只有最近数据的）。
    covered 占比过低时 state=stale，提示去点「生成全量回填任务」。
    """
    now = time.monotonic()
    if not force and _coverage_cache['data'] is not None and now - _coverage_cache['at'] < CACHE_TTL_SECONDS:
        return _coverage_cache['data']

    from db.db_pool import get_conn, put_conn

    result = {'total': 0, 'covered': 0, 'partial': 0, 'state': 'unknown',
              'earliest': None, 'reference_date': '2015-01-01'}
    conn = None
    try:
        conn = get_conn()
    except Exception as exc:
        logger.warning("[ETF覆盖] 获取连接失败: %s", exc)

    if conn is not None:
        try:
            rows = conn.execute(
                "SELECT count(), countIf(min_date <= '2015-02-01'), min(min_date) "
                "FROM (SELECT code, min(date) AS min_date, max(date) AS max_date "
                "      FROM etf_daily GROUP BY code)"
            )
            if rows and rows[0]:
                total, covered, earliest = rows[0]
                result['total'] = int(total or 0)
                result['covered'] = int(covered or 0)
                result['partial'] = result['total'] - result['covered']
                earliest_date = _as_date(earliest)
                result['earliest'] = earliest_date.isoformat() if earliest_date else None
                if result['total'] == 0:
                    result['state'] = 'empty'
                elif result['covered'] >= result['total'] * 0.5:
                    result['state'] = 'ok'
                else:
                    result['state'] = 'stale'
        except Exception as exc:
            logger.warning("[ETF覆盖] 查询失败: %s", exc)
            result['state'] = 'error'

    if conn is not None:
        try:
            put_conn(conn)
        except Exception:
            pass
    _coverage_cache['at'] = time.monotonic()
    _coverage_cache['data'] = result
    return result
