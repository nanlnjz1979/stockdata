"""各表数据新鲜度：最新日期 + 允许延迟，供数据更新页的卡片展示「数据到哪天了」。

为什么单独一个接口：任务状态只能说明「跑没跑」，用户真正想知道的是「我的数据
到哪天了」。这个查询每张表只取一次 ``max(date)``，不走 count()——行情表动辄上亿
行，count() 会把页面拖死。

延迟口径按表区分：日线类一天、复权因子七天（周六刷新）、财务 120 天（财报季外
可以长期不动）、成份 200 天（半年调样一次）。超阈值只标红，不阻断任何操作。
"""

import logging
import time
from datetime import date, datetime, timedelta

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from stocks.etf_listing_dates import (
    cached_listing_dates,
    collection_status,
    start_collection,
)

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
    """ETF 历史覆盖统计：有多少只 ETF 的历史从上市日一直连续到今天。

    为什么要有这个：2026-10-24 发现 etf_daily 里 1581 只 ETF 中 1570 只只有
    最近几天数据（全量回填从未跑成过），而「新鲜度」只查 max(date)，数据
    停在昨天它显示 ok——发现不了「历史缺失」。

    判定口径（2026-10-27 修正）：拿「ETF 的首个交易日」当基准，而不是固定
    日期。旧口径用 ``min(date) <= 2015-02-01`` 判「有历史」，于是 1714 只
    ETF 报「仅 0 只有历史」——但真实情况是全库最早数据就在 2016-10-10（回填
    批次的统一起点），而且 337 只是 2026 年才上市的新 ETF，本来就没有更早的
    数据。固定阈值把「上市晚」和「数据缺失」混在一起，结论是错的。

    现在按三态统计：
    - covered：库里起点不晚于上市日（留 5 个交易日容差，容忍上市首日的
      行情缺失），历史完整；
    - missing：上市早于库里起点，中间那段历史是空的，需要回填；
    - young：查不到上市日或上市日晚于库里起点，无法判定，单独列出。
    """
    now = time.monotonic()
    if not force and _coverage_cache['data'] is not None and now - _coverage_cache['at'] < CACHE_TTL_SECONDS:
        return _coverage_cache['data']

    from db.db_pool import get_conn, put_conn

    result = {
        'total': 0,
        'covered': 0,
        'missing': 0,
        'young': 0,
        'partial': 0,
        'state': 'unknown',
        'earliest': None,
        'latest': None,
        'reference_date': '上市日',
    }
    conn = None
    try:
        conn = get_conn()
    except Exception as exc:
        logger.warning("[ETF覆盖] 获取连接失败: %s", exc)

    if conn is not None:
        try:
            rows = conn.execute(
                "SELECT code, min(date) AS min_date, max(date) AS max_date "
                "FROM etf_daily GROUP BY code"
            )
            spans = {
                str(row[0]): (_as_date(row[1]), _as_date(row[2]))
                for row in rows
                if row and row[0]
            }
            result['total'] = len(spans)
            if spans:
                earliest = min(start for start, _end in spans.values() if start)
                latest = max(end for _start, end in spans.values() if end)
                result['earliest'] = earliest.isoformat() if earliest else None
                result['latest'] = latest.isoformat() if latest else None

            if not spans:
                result['state'] = 'empty'
            else:
                # 上市日来自新浪日线的第一根 K 线。查不到（接口挂了、代码不在
                # 现货列表）的单独算 young，不混进 missing。
                # 把库里的起点传下去，采集器可以早停（不必每次拉满 8000 根）
                known_starts = {
                    code: start.isoformat()
                    for code, (start, _end) in spans.items()
                    if start
                }
                # 上市日要查 1714 次网络请求，放进接口会把页面卡住近一分半。
                # 接口只读缓存；没有缓存时启动后台采集，先返回「统计中」。
                listing = cached_listing_dates()
                if len(listing) < result['total']:
                    start_collection(list(spans), known_starts=known_starts)
                covered = 0
                missing = 0
                young = 0
                for code, (start, _end) in spans.items():
                    if start is None:
                        young += 1
                        continue
                    first_day = listing.get(code)
                    if not first_day:
                        young += 1
                        continue
                    listed = _as_date(first_day)
                    if listed is None:
                        young += 1
                        continue
                    # 容忍上市首日行情缺失：给 5 个交易日容差
                    if start <= listed + timedelta(days=7):
                        covered += 1
                    else:
                        missing += 1
                result['covered'] = covered
                result['missing'] = missing
                result['young'] = young
                result['partial'] = missing
                result['listing_known'] = len(listing)
                if covered and covered >= result['total'] * 0.5:
                    result['state'] = 'ok'
                elif missing:
                    result['state'] = 'stale'
                else:
                    # 上市日还没查全，先不下结论
                    result['state'] = 'partial'
                result['collecting'] = collection_status()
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
