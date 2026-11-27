"""各表数据新鲜度：最新日期 + 允许延迟，供数据更新页的卡片展示「数据到哪天了」。

为什么单独一个接口：任务状态只能说明「跑没跑」，用户真正想知道的是「我的数据
到哪天了」。这个查询每张表只取一次 ``max(date)``，不走 count()——行情表动辄上亿
行，count() 会把页面拖死。

延迟口径按表区分：

* 日线类（stock_daily / index_daily / etf_daily / sw_index）按**交易日**算，
  基准日是 ``latest_trading_day()`` 返回的「数据本应更新到」的最近交易日。
  用日历天数会把周末和长假也算成滞后：2026-11-09 周一凌晨，数据到周五
  11-06 其实完全最新，日历口径却报「滞后 3 天 / stale」把卡片染红。
* 复权因子七天（周六刷新）、财务 120 天（财报季外可以长期不动）按**日历天**算，
  这些表本来就跟着自然日/财报季走，换成交易日反而改变语义。
* 复权因子还不用 ``max(date)``：股票因子只存除权事件点，ETF 因子会被单只补刷
  拉新。这两张表改看 ``load_jobs`` 里最近一次成功装载的时间（见
  ``stocks.load_recency``），卡片对应列因此显示「最近刷新」。

超阈值只标红，不阻断任何操作。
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
from stocks.trading_calendar import (
    get_projected_days,
    get_published_calendar,
    latest_trading_day,
)

logger = logging.getLogger(__name__)

# ETF 历史覆盖的回测起点：与巡检/体检一致，2020 年前的数据不参与回测，
# 只统计从 max(上市日, 2020-01-01) 到最新交易日的连续性。2020 年前的历史
# 缺失（早期批次回填没拉全）不再报「缺历史」，避免误导为影响回测。
ETF_COVERAGE_START = date(2020, 1, 1)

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

# 每个交易日都该有新数据的表：滞后必须用交易日衡量，不能用日历天。
TRADING_DAY_TABLES = frozenset({
    'stock_daily', 'index_daily', 'etf_daily', 'sw_index',
})

# date 不是刷新时间、必须看最近一次成功装载的表（见 stocks/load_recency.py）。
# 卡片对这两张表显示「上次刷新」，不再显示 max(date)。
REFRESH_BASED_TABLES = frozenset({'fq_factor', 'etf_fq_factor'})

# 快照型表没有 date 列（stock_index 只有 code/name/index_code/index_name/_version），
# 「数据最新到哪天」实际上是「最近一次整表覆盖写入」的时间，走不了 max(date)。
# 指数成份按季度调样，30 天没动都算正常，SLA 比日线宽得多。
SNAPSHOT_TABLE_SLA = (
    ('stock_index', '指数成份', 30),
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


def _trading_day_lag(latest: date, reference: date) -> int:
    """``latest`` 距离「本应更新到」的 ``reference`` 还差几个交易日。

    只数 ``(latest, reference]`` 区间内的开市日，周末和法定节假日不计。
    投影区（数据源未覆盖、仅按工作日推算）与 ``latest_trading_day()`` 一样
    排除，避免把未公布休市安排的未来日期当真实交易日。

    交易日历不可用或基准日超出覆盖范围时，退化为「只数工作日」：仍会把
    周末排除，比原来的日历天数口径更保守、也不会让页面查不出新鲜度。
    """
    if latest >= reference:
        return 0
    try:
        calendar = get_published_calendar()
        projected = get_projected_days()
        if reference in calendar:
            return sum(
                1
                for day, is_open in calendar.items()
                if is_open and day not in projected and latest < day <= reference
            )
        logger.warning(
            "[新鲜度] 基准日 %s 超出交易日历覆盖，滞后退化为工作日计数", reference
        )
    except Exception as exc:
        logger.warning("[新鲜度] 交易日历不可用，滞后退化为工作日计数: %s", exc)

    days, cursor = 0, latest + timedelta(days=1)
    while cursor <= reference:
        if cursor.weekday() < 5:
            days += 1
        cursor += timedelta(days=1)
    return days


# 结果缓存：页面在自动刷新模式下每 3 秒拉一次状态，若每次都真的查 7 张表，
# 等于每 3 秒对行情表做 7 次 max(date)。数据新鲜度按分钟级变化，缓存 60 秒足够。
CACHE_TTL_SECONDS = 60
_cache = {'at': 0.0, 'items': None}


def _reset_cache():
    _cache['at'] = 0.0
    _cache['items'] = None


def _collect_snapshot_freshness(conn, today):
    """采集没有日期列的快照表：用 ``_version``（写入时纳秒时间戳）反推最近更新。

    返回结构兼容日线表那套 ``latest / lag_days / state``，前端可以走同一段渲染；
    额外带上 ``index_count / component_rows``，让卡片能显示「覆盖多少指数」，
    而不是把一个伪装成日期的值塞给用户。查询失败时返回 ``unknown/error``，
    不会因为一张快照表把整个新鲜度接口拖挂。
    """
    items = {}
    for table, label, sla in SNAPSHOT_TABLE_SLA:
        entry = {
            'label': label,
            'latest': None,
            'lag_days': None,
            'lag_unit': 'calendar_day',
            'sla_days': sla,
            'state': 'unknown',
            'reference': today.isoformat(),
            'index_count': 0,
            'component_rows': 0,
        }
        if conn is None:
            items[table] = entry
            continue
        try:
            rows = conn.execute(
                f"SELECT count(), uniqExact(index_code), max(_version) FROM {table}"
            )
            row = rows[0] if rows else None
            # 老的单列 fake conn（测试桩）不该被当成真实查询失败去刷 warning
            if not row or len(row) < 3:
                items[table] = entry
                continue
            component_rows, index_count, max_version = row
            entry['component_rows'] = int(component_rows or 0)
            entry['index_count'] = int(index_count or 0)
            if not max_version:
                entry['state'] = 'empty'
                items[table] = entry
                continue
            updated = datetime.fromtimestamp(int(max_version) / 1_000_000_000)
            lag = max(0, (today - updated.date()).days)
            entry.update({
                'latest': updated.date().isoformat(),
                'updated_at': updated.strftime('%Y-%m-%d %H:%M'),
                'lag_days': lag,
                'state': 'ok' if lag <= sla else ('late' if lag <= sla * 2 else 'stale'),
            })
        except Exception as exc:
            logger.warning("[新鲜度] 查询快照表 %s 失败: %s", table, exc)
            entry['state'] = 'error'
        items[table] = entry
    return items


def _last_completed_loads(tables):
    """批量取各表最近一次成功装载的时间；读不到时返回空字典。

    装载记录在 SQLite（``load_jobs``），与 ClickHouse 的 ``max(date)`` 相互独立：
    ClickHouse 挂了也不影响「上次刷新」的展示。
    """
    from stocks.models import LoadJob

    result = {}
    try:
        rows = (LoadJob.objects
                .filter(table_name__in=list(tables), status=LoadJob.STATUS_COMPLETED)
                .order_by('table_name', '-updated_at')
                .values('table_name', 'ended_at', 'updated_at'))
        for row in rows:
            # 同表按 updated_at 倒序，第一条就是最近一次；ended_at 缺失时退回
            # updated_at（auto_now，完成时即最后写入时间）。
            result.setdefault(row['table_name'],
                              row['ended_at'] or row['updated_at'])
    except Exception as exc:  # noqa: BLE001
        logger.warning("[新鲜度] 读取装载记录失败: %s", exc)
    return result


def collect_freshness(force=False):
    """返回 {表名: {label, latest, lag_days, lag_unit, sla_days, state}}，取不到的标 error。

    ``lag_unit`` 区分 ``trading_day``（日线类）与 ``calendar_day``（低频表），
    前端据此显示「滞后 N 个交易日」还是「滞后 N 天」。``force=True`` 跳过缓存。

    复权因子额外带 ``last_refresh_at``（YYYY-MM-DD HH:MM）与
    ``latest_event_date``：前者决定卡片文案和滞后，后者只用于 tooltip。
    """
    now = time.monotonic()
    if not force and _cache['items'] is not None and now - _cache['at'] < CACHE_TTL_SECONDS:
        return _cache['items']

    from db.db_pool import get_conn, put_conn

    today = date.today()
    try:
        # 交易日 16:30 前基准日回退到上一交易日；周末/长假取最近交易日。
        reference = latest_trading_day()
    except Exception as exc:  # 交易日历整体不可用时 latest_trading_day 自带降级
        logger.warning("[新鲜度] 无法确定基准交易日，退回今天: %s", exc)
        reference = today
    items = {}
    conn = None
    try:
        conn = get_conn()
    except Exception as exc:
        logger.warning("[新鲜度] 获取连接失败: %s", exc)
        conn = None

    # 复权因子看「上次成功装载」，与 ClickHouse 是否可查无关；先取好备用。
    refresh_times = _last_completed_loads(REFRESH_BASED_TABLES)

    for table, label, sla in TABLE_SLA:
        entry = {'label': label, 'latest': None, 'lag_days': None,
                 'lag_unit': 'trading_day' if table in TRADING_DAY_TABLES else 'calendar_day',
                 'sla_days': sla, 'state': 'unknown'}
        if conn is None:
            items[table] = entry
            continue
        try:
            rows = conn.execute(f"SELECT max(date) FROM {table}")
            latest = _as_date(rows[0][0]) if rows and rows[0] else None
            refreshed = refresh_times.get(table) if table in REFRESH_BASED_TABLES else None
            if refreshed:
                # max(date) 只留作 tooltip 的「最近除权日」；滞后按装载时间算。
                lag = max(0, (today - refreshed.date()).days)
                entry.update({
                    'latest': latest.isoformat() if latest else None,
                    'latest_event_date': latest.isoformat() if latest else None,
                    'last_refresh_at': refreshed.strftime('%Y-%m-%d %H:%M'),
                    'lag_days': lag,
                    'reference': today.isoformat(),
                    'state': 'ok' if lag <= sla else ('late' if lag <= sla * 2 else 'stale'),
                })
            elif latest:
                if table in TRADING_DAY_TABLES:
                    lag = _trading_day_lag(latest, reference)
                else:
                    lag = (today - latest).days
                entry.update({
                    'latest': latest.isoformat(),
                    'lag_days': lag,
                    'reference': reference.isoformat(),
                    # ok：在允许延迟内；late：超了但还没到「明显断档」；stale：超出两倍
                    'state': 'ok' if lag <= sla else ('late' if lag <= sla * 2 else 'stale'),
                })
            else:
                entry['state'] = 'empty'
        except Exception as exc:
            logger.warning("[新鲜度] 查询 %s 失败: %s", table, exc)
            entry['state'] = 'error'
        items[table] = entry

    # 快照表没有 date 列，不能混进上面的 max(date) 循环；单独补进同一份结果，
    # 前端 data-freshness="stock_index" 才有数据源，不会再停在 HTML 的 `--`。
    items.update(_collect_snapshot_freshness(conn, today))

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

    2026-11-13 再修正：判定基准取 ``max(上市日, 2020-01-01)``。回测只用
    2020 年后的数据，2020 年前的历史缺失（早期全量回填批次起点 2016-11-14）
    不影响回测，不应再报成「缺历史」。

    现在按三态统计：
    - covered：库里起点不晚于 ``max(上市日, 2020-01-01)``（留 5 个交易日
      容差，容忍上市首日的行情缺失），回测区间历史完整；
    - missing：库里起点晚于该基准，回测区间中间那段是空的，需要回填；
    - young：查不到上市日，无法判定，单独列出。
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
                    baseline = max(listed, ETF_COVERAGE_START)
                    # 容忍上市首日行情缺失：给 5 个交易日容差
                    if start <= baseline + timedelta(days=7):
                        covered += 1
                    else:
                        missing += 1
                result['covered'] = covered
                result['missing'] = missing
                result['young'] = young
                result['partial'] = missing
                result['listing_known'] = len(listing)
                result['reference_date'] = f'上市日 / {ETF_COVERAGE_START.isoformat()} 取较晚者'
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
