"""股票数据更新健康看板的后端判定。

这是「更新健康度」的**唯一判定源**：交易日差、停牌/缺口、状态枚举、统计和
排序都在这里算好，前端只负责渲染。判定只使用已确认退市主数据和完整成功的
无成交采集覆盖；失败、部分覆盖或北交所无覆盖时一律保留为未知，绝不伪装成缺口。
"""

from __future__ import annotations

import json
import logging
from bisect import bisect_right
from collections import defaultdict
from datetime import date, datetime, timedelta

from django.utils import timezone as django_timezone
from rest_framework.response import Response
from rest_framework.views import APIView

from db.db_pool import get_conn, put_conn
from stocks.trading_calendar import DATA_UPDATE_TIME, resolve_reference_date

logger = logging.getLogger(__name__)

DEFAULT_LAGGED_THRESHOLD = 10
MIN_LAGGED_THRESHOLD = 1
MAX_LAGGED_THRESHOLD = 250
MAX_HEATMAP_LIMIT = 50000
HISTORY_WINDOW_DAYS = 365 * 3

_STATUS_LABELS = {
    "fresh": "最新交易日已更新",
    "good": "滞后 1 个交易日",
    "recent": "滞后 2 个交易日",
    "stale": "需要更新",
    "lagged": "严重滞后",
    "gap": "真缺口",
    "suspended": "停牌中",
    "suspended_observed": "停牌观察中",
    "suspension_unknown": "停牌待判定",
    "delisted": "已退市",
    "unknown": "数据缺失",
}

# 运营处理优先级：真缺口最前，其次沿用原滞后分档；不可交易/待判定排在后面。
_STATUS_PRIORITY = {
    "gap": 0,
    "lagged": 1,
    "stale": 2,
    "recent": 3,
    "good": 4,
    "fresh": 5,
    "suspension_unknown": 6,
    "suspended_observed": 7,
    "suspended": 8,
    "delisted": 9,
    "unknown": 10,
}


def _parse_date(value):
    """把 ClickHouse / SQLite 可能返回的 date、datetime、str 统一成 date。"""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if value is None:
        return None
    text = str(value).strip()[:10]
    for fmt in ("%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def infer_market(code):
    """按 A 股代码规则推断市场，不依赖可能缺失的 StockInfo.market。"""
    code = str(code or "").strip()
    if not code.isdigit() or len(code) != 6:
        return ""
    if code.startswith("6"):
        return "sh"
    if code.startswith(("0", "3")):
        return "sz"
    if code.startswith(("4", "8", "9")):
        return "bj"
    return ""


def _normalize_market(value, code):
    market = str(value or "").strip().lower()
    return market if market in {"sh", "sz", "bj"} else infer_market(code)


def load_open_days(market="CN_A"):
    """读取已发布交易日历中的开市日，返回 ``(open_days, available)``。"""
    try:
        from stocks.trading_calendar import get_published_calendar

        calendar = get_published_calendar(market)
        open_days = sorted(day for day, is_open in calendar.items() if is_open)
        if not open_days:
            return None, False
        return open_days, True
    except Exception as exc:  # 日历缺失/未发布/超范围
        logger.warning("交易日历不可用，健康看板降级为周历判定: %s", exc)
        return None, False


def count_trading_days_between(last_update, reference, open_days=None, calendar_available=False):
    """区间 ``(last_update, reference]`` 内的交易日数量。"""
    if last_update is None or reference is None:
        return None
    if last_update >= reference:
        return 0
    if calendar_available and open_days:
        lo = bisect_right(open_days, last_update)
        hi = bisect_right(open_days, reference)
        return max(0, hi - lo)

    count = 0
    current = last_update + timedelta(days=1)
    while current <= reference:
        if current.weekday() < 5:
            count += 1
        current += timedelta(days=1)
    return count


def classify_status(trading_days_diff, lagged_threshold):
    """把交易日差映射为原有六档状态。"""
    if trading_days_diff is None:
        return "unknown"
    if trading_days_diff <= 0:
        return "fresh"
    if trading_days_diff == 1:
        return "good"
    if trading_days_diff == 2:
        return "recent"
    if trading_days_diff <= lagged_threshold:
        return "stale"
    return "lagged"


def _window_days(start, reference, open_days=None, calendar_available=False):
    """返回 ``(start, reference]`` 内的交易日。"""
    if start is None or reference is None or start >= reference:
        return []
    if calendar_available and open_days:
        lo = bisect_right(open_days, start)
        hi = bisect_right(open_days, reference)
        return list(open_days[lo:hi])
    days = []
    current = start + timedelta(days=1)
    while current <= reference:
        if current.weekday() < 5:
            days.append(current)
        current += timedelta(days=1)
    return days


def _status_label(status, *, suspended_days=0, gap_days=0, unknown_days=0, observed_from=None):
    if status == "suspended":
        return f"停牌中（{suspended_days} 个交易日无成交）"
    if status == "suspended_observed":
        prefix = f"自 {observed_from} 起无成交" if observed_from else "观察期内无成交"
        return f"{prefix}（观察 {suspended_days} 个交易日，历史待判定）"
    if status == "suspension_unknown":
        return f"停牌待判定（缺少 {unknown_days} 个完整覆盖交易日）"
    if status == "gap":
        return f"真缺口 {gap_days} 个交易日"
    return _STATUS_LABELS.get(status, status)


def classify_market_status(
    *,
    last_update,
    reference,
    market,
    open_days=None,
    calendar_available=False,
    complete_dates=None,
    no_trade_dates=None,
    lagged_threshold=DEFAULT_LAGGED_THRESHOLD,
    delisted=False,
    coverage_start=None,
):
    """按设计优先级分类一只股票，并返回可解释的判定明细。

    ``complete_dates`` 必须是该股票所属市场中、且预期代码集合包含该股票的成功
    采集日；调用方负责市场隔离和代码集合校验。纯函数测试可直接传入日期集合。
    """
    last_update = _parse_date(last_update)
    reference = _parse_date(reference)
    market = _normalize_market(market, "")
    complete_dates = {_parse_date(day) for day in (complete_dates or set())}
    complete_dates.discard(None)
    no_trade_dates = {_parse_date(day) for day in (no_trade_dates or set())}
    no_trade_dates.discard(None)
    coverage_start = _parse_date(coverage_start)

    trading_days_diff = count_trading_days_between(
        last_update, reference, open_days, calendar_available
    )
    days_since_update = (reference - last_update).days if last_update and reference else None
    base_status = classify_status(trading_days_diff, lagged_threshold)

    result = {
        "last_update": last_update.isoformat() if last_update else None,
        "trading_days_diff": trading_days_diff,
        "days_since_update": days_since_update,
        "gap_days": 0,
        "suspended_days": 0,
        "unknown_days": 0,
        "history_unknown_days": 0,
        "observed_from": None,
        "coverage": {
            "complete_dates": [],
            "missing_dates": [],
            "markets": {market: "unavailable" if market else "unknown"},
        },
    }

    if delisted:
        status = "delisted"
        result.update({
            "status": status,
            "status_label": _STATUS_LABELS[status],
            "coverage": {
                "complete_dates": [],
                "missing_dates": [],
                "markets": {market: "not_applicable"},
            },
        })
        return result

    if last_update is None:
        result.update({
            "status": "unknown",
            "status_label": _STATUS_LABELS["unknown"],
        })
        return result

    window_start = last_update
    if coverage_start and coverage_start > window_start:
        window_start = coverage_start - timedelta(days=1)
    window = _window_days(window_start, reference, open_days, calendar_available)
    covered_days = [day for day in window if day in complete_dates]
    missing_days = [day for day in window if day not in complete_dates]
    suspended_observed_days = [day for day in covered_days if day in no_trade_dates]
    gap_days_list = [day for day in covered_days if day not in no_trade_dates]

    history_unknown_days = []
    if coverage_start:
        history_start = last_update
        history_unknown_days = [
            day for day in _window_days(
                history_start, reference, open_days, calendar_available
            )
            if day < coverage_start
        ]

    observed_from = (
        suspended_observed_days[0].isoformat() if suspended_observed_days else None
    )
    result.update({
        "gap_days": len(gap_days_list),
        "suspended_days": len(suspended_observed_days),
        "unknown_days": len(missing_days),
        "history_unknown_days": len(history_unknown_days),
        "observed_from": observed_from,
        "coverage": {
            "complete_dates": [day.isoformat() for day in covered_days],
            "missing_dates": [day.isoformat() for day in missing_days],
            "markets": {
                market: (
                    "success"
                    if covered_days and not missing_days
                    else "incomplete"
                    if covered_days
                    else "unavailable"
                )
            } if market else {},
        },
    })

    if gap_days_list:
        status = "gap"
    elif not missing_days and suspended_observed_days and not history_unknown_days:
        status = "suspended"
    elif suspended_observed_days and (missing_days or history_unknown_days):
        status = "suspended_observed"
    elif window and not covered_days:
        status = "suspension_unknown"
    else:
        status = base_status

    result.update({
        "status": status,
        "status_label": _status_label(
            status,
            suspended_days=len(suspended_observed_days),
            gap_days=len(gap_days_list),
            unknown_days=len(missing_days),
            observed_from=observed_from,
        ),
    })
    return result


def _load_json_codes(raw):
    try:
        values = json.loads(raw or "[]")
    except (TypeError, ValueError):
        return set()
    if not isinstance(values, list):
        return set()
    return {str(value).strip() for value in values if str(value).strip()}


def _run_is_complete(run):
    codes = _load_json_codes(run.expected_codes)
    return bool(
        codes
        and run.expected_count == len(codes)
        and run.returned_unique_count == len(codes)
        and 0 <= run.no_trade_count <= run.expected_count
    )


def build_coverage_context(reference, open_days=None):
    """从 SQLite 加载退市、完整采集覆盖和无成交事实。

    每个交易日/市场只认最新一次 ``status=success`` 的运行；运行记录中的预期代码
    集合、预期数量与返回唯一数量必须一致，否则该日不参与停牌判定。
    """
    from stocks.models import DelistedStock, StockNoTradeDaily, StockNoTradeSyncRun

    reference = _parse_date(reference)
    context = {
        "confirmed": {},
        "complete_by_market": defaultdict(dict),
        "no_trade_by_market": defaultdict(set),
        "coverage_start_by_market": {},
        "run_status_by_market": {},
    }
    if reference is None:
        return context

    context["confirmed"] = {
        item.code: item
        for item in DelistedStock.objects.filter(status=DelistedStock.STATUS_CONFIRMED)
    }

    since = reference - timedelta(days=HISTORY_WINDOW_DAYS)
    runs = (
        StockNoTradeSyncRun.objects.filter(trade_date__gt=since, trade_date__lte=reference)
        .order_by("trade_date", "market", "-attempt_no")
    )
    latest_success = {}
    for run in runs:
        if run.status != StockNoTradeSyncRun.STATUS_SUCCESS:
            continue
        latest_success.setdefault((run.trade_date, run.market), run)

    open_day_set = set(open_days or [])
    for (trade_date, market), run in latest_success.items():
        if open_day_set and trade_date not in open_day_set:
            continue
        if not _run_is_complete(run):
            continue
        codes = _load_json_codes(run.expected_codes)
        context["complete_by_market"][market][trade_date] = codes

    for market, dates in context["complete_by_market"].items():
        if dates:
            context["coverage_start_by_market"][market] = min(dates)
            context["run_status_by_market"][market] = "success"

    no_trade_rows = StockNoTradeDaily.objects.filter(
        trade_date__gt=since, trade_date__lte=reference
    ).values_list("market", "code", "trade_date")
    for market, code, trade_date in no_trade_rows:
        if trade_date in context["complete_by_market"].get(market, {}):
            context["no_trade_by_market"][market].add((str(code), trade_date))
    return context


def _coverage_for_stock(context, market, code, window):
    complete = context["complete_by_market"].get(market, {})
    stock_complete = {
        day for day, codes in complete.items() if str(code) in codes
    }
    covered = sorted(day for day in window if day in stock_complete)
    missing = sorted(day for day in window if day not in stock_complete)
    return covered, missing, stock_complete


def _serialize_market_coverage(context, reference, open_days, calendar_available):
    markets = {}
    for market in ("sh", "sz", "bj"):
        complete = context["complete_by_market"].get(market, {})
        coverage_start = context["coverage_start_by_market"].get(market)
        missing = []
        if coverage_start:
            missing = [
                day for day in _window_days(
                    coverage_start - timedelta(days=1),
                    reference,
                    open_days,
                    calendar_available,
                )
                if day not in complete
            ]
        if not complete:
            status = "unavailable"
        elif missing:
            status = "incomplete"
        else:
            status = "success"
        markets[market] = {
            "status": status,
            "coverage_start": coverage_start.isoformat() if coverage_start else None,
            "complete_dates": [day.isoformat() for day in sorted(complete)],
            "missing_dates": [day.isoformat() for day in missing],
        }
    return {"markets": markets}


def _calculate_counts(items, confirmed_codes, pool_codes):
    names = (
        "fresh", "good", "recent", "stale", "lagged", "gap",
        "suspended", "suspended_observed", "suspension_unknown",
        "unknown", "delisted",
    )
    counts = {name: 0 for name in names}
    for item in items:
        status = item.get("status")
        if status in counts:
            counts[status] += 1

    delisted_in_pool = len(confirmed_codes & pool_codes)
    archived_delisted = len(confirmed_codes - pool_codes)
    covered = len(pool_codes) - delisted_in_pool
    evaluable_statuses = {"fresh", "good", "recent", "stale", "lagged", "gap"}
    evaluable_tradable = sum(counts[name] for name in evaluable_statuses)
    timely_rate = (
        round(counts["fresh"] * 100 / evaluable_tradable, 1)
        if evaluable_tradable else 0.0
    )
    counts.update({
        "covered": covered,
        "evaluable_tradable": evaluable_tradable,
        "delisted_in_pool": delisted_in_pool,
        "archived_delisted": archived_delisted,
        "timely_rate": timely_rate,
    })
    return counts


def _sort_key(item):
    status = item.get("status")
    return (
        _STATUS_PRIORITY.get(status, 99),
        -int(item.get("gap_days") or 0),
        -int(item.get("trading_days_diff") or 0),
        str(item.get("code") or ""),
    )


class HeatmapDataView(APIView):
    """更新健康看板数据接口。"""

    def get(self, request, *args, **kwargs):
        period = request.GET.get("period", str(DEFAULT_LAGGED_THRESHOLD))
        data_type = request.GET.get("type", "none")
        limit = request.GET.get("limit", "100")
        try:
            lagged_threshold = int(period)
            limit = int(limit)
        except (TypeError, ValueError):
            return Response({"error": "Invalid parameters"}, status=400)

        lagged_threshold = max(
            MIN_LAGGED_THRESHOLD, min(MAX_LAGGED_THRESHOLD, lagged_threshold)
        )
        limit = max(1, min(limit, MAX_HEATMAP_LIMIT))
        return Response(self._build_payload(lagged_threshold, data_type, limit))

    def _build_payload(self, lagged_threshold, data_type, limit):
        now = datetime.now(django_timezone.get_current_timezone()).replace(tzinfo=None)
        open_days, calendar_available = load_open_days()
        reference = resolve_reference_date(now, open_days, calendar_available)
        data, counts, coverage = self._get_data_from_database(
            reference=reference,
            lagged_threshold=lagged_threshold,
            open_days=open_days,
            calendar_available=calendar_available,
            limit=limit,
        )
        return {
            "data": data,
            "counts": counts,
            "coverage": coverage,
            "period": lagged_threshold,
            "type": data_type,
            "total": len(data),
            "reference_date": reference.isoformat(),
            "reference_is_today": reference == now.date(),
            "data_update_time": DATA_UPDATE_TIME.strftime("%H:%M"),
            "lagged_threshold": lagged_threshold,
            "calendar_available": calendar_available,
            "generated_at": now.isoformat(timespec="seconds"),
        }

    def _get_data_from_database(
        self, reference, lagged_threshold, open_days, calendar_available, limit
    ):
        conn = None
        result = []
        counts = _calculate_counts([], set(), set())
        coverage = {"markets": {}}
        try:
            from global_config.stock_info import StockInfo

            all_stocks = StockInfo.get_all_stocks()
            pool_codes = {
                str(stock.get("code") or "").strip()
                for stock in all_stocks
                if str(stock.get("code") or "").strip()
            }
            code_to_name = {
                str(stock.get("code") or "").strip(): stock.get("name") or stock.get("code")
                for stock in all_stocks
            }
            code_to_market = {
                str(stock.get("code") or "").strip(): _normalize_market(
                    stock.get("market"), stock.get("code")
                )
                for stock in all_stocks
            }

            coverage_context = build_coverage_context(reference, open_days)
            confirmed_codes = set(coverage_context["confirmed"])
            coverage = _serialize_market_coverage(
                coverage_context, reference, open_days, calendar_available
            )

            conn = get_conn()
            sql = f"""
            SELECT code, max(date) AS last_date
            FROM stock_daily
            WHERE date >= today() - {HISTORY_WINDOW_DAYS}
            GROUP BY code
            ORDER BY last_date ASC, code ASC
            LIMIT {limit}
            SETTINGS max_execution_time = 30
            """
            rows = conn.execute(sql)

            last_updates = {}
            for row in rows:
                code = str(row[0] or "").strip()
                if code in pool_codes and code not in last_updates:
                    last_updates[code] = _parse_date(row[1])

            # 小 limit 保持原 top-N 语义；全市场查询时补齐窗口内完全无数据的股票。
            if limit >= len(pool_codes):
                for code in pool_codes:
                    last_updates.setdefault(code, None)

            for code, last_update in last_updates.items():
                market = code_to_market.get(code) or infer_market(code)
                window_start = last_update
                coverage_start = coverage_context["coverage_start_by_market"].get(market)
                if coverage_start and (window_start is None or coverage_start > window_start):
                    window_start = coverage_start - timedelta(days=1)
                window = _window_days(
                    window_start, reference, open_days, calendar_available
                ) if window_start else []
                complete_dates, _, _ = _coverage_for_stock(
                    coverage_context, market, code, window
                )
                no_trade_dates = {
                    day for item_code, day in coverage_context["no_trade_by_market"].get(market, set())
                    if item_code == code
                }
                classification = classify_market_status(
                    last_update=last_update,
                    reference=reference,
                    market=market,
                    open_days=open_days,
                    calendar_available=calendar_available,
                    complete_dates=complete_dates,
                    no_trade_dates=no_trade_dates,
                    lagged_threshold=lagged_threshold,
                    delisted=code in confirmed_codes,
                    coverage_start=coverage_start,
                )
                result.append({
                    "code": code,
                    "name": code_to_name.get(code, code),
                    "market": market,
                    "type": "不复权",
                    **classification,
                })

            result.sort(key=_sort_key)
            counts = _calculate_counts(result, confirmed_codes, pool_codes)
        except Exception as exc:
            logger.error("查询热力图数据失败: %s", exc)
            result = []
            counts = _calculate_counts([], set(), set())
        finally:
            if conn:
                put_conn(conn)
        return result, counts, coverage
