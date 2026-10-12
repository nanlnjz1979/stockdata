"""股票数据更新健康看板的后端判定。

这是「更新健康度」的**唯一判定源**：交易日差、状态枚举、排序都在这里算好，
前端只负责渲染，不再自己实现一套交易日历与阈值逻辑。

设计要点：
- 交易日差基于 ClickHouse 已发布的权威交易日历（``stocks.trading_calendar``），
  而不是「周一~周五」的周历，避免把法定节假日误判为交易日。
- 判定基准日（reference_date）对齐真实的数据更新时间（16:30）：交易日 16:30 前
  当日数据尚未落库，基准日取上一交易日；16:30 后取当日；非交易日取最近交易日。
- 交易日历不可用时**降级**为周历并把 ``calendar_available=False`` 返回给前端提示，
  绝不静默按错误日历给出「滞后」误报。
"""

from bisect import bisect_right
from datetime import date, datetime, timedelta
import logging

from django.utils import timezone as django_timezone
from rest_framework.views import APIView
from rest_framework.response import Response

from db.db_pool import get_conn, put_conn
# 基准日（「数据本应更新到」的最近交易日）与增量任务生成共用，避免两边口径漂移。
from stocks.trading_calendar import DATA_UPDATE_TIME, resolve_reference_date

logger = logging.getLogger(__name__)

# 滞后阈值（交易日）默认值；period 参数即此阈值，越大越宽松。
DEFAULT_LAGGED_THRESHOLD = 10
MIN_LAGGED_THRESHOLD = 1
MAX_LAGGED_THRESHOLD = 250

# limit 上限：防止异常大的取值构造超大响应。前端热力图固定传 50000（覆盖全市场），
# 上限取其同值即可保证既有调用行为不变。
MAX_HEATMAP_LIMIT = 50000

# 状态枚举 -> 展示文案
_STATUS_LABELS = {
    "fresh": "最新交易日已更新",
    "good": "滞后 1 个交易日",
    "recent": "滞后 2 个交易日",
    "stale": "需要更新",
    "lagged": "严重滞后",
    "unknown": "数据缺失",
}


def _parse_date(value):
    """把 ClickHouse 可能返回的 date / datetime / str 统一成 date。"""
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


def load_open_days(market="CN_A"):
    """读取已发布交易日历中的开市日，返回 (升序 open_days, calendar_available)。

    日历不可用或为空时返回 (None, False)，由调用方降级处理。
    """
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
    """区间 (last_update, reference] 内的交易日数量。

    last_update == reference 时为 0；数据早于日历起点或缺失时返回 None。
    """
    if last_update is None or reference is None:
        return None
    if last_update >= reference:
        return 0

    if calendar_available and open_days:
        lo = bisect_right(open_days, last_update)
        hi = bisect_right(open_days, reference)
        return max(0, hi - lo)

    # 降级：按工作日计数
    count = 0
    current = last_update + timedelta(days=1)
    while current <= reference:
        if current.weekday() < 5:
            count += 1
        current += timedelta(days=1)
    return count


def classify_status(trading_days_diff, lagged_threshold):
    """把交易日差映射为状态枚举。"""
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


class HeatmapDataView(APIView):
    """更新健康看板数据接口。

    返回每只股票的交易日差与状态（后端判定），按滞后程度降序排列（最需处理的在前）。
    """

    def get(self, request, *args, **kwargs):
        period = request.GET.get("period", str(DEFAULT_LAGGED_THRESHOLD))
        data_type = request.GET.get("type", "none")
        limit = request.GET.get("limit", "100")

        try:
            lagged_threshold = int(period)
            limit = int(limit)
        except (TypeError, ValueError):
            return Response({"error": "Invalid parameters"}, status=400)

        lagged_threshold = max(MIN_LAGGED_THRESHOLD, min(MAX_LAGGED_THRESHOLD, lagged_threshold))
        limit = max(1, min(limit, MAX_HEATMAP_LIMIT))

        payload = self._build_payload(lagged_threshold, data_type, limit)
        return Response(payload)

    def _build_payload(self, lagged_threshold, data_type, limit):
        # 基准日与 16:30 边界都按交易所时区（Asia/Shanghai，取自 Django TIME_ZONE）
        # 判定，避免部署主机处于其他时区时日期/时刻漂移；转 naive 以便与
        # DATA_UPDATE_TIME 这一 naive time 直接比较。
        now = datetime.now(django_timezone.get_current_timezone()).replace(tzinfo=None)
        open_days, calendar_available = load_open_days()
        reference = resolve_reference_date(now, open_days, calendar_available)

        data = self._get_data_from_database(
            reference=reference,
            lagged_threshold=lagged_threshold,
            open_days=open_days,
            calendar_available=calendar_available,
            limit=limit,
        )

        return {
            "data": data,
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
        try:
            from global_config.stock_info import StockInfo

            all_stocks = StockInfo.get_all_stocks()
            code_to_name = {s.get("code"): s.get("name", "") for s in all_stocks}
            code_to_market = {s.get("code"): s.get("market", "") for s in all_stocks}

            conn = get_conn()

            # 直接查基表 stock_daily，只取 code 和 max(date)。
            # 加 WHERE date >= today() - 365 只扫最近 12 个月的分区（428 个分区中只需 3-4 个）。
            # 用 last_date 别名避免 ClickHouse 把 max(date) AS date 与 WHERE 中的 date 混淆。
            # 按 last_date 升序（即滞后最多者在前）取 top-N：交易日差随 last_date 单调递增，
            # 故该排序等价于按滞后天数降序；否则若按 code 截断，只会取到代码最小的 N 只。
            sql = f"""
            SELECT code, max(date) AS last_date
            FROM stock_daily
            WHERE date >= today() - 365
            GROUP BY code
            ORDER BY last_date ASC, code ASC
            LIMIT {limit}
            SETTINGS max_execution_time = 30
            """

            rows = conn.execute(sql)

            for row in rows:
                code, last_update_raw = row
                last_update = _parse_date(last_update_raw)

                trading_days_diff = count_trading_days_between(
                    last_update, reference, open_days, calendar_available
                )
                status = classify_status(trading_days_diff, lagged_threshold)

                days_since_update = None
                if last_update is not None:
                    days_since_update = (reference - last_update).days

                result.append({
                    "code": code,
                    "name": code_to_name.get(code, code),
                    "market": code_to_market.get(code, ""),
                    "last_update": last_update.isoformat() if last_update else None,
                    "trading_days_diff": trading_days_diff,
                    "days_since_update": days_since_update,
                    "status": status,
                    "status_label": _STATUS_LABELS.get(status, status),
                    "type": "不复权",
                })

            # 越滞后越靠前；缺失数据的排在最后；同分按代码稳定排序。
            result.sort(
                key=lambda x: (
                    0 if x["trading_days_diff"] is None else -x["trading_days_diff"],
                    x["code"],
                )
            )

        except Exception as exc:
            logger.error("查询热力图数据失败: %s", exc)
            result = []
        finally:
            if conn:
                put_conn(conn)

        return result
