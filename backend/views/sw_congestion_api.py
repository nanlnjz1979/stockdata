"""申万行业拥挤度只读查询接口（供 Helix 消费，私网访问）。

路由：``GET /api/stocks/sw/congestion``

只读已写入 ClickHouse ``sw_congestion`` 表的值，不在请求路径上做计算：
计算由每日任务完成（见 ``stocks/tasks/sw_congestion_update.py``），接口只负责
裁剪区间并按契约序列化。

契约版本 1.0.0 的 schema 与样例在 ``backend/contracts/sw-congestion/v1/``。
错误语义与交易日历接口一致：参数非法 400、无数据 404、其它失败 503。
"""

import logging
from datetime import datetime, timedelta

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from db.db_pool import get_conn, put_conn
from stocks.sw_congestion import validate_congestion_sources
from stocks.trading_calendar import CalendarSyncError
from views.manual_job import ManualJobView, serialize_run

logger = logging.getLogger(__name__)

CONTRACT_VERSION = "1.0.0"
MARKET = "CN_A"

# 单次查询的最大交易日数。131 个二级行业 × 2 个指标的天序列有线性增长，
# 限制窗口避免单次响应过大；更长的历史应由回测数据集消费，不走展示接口。
MAX_DAYS = 250
DEFAULT_DAYS = 30

# 返回的指标字段。前端用这两个字段分别渲染两套口径。
METRIC_FIELDS = ("turnoverRateFQuantile", "amountCongestionQuantile")


class SwCongestionView(APIView):
    """GET /api/stocks/sw/congestion —— 读取申万行业拥挤度矩阵。

    查询参数：
    - ``level``：``1`` 或 ``2``，缺省同时返回两级
    - ``start`` / ``end``：YYYY-MM-DD，缺省为最近 ``days`` 个交易日
    - ``days``：缺省 30，最大 250；显式区间同样不能超过 250 个交易日
    """

    def get(self, request):
        try:
            level = request.query_params.get("level")
            start = _parse_date(request.query_params.get("start"), "start")
            end = _parse_date(request.query_params.get("end"), "end")
            days = _parse_days(request.query_params.get("days"))
            level_filter = _parse_level(level)
        except ValueError as exc:
            return Response(_error("INVALID_ARGUMENT", str(exc)),
                            status=status.HTTP_400_BAD_REQUEST)

        conn = None
        try:
            conn = get_conn()
            available = _available_range(conn)
            if not available:
                return Response(_error("SW_CONGESTION_UNAVAILABLE", "申万行业拥挤度暂无数据"),
                                status=status.HTTP_503_SERVICE_UNAVAILABLE)

            try:
                window = _resolve_window(start, end, days, available)
            except ValueError as exc:
                return Response(_error("INVALID_ARGUMENT", str(exc)),
                                status=status.HTTP_400_BAD_REQUEST)
            if window is None:
                return Response(_error("SW_CONGESTION_NOT_FOUND", "所选区间没有拥挤度数据"),
                                status=status.HTTP_404_NOT_FOUND)
            window_start, window_end = window

            # 只有 start 才是严格区间（start..end/覆盖终点），必须先在库里数
            # 交易日；只给 end 或什么都不给时按「最近 days 个交易日」处理，
            # 由 _load_matrix 的 max_days 截断，不能把 2010 年以来的全历史拉回。
            max_days = None if start else days
            if max_days is None and _count_dates(conn, window_start, window_end) > MAX_DAYS:
                return Response(_error("INVALID_ARGUMENT", f"区间最多 {MAX_DAYS} 个交易日"),
                                status=status.HTTP_400_BAD_REQUEST)

            payload = _load_matrix(conn, window_start, window_end, level_filter, max_days)
            if not payload["dates"]:
                return Response(_error("SW_CONGESTION_NOT_FOUND", "所选区间没有拥挤度数据"),
                                status=status.HTTP_404_NOT_FOUND)
        except Exception:
            logger.exception("申万行业拥挤度查询未预期失败")
            return Response(_error("SW_CONGESTION_UNAVAILABLE", "申万行业拥挤度暂不可用"),
                            status=status.HTTP_503_SERVICE_UNAVAILABLE)
        finally:
            if conn is not None:
                put_conn(conn)

        return Response({
            "contractVersion": CONTRACT_VERSION,
            "success": True,
            "market": MARKET,
            "coverageStart": available[0],
            "coverageEnd": available[1],
            "dates": payload["dates"],
            "levels": payload["levels"],
        })


class SwCongestionRefreshView(ManualJobView):
    """检查源数据后，手动触发申万行业拥挤度全历史重算。"""

    job_func = "stocks.tasks.sw_congestion_update:sw_congestion_job"
    job_name = "申万行业拥挤度重算"

    def _source_payload(self, request):
        """单次请求内复用检查结果，避免 GET/POST 重复连接 ClickHouse。"""
        cached = getattr(request, "_sw_congestion_source_payload", None)
        if cached is not None:
            return cached

        conn = None
        coverage_start = None
        coverage_end = None
        try:
            conn = get_conn()
            available = _available_range(conn)
            if available:
                coverage_start, coverage_end = available
            result = validate_congestion_sources(conn)
        except CalendarSyncError as exc:
            message = f"交易日历不可用：{exc}"
            result = {
                "ready": False,
                "status": "unavailable",
                "message": message,
                "checks": {},
                "issues": [message],
            }
        except Exception as exc:
            logger.exception("申万行业拥挤度源数据检查失败")
            message = f"源数据检查失败：{exc}"
            result = {
                "ready": False,
                "status": "unavailable",
                "message": message,
                "checks": {},
                "issues": [message],
            }
        finally:
            if conn is not None:
                put_conn(conn)

        payload = {
            "coverageStart": coverage_start,
            "coverageEnd": coverage_end,
            "checks": result,
        }
        request._sw_congestion_source_payload = payload
        return payload

    def job_arguments(self, request):
        """手动入口一律强制重算。

        定时任务会在「表内已覆盖到目标交易日」时跳过，手动点击是用户明确
        要求补算（尤其是想补上某天失败漏掉的交易日），不能被这个跳过挡住。
        """
        return [], {"force": True}

    def extra_payload(self, request):
        return self._source_payload(request)

    def post(self, request):
        active = self.active_run()
        if active:
            return Response({
                "success": True,
                "task": serialize_run(active),
                "message": f"{self.job_name}已在运行或排队",
                **self.extra_payload(request),
            }, status=status.HTTP_202_ACCEPTED)

        source_payload = self._source_payload(request)
        source = source_payload["checks"]
        if source["status"] == "unavailable":
            return Response({
                "success": False,
                "message": source["message"],
                **source_payload,
            }, status=status.HTTP_503_SERVICE_UNAVAILABLE)
        if not source["ready"]:
            return Response({
                "success": False,
                "message": source["message"],
                **source_payload,
            }, status=status.HTTP_400_BAD_REQUEST)

        return super().post(request)


def _error(code, message):
    return {
        "contractVersion": CONTRACT_VERSION,
        "success": False,
        "code": code,
        "message": message,
    }


def _parse_days(value):
    if value in (None, ""):
        return DEFAULT_DAYS
    try:
        days = int(value)
    except (TypeError, ValueError):
        raise ValueError("days 必须是整数")
    if days < 1:
        raise ValueError("days 必须大于 0")
    return min(days, MAX_DAYS)


def _parse_level(value):
    if value in (None, "", "all"):
        return None
    text = str(value).strip()
    if text not in ("1", "2"):
        raise ValueError("level 只能是 1 或 2")
    return text


def _parse_date(value, name):
    """把 YYYY-MM-DD 查询参数解析成 date；空值表示不限制。"""
    if value in (None, ""):
        return None
    text = str(value).strip()
    try:
        return datetime.strptime(text, "%Y-%m-%d").date()
    except (TypeError, ValueError):
        raise ValueError(f"{name} 必须是 YYYY-MM-DD")


def _available_range(conn):
    """表内实际覆盖的起止日期。"""
    rows = conn.execute(
        "SELECT min(date), max(date) FROM sw_congestion"
    )
    if not rows:
        return (None, None)
    start, end = rows[0]
    if not start or not end:
        return (None, None)
    return (str(start)[:10], str(end)[:10])


def _resolve_window(start, end, days, available):
    """把请求区间裁剪到实际覆盖范围内。

    请求超出覆盖时按「取交集」处理而不是报错：展示场景更关心「能给我多少」。
    但完全落在覆盖范围之外的区间应返回 ``None`` 由调用方回 404，不能像旧实现
    那样重置成整段覆盖——那会让 ``start=2030-01-01`` 一次拉回全部历史。
    ``start`` / ``end`` 是 ``date``；``available`` 是表内实际覆盖的 ISO 字符串。
    """
    coverage_start = datetime.strptime(available[0], "%Y-%m-%d").date()
    coverage_end = datetime.strptime(available[1], "%Y-%m-%d").date()

    if start and end and start > end:
        raise ValueError("start 不能晚于 end")
    if start and start > coverage_end:
        return None
    if end and end < coverage_start:
        return None

    window_end = min(end, coverage_end) if end else coverage_end
    if start:
        window_start = max(start, coverage_start)
    else:
        window_start = (window_end - timedelta(days=int(days * 1.6) + 10))
        window_start = max(window_start, coverage_start)
    if window_start > window_end:
        return None
    return window_start, window_end


def _count_dates(conn, start, end):
    """区间内的交易日数量，用于在读取前执行单次查询上限。"""
    rows = conn.execute(
        "SELECT uniqExact(toDate(date)) FROM sw_congestion "
        "WHERE date >= %(start)s AND date <= %(end)s",
        {"start": start.isoformat(), "end": end.isoformat()},
    )
    return int(rows[0][0]) if rows and rows[0] else 0


def _load_matrix(conn, start, end, level_filter, max_days=None):
    """读取区间内的拥挤度矩阵。

    直接读 ``sw_congestion`` 基表，按 ``(IndustryCode, date)`` 取
    ``argMax(_version)``，避免 ReplacingMergeTree 异步合并期间读到同一 key
    的多个版本。``start`` / ``end`` 是 ``date``。
    """
    conditions = ["date >= %(start)s", "date <= %(end)s"]
    params = {"start": start.isoformat(), "end": end.isoformat()}
    if level_filter:
        conditions.append("IndustryLevel = %(level)s")
        params["level"] = level_filter

    # days 语义是「最近 N 个交易日」：先按日期去重取末尾 N 天，再取这些天的行。
    # 不这样做的话，按自然日估算窗口会多带出几个交易日。
    date_filter = ""
    if max_days:
        date_filter = f"""
          AND date IN (
            SELECT date FROM sw_congestion
            WHERE date >= %(start)s AND date <= %(end)s
            GROUP BY date ORDER BY date DESC LIMIT {int(max_days)}
          )
        """
    sql = f"""
    SELECT
      toDate(date) AS day,
      IndustryCode,
      argMax(IndustryName, _version)     AS name,
      argMax(IndustryLevel, _version)    AS level,
      argMax(ParentIndustry, _version)   AS parent,
      argMax(ConstituentCount, _version) AS n,
      argMax(turnoverRate, _version)     AS turnover_rate,
      argMax(amountRatio, _version)      AS amount_ratio,
      argMax(turnoverRateFQuantile, _version)    AS q_turnover,
      argMax(amountCongestionQuantile, _version) AS q_amount
    FROM sw_congestion
    WHERE {' AND '.join(conditions)}{date_filter}
    GROUP BY IndustryCode, date
    ORDER BY date, IndustryCode
    """
    rows = conn.execute(sql, params)

    # 先收集日期轴，再按行业装配序列，保证矩阵的列与行严格对齐。
    dates: list = []
    date_index: dict = {}
    by_code: dict = {}
    meta: dict = {}
    for day, code, name, level, parent, n, turnover_rate, amount_ratio, q_turnover, q_amount in rows:
        day = str(day)[:10]
        if day not in date_index:
            date_index[day] = len(dates)
            dates.append(day)
        entry = by_code.setdefault(code, {
            "turnoverRateFQuantile": [],
            "amountCongestionQuantile": [],
        })
        entry["turnoverRateFQuantile"].append([date_index[day], float(q_turnover)])
        entry["amountCongestionQuantile"].append([date_index[day], float(q_amount)])
        meta[code] = {
            "code": code,
            "name": str(name),
            "level": str(level),
            "parent": str(parent or ""),
            "constituentCount": int(n),
            "latestTurnoverRate": round(float(turnover_rate), 8),
            "latestAmountRatio": round(float(amount_ratio), 8),
        }

    levels: dict = {}
    for code, entry in by_code.items():
        info = meta[code]
        latest_q = {
            "turnoverRateFQuantile": 0.0,
            "amountCongestionQuantile": 0.0,
        }
        for field in METRIC_FIELDS:
            series = sorted(entry[field])
            if series:
                latest_q[field] = series[-1][1]
        info["latestTurnoverRateFQuantile"] = round(latest_q["turnoverRateFQuantile"], 2)
        info["latestAmountCongestionQuantile"] = round(latest_q["amountCongestionQuantile"], 2)
        info["series"] = {
            field: [[index, value] for index, value in sorted(entry[field])]
            for field in METRIC_FIELDS
        }
        levels.setdefault(info["level"], []).append(info)

    # 每级内按「当日指标1分位」降序，前端直接按这个顺序渲染排行。
    for level_key in levels:
        levels[level_key].sort(
            key=lambda item: item["latestTurnoverRateFQuantile"], reverse=True)

    return {"dates": dates, "levels": levels}
