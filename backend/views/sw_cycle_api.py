"""申万行业周期状态只读查询接口（供 Helix 消费，私网访问）。

路由：``GET /api/stocks/sw/cycle``

与拥挤度接口的差别：本接口在**请求时**用既有的 ``sw_congestion`` 与
``sw_index`` 计算周期状态，不落库、不建新表。周期状态描述的是「当前」，
落库反而会让口径调整时历史值与新值对不上。

契约版本 1.1.0 的 schema 与样例在 ``backend/contracts/sw-cycle/v1/``。
错误语义与拥挤度接口一致：参数非法 400、无数据 404、其它失败 503。
"""

import logging
from datetime import date, datetime

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from db.db_pool import get_conn, put_conn
from stocks.sw_cycle import (
    DEFAULT_DAYS,
    MAX_DAYS,
    CycleError,
    build_payload,
)

logger = logging.getLogger(__name__)

CONTRACT_VERSION = "1.1.0"


class SwCycleView(APIView):
    """GET /api/stocks/sw/cycle —— 读取申万行业周期状态。

    查询参数：
    - ``level``：``1`` 或 ``2``，缺省 ``2``
    - ``days``：最近 N 个交易日，缺省 30，最大 250
    """

    def get(self, request):
        try:
            level = _parse_level(request.query_params.get("level"))
            days = _parse_days(request.query_params.get("days"))
        except ValueError as exc:
            return Response(_error("INVALID_ARGUMENT", str(exc)),
                            status=status.HTTP_400_BAD_REQUEST)

        conn = None
        try:
            conn = get_conn()
            payload = build_payload(conn, level=level, days=days)
        except CycleError as exc:
            message = str(exc)
            code = ("SW_CYCLE_NOT_FOUND"
                    if "没有" in message else "SW_CYCLE_UNAVAILABLE")
            http_status = (status.HTTP_404_NOT_FOUND
                           if code == "SW_CYCLE_NOT_FOUND"
                           else status.HTTP_503_SERVICE_UNAVAILABLE)
            return Response(_error(code, message), status=http_status)
        except Exception:
            logger.exception("申万行业周期状态查询未预期失败")
            return Response(_error("SW_CYCLE_UNAVAILABLE", "申万行业周期状态暂不可用"),
                            status=status.HTTP_503_SERVICE_UNAVAILABLE)
        finally:
            if conn is not None:
                put_conn(conn)

        return Response(payload)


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
        return "2"
    text = str(value).strip()
    if text not in ("1", "2"):
        raise ValueError("level 只能是 1 或 2")
    return text

