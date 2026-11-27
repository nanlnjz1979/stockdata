"""申万行业成分股只读查询接口（供 Helix 消费，私网访问）。

路由：``GET /api/stocks/sw/constituents``

按行业层级与行业名返回当前成分股、当日 / 5 日 / 20 日涨跌幅和行业
汇总。全部在请求时用既有表计算，不落库、不建新表。

契约版本 1.0.0 的 schema 与样例在 ``backend/contracts/sw-constituents/v1/``。
错误语义：参数非法 400、行业或行情不存在 404、其它失败 503。
"""

import logging
from datetime import date, datetime

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from db.db_pool import get_conn, put_conn
from stocks.sw_constituents import (
    CONTRACT_VERSION,
    ConstituentsNotFound,
    SwConstituentsError,
    build_payload,
)

logger = logging.getLogger(__name__)


class SwConstituentsView(APIView):
    """GET /api/stocks/sw/constituents —— 读取行业成分股行情。

    查询参数：
    - ``level``：``1`` 或 ``2``，必填
    - ``industry``：行业中文名，必填
    - ``end``：可选截止日，``YYYY-MM-DD``
    """

    def get(self, request):
        try:
            level, industry, end = _parse_query(request.query_params)
        except ValueError as exc:
            return Response(_error("INVALID_ARGUMENT", str(exc)),
                            status=status.HTTP_400_BAD_REQUEST)

        conn = None
        try:
            conn = get_conn()
            payload = build_payload(conn, level=level, industry=industry, end=end)
        except ConstituentsNotFound as exc:
            return Response(_error("SW_CONSTITUENTS_NOT_FOUND", str(exc)),
                            status=status.HTTP_404_NOT_FOUND)
        except SwConstituentsError as exc:
            return Response(_error("INVALID_ARGUMENT", str(exc)),
                            status=status.HTTP_400_BAD_REQUEST)
        except Exception:
            logger.exception("申万行业成分股查询未预期失败")
            return Response(_error("SW_CONSTITUENTS_UNAVAILABLE", "申万行业成分股暂不可用"),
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


def _parse_query(params):
    level = str(params.get("level") or "").strip()
    if level not in ("1", "2"):
        raise ValueError("level 只能是 1 或 2")

    industry = str(params.get("industry") or "").strip()
    if not industry:
        raise ValueError("industry 不能为空")

    end = None
    raw_end = params.get("end")
    if raw_end not in (None, ""):
        try:
            end = datetime.strptime(str(raw_end).strip(), "%Y-%m-%d").date()
        except ValueError:
            raise ValueError("end 必须是 YYYY-MM-DD")
    return level, industry, end or date.today()
