"""单只股票日线序列接口（供 Helix 拥挤度抽屉展开用，私网访问）。

路由：``GET /api/stocks/sw/constituents/<code>/daily``

按股票代码返回近 N 个交易日的 OHLC、成交量与换手率序列。全部在请求时
用既有表计算（前复权视图 ``stock_daily_qfq_v``），不落库、不建新表。

契约版本 1.0.0 的 schema 与样例在
``backend/contracts/sw-constituent-daily/v1/``。

与 ``sw-constituents`` 分开的原因：那个契约返回的是「当日一个截面」，
本接口返回时间序列；混在一起会让成分股列表的响应体积随成分股数量线性
膨胀，而抽屉一次只展开一只。
"""

import logging

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from db.db_pool import get_conn, put_conn
from stocks.sw_constituent_daily import (
    CONTRACT_VERSION,
    DEFAULT_DAYS,
    StockDailySeriesError,
    StockDailySeriesNotFound,
    _normalize_code,
    _normalize_days,
    load_series,
)

logger = logging.getLogger(__name__)


class SwConstituentDailyView(APIView):
    """GET /api/stocks/sw/constituents/<code>/daily —— 读取单只股票日线序列。

    路径参数：
    - ``code``：6 位股票代码

    查询参数：
    - ``days``：回看交易日数，缺省 30，最大 250
    - ``end``：可选截止日，``YYYY-MM-DD``；缺省取当天
    """

    def get(self, request, code):
        from datetime import date, datetime

        try:
            normalized_code = _normalize_code(code)
            days = _normalize_days(request.query_params.get("days"))
            end = _parse_end(request.query_params.get("end"))
        except ValueError as exc:
            return Response(_error("INVALID_ARGUMENT", str(exc)),
                            status=status.HTTP_400_BAD_REQUEST)
        except StockDailySeriesError as exc:
            return Response(_error("INVALID_ARGUMENT", str(exc)),
                            status=status.HTTP_400_BAD_REQUEST)

        conn = None
        try:
            conn = get_conn()
            payload = load_series(conn, normalized_code, end=end, days=days)
        except StockDailySeriesNotFound as exc:
            return Response(_error("STOCK_DAILY_SERIES_NOT_FOUND", str(exc)),
                            status=status.HTTP_404_NOT_FOUND)
        except StockDailySeriesError as exc:
            return Response(_error("INVALID_ARGUMENT", str(exc)),
                            status=status.HTTP_400_BAD_REQUEST)
        except Exception:
            logger.exception("单只股票日线序列查询未预期失败")
            return Response(_error("STOCK_DAILY_SERIES_UNAVAILABLE", "股票日线序列暂不可用"),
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


def _parse_end(raw):
    from datetime import date, datetime

    if raw in (None, ""):
        return date.today()
    try:
        return datetime.strptime(str(raw).strip(), "%Y-%m-%d").date()
    except ValueError:
        raise ValueError("end 必须是 YYYY-MM-DD")
