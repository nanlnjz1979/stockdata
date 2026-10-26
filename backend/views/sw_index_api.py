"""申万指数日频数据更新接口（数据源：akshare）。

路由：
- POST /api/stocks/sw/index/update   启动一次更新（body 可带 start/end，缺省增量）
- GET  /api/stocks/sw/index/status   进度
- POST /api/stocks/sw/index/stop     请求停止

采集与落库逻辑在 `stocks/tasks/sw_akshare_update.py`，这里只做薄封装。
"""

import logging
from datetime import datetime

from rest_framework.views import APIView
from rest_framework.response import Response

from stocks.tasks import sw_akshare_update

logger = logging.getLogger(__name__)


def _parse_date(value):
    """接受 'YYYY-MM-DD' / 'YYYY-MM-DDTHH:MM:SS' / date；无法解析返回 None。"""
    if value in (None, ""):
        return None
    text = str(value).strip().split("T")[0].split(" ")[0]
    try:
        return datetime.strptime(text, "%Y-%m-%d").date()
    except ValueError:
        return None


class SWIndexUpdateStartView(APIView):
    """POST /api/stocks/sw/index/update —— 启动一次申万指数更新。

    请求体或查询串可选 ``start``/``end``（YYYY-MM-DD）；缺省则由采集侧做增量。
    查询串也支持是为了让前端用「无请求体」的简单请求提交（避免 CORS 预检）。
    """

    def post(self, request):
        data = request.data or {}
        start = _parse_date(data.get("start") or request.query_params.get("start"))
        end = _parse_date(data.get("end") or request.query_params.get("end"))
        result = sw_akshare_update.start_update(start, end)
        return Response({"success": bool(result.get("started")), **result})


class SWIndexUpdateStatusView(APIView):
    """GET /api/stocks/sw/index/status —— 读取更新进度。"""

    def get(self, request):
        return Response({"success": True, "data": sw_akshare_update.get_state()})


class SWIndexUpdateStopView(APIView):
    """POST /api/stocks/sw/index/stop —— 请求停止正在进行的更新。"""

    def post(self, request):
        return Response({"success": True, **sw_akshare_update.stop_update()})
