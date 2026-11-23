"""板块机会筛选只读查询接口（供 Helix 消费，私网访问）。

路由：``GET /api/stocks/sw/candidates``

与拥挤度/周期状态接口的差别：本接口把行业周期状态下沉到**个股层**，按可解释的
规则筛出候选集合，并给出「这只票通过了哪些规则」的证据。

口径与结论见 ``stocks/sw_candidates.py`` 的模块注释（2026-11-22 事件研究：
「板块内最强」被证伪、「个股自身不拥挤」是唯一被证实的正向层）。

错误语义与拥挤度接口一致：参数非法 400、无数据 404、其它失败 503。
"""

import logging
from datetime import datetime

from rest_framework import status
from rest_framework.response import Response
from rest_framework.views import APIView

from db.db_pool import get_conn, put_conn
from stocks.sw_candidates import (
    DEFAULT_ENABLE_FUNDAMENTAL,
    DEFAULT_ENABLE_MODERATE_GAIN,
    DEFAULT_ENABLE_NOT_CROWDED,
    DEFAULT_ENABLE_REL_STRONG,
    DEFAULT_REL_STRENGTH_MIN,
    DEFAULT_SELF_QUANTILE_MAX,
    DEFAULT_SINGLE_DAY_SHARE_MAX,
    CandidateError,
    compute_candidates,
)

logger = logging.getLogger(__name__)

CONTRACT_VERSION = "1.1.0"


class SwCandidatesView(APIView):
    """GET /api/stocks/sw/candidates —— 板块机会筛选。

    查询参数：
    - ``level``：``1`` 或 ``2``，缺省 ``2``
    - ``date``：YYYY-MM-DD，缺省为库内最新交易日（自动回退到最近交易日）
    - ``selfQuantileMax``：个股自身换手分位上限，缺省 70
    - ``relStrengthMin``：相对板块强度下限（百分点），缺省 15
    - ``singleDayShareMax``：最大单日涨幅占比上限，缺省 0.4
    - ``enableNotCrowded``：``0``/``false`` 关闭「不拥挤」分组，缺省开启
    - ``enableModerateGain``：``0``/``false`` 关闭「涨幅温和」分组，缺省开启
    - ``enableFundamental``：``1``/``true`` 时把基本面为正作为硬筛条件
    - ``enableRelStrong``：``1``/``true`` 时把「板块内强势」作为硬筛条件
      （研究已证伪该条件为负向，默认关闭，仅作对照）
    """

    def get(self, request):
        try:
            level = _parse_level(request.query_params.get("level"))
            as_of = _parse_date(request.query_params.get("date"))
            self_quantile_max = _parse_float(
                request.query_params.get("selfQuantileMax"), DEFAULT_SELF_QUANTILE_MAX,
                "selfQuantileMax", 0.0, 100.0)
            rel_strength_min = _parse_float(
                request.query_params.get("relStrengthMin"), DEFAULT_REL_STRENGTH_MIN,
                "relStrengthMin", -100.0, 100.0)
            single_day_share_max = _parse_float(
                request.query_params.get("singleDayShareMax"), DEFAULT_SINGLE_DAY_SHARE_MAX,
                "singleDayShareMax", 0.0, 1.0)
            enable_not_crowded = _parse_bool(
                request.query_params.get("enableNotCrowded"),
                DEFAULT_ENABLE_NOT_CROWDED)
            enable_moderate_gain = _parse_bool(
                request.query_params.get("enableModerateGain"),
                DEFAULT_ENABLE_MODERATE_GAIN)
            enable_fundamental = _parse_bool(
                request.query_params.get("enableFundamental"),
                DEFAULT_ENABLE_FUNDAMENTAL)
            enable_rel_strong = _parse_bool(
                request.query_params.get("enableRelStrong"),
                DEFAULT_ENABLE_REL_STRONG)
        except ValueError as exc:
            return Response(_error("INVALID_ARGUMENT", str(exc)),
                            status=status.HTTP_400_BAD_REQUEST)

        conn = None
        try:
            conn = get_conn()
            payload = compute_candidates(
                conn,
                level=level,
                end=as_of,
                self_quantile_max=self_quantile_max,
                rel_strength_min=rel_strength_min,
                single_day_share_max=single_day_share_max,
                enable_not_crowded=enable_not_crowded,
                enable_moderate_gain=enable_moderate_gain,
                enable_fundamental=enable_fundamental,
                enable_rel_strong=enable_rel_strong,
            )
        except CandidateError as exc:
            message = str(exc)
            code = ("SW_CANDIDATES_NOT_FOUND"
                    if "没有" in message else "SW_CANDIDATES_UNAVAILABLE")
            http_status = (status.HTTP_404_NOT_FOUND
                           if code == "SW_CANDIDATES_NOT_FOUND"
                           else status.HTTP_503_SERVICE_UNAVAILABLE)
            return Response(_error(code, message), status=http_status)
        except Exception:
            logger.exception("板块机会筛选查询未预期失败")
            return Response(_error("SW_CANDIDATES_UNAVAILABLE", "板块机会筛选暂不可用"),
                            status=status.HTTP_503_SERVICE_UNAVAILABLE)
        finally:
            if conn is not None:
                put_conn(conn)

        if not payload["industries"]:
            return Response(_error("SW_CANDIDATES_NOT_FOUND", "所选日期没有可用的行业数据"),
                            status=status.HTTP_404_NOT_FOUND)

        return Response({
            "contractVersion": CONTRACT_VERSION,
            "success": True,
            "market": "CN_A",
            "asOf": payload["asOf"],
            "industries": payload["industries"],
            "stocks": payload["stocks"],
            "summary": payload["summary"],
            "thresholds": {
                "selfQuantileMax": self_quantile_max,
                "relStrengthMin": rel_strength_min,
                "singleDayShareMax": single_day_share_max,
                "enableNotCrowded": enable_not_crowded,
                "enableModerateGain": enable_moderate_gain,
                "enableFundamental": enable_fundamental,
                "enableRelStrong": enable_rel_strong,
            },
        })


def _error(code, message):
    return {
        "contractVersion": CONTRACT_VERSION,
        "success": False,
        "code": code,
        "message": message,
    }


def _parse_level(value):
    if value in (None, "", "all"):
        return "2"
    text = str(value).strip()
    if text not in ("1", "2"):
        raise ValueError("level 只能是 1 或 2")
    return text


def _parse_date(value):
    if value in (None, ""):
        return None
    try:
        return datetime.strptime(str(value).strip()[:10], "%Y-%m-%d").date()
    except (TypeError, ValueError):
        raise ValueError("date 必须是 YYYY-MM-DD")


def _parse_float(value, default, name, minimum, maximum):
    if value in (None, ""):
        return default
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"{name} 必须是数字")
    if number < minimum or number > maximum:
        raise ValueError(f"{name} 必须在 {minimum} 与 {maximum} 之间")
    return number


def _parse_bool(value, default=False):
    """布尔查询参数：缺省时用默认值，显式传 0/false 才关闭。"""
    if value in (None, ""):
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "on"}
