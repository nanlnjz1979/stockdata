"""申万行业拥挤度计算任务。

由 scheduler_light 每日调度（在股票日线增量之后），把
``stock_daily`` + ``sw_industry_stocks`` 的聚合结果算成分位数写进
``sw_congestion``。

分位数必须用整段历史作参照系，所以**增量重算时也要带上历史起点**：
只算最近一天会让分位退化成「相对最近 N 天」，与乐咕口径不一致。
因此每次都从 HISTORY_START 重算全量；单行业约 4000 个交易日，131 个二级 +
31 个一级共 66 万行，实测 8 秒内完成。

任务返回值遵循调度器约定（见 ``scheduler_light._outcome_is_success``）：
成功返回 ``done: ...``，失败返回 ``failed: ...``。
"""

import logging
from datetime import datetime

from db.db_pool import get_conn, put_conn
from stocks.sw_congestion import (
    HISTORY_START,
    CongestionError,
    latest_stored_date,
    refresh,
    validate_congestion_sources,
)
from stocks.trading_calendar import CalendarSyncError

logger = logging.getLogger(__name__)


def sw_congestion_job(force: bool = False) -> str:
    """定时任务入口：重算并写入申万行业拥挤度。

    ``force=True`` 强制重算（手动按钮用）；默认在「表内数据已经覆盖到目标
    交易日」时跳过——周末与节假日目标交易日不前进，否则每天都会把 66 万行
    全历史重算重写一遍。
    """
    try:
        conn = get_conn()
        try:
            sources = validate_congestion_sources(conn)
            if not sources["ready"]:
                logger.warning("[申万拥挤度] 源数据不完整: %s", sources["issues"])
                return f"failed: 源数据不完整：{sources['message']}"
            target = (sources.get("checks") or {}).get("targetDate")
            stored = latest_stored_date(conn)
            if not force and target and stored and stored >= target:
                logger.info(
                    "[申万拥挤度] 已覆盖到目标交易日 %s（表内 %s），跳过",
                    target, stored,
                )
                return f"noop: 已是最新（覆盖到 {target}）"
            result = refresh(conn, start=HISTORY_START)
        finally:
            put_conn(conn)
    except CalendarSyncError as exc:
        logger.warning("[申万拥挤度] 交易日历不可用: %s", exc)
        return f"failed: 交易日历不可用：{exc}"
    except CongestionError as exc:
        logger.warning("[申万拥挤度] 没有可计算的行情数据: %s", exc)
        return f"failed: {exc}"
    except Exception as exc:
        logger.exception("[申万拥挤度] 计算失败")
        return f"failed: {exc}"

    if not result["rows"]:
        # 非交易日或行情尚未就绪时零写入不算失败，只记录，避免每天一条假失败。
        logger.info("[申万拥挤度] 本次无新数据")
        return f"noop: 无数据（{result['dateStart']} ~ {result['dateEnd']}）"

    logger.info(
        "[申万拥挤度] 完成 rows=%s industries=%s range=%s~%s",
        result["rows"], result["industries"], result["dateStart"], result["dateEnd"],
    )
    return (f"done: {result['dateStart']} ~ {result['dateEnd']}, "
            f"rows={result['rows']}, industries={result['industries']}")
