import logging

from db.db_pool import get_conn, put_conn
from stocks.notifications import send_alert
from stocks.trading_calendar import calendar_expiry_info, sync_trading_calendar

logger = logging.getLogger(__name__)

# 临近到期时在这些剩余天数上推送告警。每日任务若每天都发，90 天会刷 90 条，
# 反而没人看；只在里程碑日推送，到期后每天推（那时确实需要持续提醒）。
ALERT_MILESTONE_DAYS = (30, 14, 7, 3, 1, 0)


def _alert_if_expiring():
    """检查日历到期情况并告警。

    日历到期后不会报错而是静默降级：is_trading_day 抛异常、调用方捕获后跳过，
    缺失数据检测会无声失效。故在每日任务里主动检查并推送。
    """
    expiry = calendar_expiry_info()
    state = expiry["state"]
    if state == "ok":
        return

    message = expiry["message"]
    if state == "expired":
        # 已过期：每次任务都提醒，因为依赖日历的检查正在失效
        logger.warning("交易日历已过期: %s", message)
        send_alert("交易日历已过期", message, level="error", extra=expiry)
        return

    logger.warning("交易日历临近到期: %s", message)
    if expiry["days_remaining"] in ALERT_MILESTONE_DAYS:
        send_alert("交易日历临近到期", message, level="warning", extra=expiry)


def sync_trading_calendar_job():
    """轻量调度器入口：每日同步一份完整交易日历快照，并做到期检查。

    返回本次快照的 snapshot_id。同步失败时仍会执行到期检查（两者解耦），
    随后把同步异常重新抛出，交由调度器记录为任务失败。
    """
    conn = get_conn()
    snapshot_id = None
    sync_error = None
    try:
        snapshot_id = sync_trading_calendar(conn)
        logger.info("交易日历同步完成 snapshot_id=%s", snapshot_id)
    except Exception as exc:
        sync_error = exc
        logger.exception("交易日历同步失败")
    finally:
        put_conn(conn)

    # 到期检查与同步解耦：无论同步成败都要检查，同步失败不应吞掉到期告警
    try:
        _alert_if_expiring()
    except Exception:
        logger.exception("交易日历到期检查失败")

    if sync_error is not None:
        raise sync_error
    return snapshot_id
