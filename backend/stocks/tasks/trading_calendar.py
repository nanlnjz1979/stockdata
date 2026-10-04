import logging

from db.db_pool import get_conn, put_conn
from stocks.trading_calendar import sync_trading_calendar

logger = logging.getLogger(__name__)


def sync_trading_calendar_job():
    """django-q entry point for the daily full calendar snapshot."""
    conn = get_conn()
    try:
        snapshot_id = sync_trading_calendar(conn)
        logger.info("交易日历同步完成 snapshot_id=%s", snapshot_id)
        return snapshot_id
    finally:
        put_conn(conn)
