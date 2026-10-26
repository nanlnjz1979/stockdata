"""股票基础信息定时同步。

stock_info 表是 QWeSDK 选股器（stock_info_v）的数据源，但历史上只有
「FileConfig 缓存未命中」时才会写库，缓存存在就永远不刷新——表里一直是 0 行。
这里每天 06:30 强制拉一次，新上市/改名/退市第二天就能反映出来。
"""

import logging

logger = logging.getLogger(__name__)


def stock_info_sync_job():
    """调度入口：强制刷新股票基础信息并写 stock_info。"""
    from global_config.stock_info import StockInfo

    try:
        count = StockInfo.refresh_all()
    except Exception as exc:
        logger.exception("[股票信息] 同步失败")
        return f"failed: {exc}"
    return f"done: {count} 只"
