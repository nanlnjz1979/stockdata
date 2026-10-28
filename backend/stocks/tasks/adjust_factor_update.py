"""复权因子的定时刷新（队列任务）。

因子只在除权除息日变化，全量重抓 4800 只很重，所以不每天生成任务：每周六或
因子明显过期时才生成，其余日子 ``generate`` 直接返回 0。抓取复用
``views.adjust_factor_views.fetch_adjust_factor_csv``——和「数据更新 → 复权因子」
按钮是同一条链路，避免两份代码各自演化。

装载是整目录的批量操作，放在 ``finalize`` 里，由队列跑空后统一触发。

背景：这张表曾经停在 2026-07-02，之后所有 qfq/hfq 视图都拿旧因子换算，
复权价失真却没有任何告警。
"""

import json
import logging
from datetime import datetime

from .base import BaseTask, active_codes

logger = logging.getLogger(__name__)

# 因子落后超过这个天数就视为过期，非周六也要补一次
STALE_DAYS = 10


def _factor_is_stale() -> bool:
    """复权因子是否明显落后于行情基表。

    查不到（ClickHouse 不可用）时返回 False：此时启动抓取也装载不进去，
    交给下一次调度重试即可。
    """
    try:
        from db.db_pool import get_conn, put_conn

        conn = get_conn()
        try:
            rows = conn.execute(
                "SELECT (SELECT max(date) FROM default.stock_daily), "
                "(SELECT max(date) FROM default.fq_factor)"
            )
        finally:
            put_conn(conn)
        if not rows or not rows[0] or rows[0][0] is None or rows[0][1] is None:
            return False
        base_last, factor_last = rows[0][0], rows[0][1]
        if hasattr(base_last, "date"):
            base_last = base_last.date()
        if hasattr(factor_last, "date"):
            factor_last = factor_last.date()
        return (base_last - factor_last).days > STALE_DAYS
    except Exception as exc:
        logger.warning("[复权因子] 检查因子时效失败: %s", exc)
        return False



class AdjustFactorTask(BaseTask):
    """复权因子刷新（队列任务，与 INDEX_Update 同一套模式）。

    生成阶段：取股票基础信息里的全部代码入队，队列里已有的跳过。默认只在周六
    或因子明显过期时才生成——因子只在除权日变化，全量重抓 4800 只很重；手动
    触发带 ``force=True`` 时不受这个限制。

    执行阶段：抓单只股票的前/后复权因子写 CSV。装载是整目录的批量操作，由队列
    跑空后的收尾统一触发，不在单个任务里做。
    """

    def __init__(self, orm=None):
        super().__init__(orm, task_type="", task_desc="", params=None, priority=0)

    @classmethod
    def taskID(cls) -> str:
        return "ADJUST_FACTOR_Update"

    def _read_params(self, params_str=None):
        if params_str:
            self.params_str = params_str
        try:
            return json.loads(self.params_str or "{}")
        except Exception:
            return {}

    def generate(self, task_type: str, task_desc: str = "", params=None,
                 priority: int = 1, conn=None, dry_run: bool = False):
        params = params or {}
        force = str(params.get("force", "")).lower() in ("1", "true", "yes")
        if not force and datetime.now().weekday() != 5 and not _factor_is_stale():
            return {"generated": 0, "skipped_duplicate": 0, "total": 0,
                    "dry_run": dry_run, "skipped_reason": "非周六且复权因子未过期"}

        from global_config.stock_info import StockInfo

        basics = StockInfo.get_all_stocks()
        codes = [item.get("code") for item in basics if item.get("code")]
        if not codes:
            raise RuntimeError("股票基础信息为空，无法生成复权因子任务")

        active = active_codes(self.orm, task_type)

        generated = 0
        skipped = 0
        for code in codes:
            if code in active:
                skipped += 1
                continue
            if dry_run:
                generated += 1
                active.add(code)
                continue
            self.task_type = task_type
            self.task_desc = f"复权因子 {code}"
            self.params_str = json.dumps({"code": code}, ensure_ascii=False)
            self.priority = priority
            super().generate()
            generated += 1
            active.add(code)

        logger.info("[复权因子任务] 生成完成%s generated=%d skipped_duplicate=%d total=%d",
                    "(预览)" if dry_run else "", generated, skipped, len(codes))
        return {"generated": generated, "skipped_duplicate": skipped,
                "total": len(codes), "dry_run": dry_run}

    def run(self, conn=None, params_str=None) -> bool:
        """抓一只股票的复权因子写 CSV；没有有效数据也算失败（与线程版口径一致）。"""
        params = self._read_params(params_str)
        code = params.get("code")
        if not code:
            logger.error("[复权因子任务] 缺少 code: %s", params)
            return False
        from views.adjust_factor_views import fetch_adjust_factor_csv

        success, _count, error = fetch_adjust_factor_csv(code)
        if not success:
            logger.error("[复权因子] %s 失败: %s", code, error)
        return success

    @classmethod
    def finalize(cls, stats=None, task_ids=None):
        """队列跑空后把整个 CSV 目录装载进 ClickHouse。

        装载按目录批量做，放进单个任务里会重复执行 N 次；由队列在最后一个工作
        线程退出时调用一次。
        """
        from views.restore_backup import trigger_load_after_download

        result = {}
        trigger_load_after_download(
            result, 'data/adjust_factors', 'data/adjust_factors', 'fq_factor',
            source_task_ids=task_ids,
        )
        return result.get('load_message')
