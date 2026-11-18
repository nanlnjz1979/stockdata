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


def _normalize_requested_codes(value) -> list[str]:
    """把手工补数的 ``codes`` 参数规整成去重、保序的代码列表。"""
    if value is None:
        return []
    if isinstance(value, str):
        values = value.split(',')
    elif isinstance(value, (list, tuple, set)):
        values = value
    else:
        values = [value]

    codes: list[str] = []
    seen = set()
    for item in values:
        code = str(item or '').strip()
        if code and code not in seen:
            seen.add(code)
            codes.append(code)
    return codes



def _is_suspended_today(code: str) -> bool:
    """判断该股票今天是否停牌；判定失败时返回 False（不跳过）。"""
    from datetime import date as _date

    try:
        from stocks import suspension

        return suspension.is_suspended(str(code or '').strip(), trade_date=_date.today())
    except Exception as exc:  # noqa: BLE001
        logger.warning("[复权因子] 停牌判定失败 code=%s: %s", code, exc)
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
        catalog_codes = [str(item.get("code")) for item in basics if item.get("code")]
        requested_codes = _normalize_requested_codes(params.get("codes"))
        unknown_codes: list[str] = []
        if requested_codes:
            catalog_set = set(catalog_codes)
            codes = [code for code in requested_codes if code in catalog_set]
            unknown_codes = [code for code in requested_codes if code not in catalog_set]
        else:
            codes = catalog_codes
        if not codes:
            if requested_codes:
                raise RuntimeError("请求的股票代码不在 A 股基础信息目录中")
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

        logger.info("[复权因子任务] 生成完成%s generated=%d skipped_duplicate=%d total=%d unknown=%d",
                    "(预览)" if dry_run else "", generated, skipped, len(codes), len(unknown_codes))
        return {"generated": generated, "skipped_duplicate": skipped,
                "total": len(codes), "dry_run": dry_run,
                "unknown_codes": unknown_codes}

    def run(self, conn=None, params_str=None) -> bool:
        """抓一只股票的复权因子写 CSV；没有有效数据也算失败（与线程版口径一致）。"""
        params = self._read_params(params_str)
        code = params.get("code")
        if not code:
            logger.error("[复权因子任务] 缺少 code: %s", params)
            self.record_error(f"缺少 code 参数: {params}")
            return False

        # 停牌股当天没有成交，复权因子也没有新变化可抓。跳过它，避免
        # 「所有数据源都返回空」被判成失败后反复重试（2026-11-06 实测
        # 688121/688146/688147/002588 等停牌股在复权因子链路上失败）。
        if _is_suspended_today(code):
            logger.info("[复权因子] %s 停牌，跳过抓取", code)
            self.no_new_data = True
            return True

        from views.adjust_factor_views import fetch_adjust_factor_csv

        success, _count, error = fetch_adjust_factor_csv(code)
        if not success:
            logger.error("[复权因子] %s 失败: %s", code, error)
            # 失败原因落进任务表（record_error -> last_error -> 队列 worker
            # 写 error_message）：2026-10-28 复权因子熔断时面板只显示
            # 「任务表里没有错误信息」，就是因为这里没记录。
            self.record_error(str(error or "未知错误"))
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
