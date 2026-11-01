"""财务数据采集（队列任务，与 INDEX_Update 同一套模式）。

生成阶段：按模式挑出要抓的股票入队——``incremental`` 只挑本地还没有 CSV 的
（断点续传），``refresh`` 全量重下（财报季刷新）。队列里已有同代码任务的跳过。

执行阶段：抓单只股票的财务数据写 CSV，不碰 ClickHouse。装载是整目录的批量
操作，由队列跑空后的 ``finalize`` 统一触发。

财务数据没有增量接口，一年只出几次报表，每次都是整份重下覆盖同名 CSV。
"""

import json
import logging
from typing import Dict, Optional

from .base import BaseTask, active_codes

logger = logging.getLogger(__name__)


class FinancialDataTask(BaseTask):
    """财务数据抓取（队列任务）。

    ``params`` 支持 ``mode``：``incremental``（默认，只抓「本地最新报告期落后于
    新浪最新报告期」的股票）或 ``full``（全量重抓，用于首次接入或数据损坏）。
    """

    def __init__(self, orm=None):
        super().__init__(orm, task_type="", task_desc="", params=None, priority=0)

    @classmethod
    def taskID(cls) -> str:
        return "FINANCIAL_DATA_Update"

    def _read_params(self, params_str: Optional[str] = None) -> Dict:
        if params_str:
            self.params_str = params_str
        try:
            return json.loads(self.params_str or "{}")
        except Exception:
            return {}

    def generate(self, task_type: str, task_desc: str = "", params: Optional[Dict] = None,
                 priority: int = 1, conn=None, dry_run: bool = False) -> Dict[str, int]:
        """挑出待抓的股票代码并逐个入队。"""
        params = params or {}
        mode = str(params.get("mode") or "incremental").strip().lower()
        if mode not in ("incremental", "full"):
            mode = "incremental"

        from views.financial_data_views import select_pending_stock_codes

        codes, stats = select_pending_stock_codes(mode)
        if not codes:
            logger.info("[财务数据任务] 没有待抓的股票 mode=%s", mode)
            # nothing_pending：一只都不用抓（增量模式下即「已全部下载」），
            # 与「生成失败」区分开，接口据此给出不同文案
            return {"generated": 0, "skipped_duplicate": 0, "skipped_no_range": 0,
                    "skipped_fresh": stats.get("skipped_fresh", 0),
                    "total": 0, "dry_run": dry_run, "mode": mode,
                    "nothing_pending": True}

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
            self.task_desc = f"财务数据 {code}"
            self.params_str = json.dumps({"code": code, "mode": mode}, ensure_ascii=False)
            self.priority = priority
            super().generate()
            generated += 1
            active.add(code)

        logger.info("[财务数据任务] 生成完成%s mode=%s generated=%d skipped_duplicate=%d total=%d",
                    "(预览)" if dry_run else "", mode, generated, skipped, len(codes))
        return {"generated": generated, "skipped_duplicate": skipped,
                "skipped_fresh": stats.get("skipped_fresh", 0),
                "total": len(codes), "dry_run": dry_run, "mode": mode}

    def run(self, conn=None, params_str: Optional[str] = None) -> bool:
        """抓一只股票的财务数据写 CSV；没有有效数据算失败（与线程版口径一致）。"""
        params = self._read_params(params_str)
        code = params.get("code")
        if not code:
            logger.error("[财务数据任务] 缺少 code: %s", params)
            return False

        mode = params.get("mode") or "incremental"

        from stocks.financial_fetcher import fetch_with_backoff
        from views.financial_data_views import fetch_financial_csv

        try:
            success, _count, error = fetch_with_backoff(fetch_financial_csv, code, mode)
        except Exception as exc:
            logger.error("[财务数据] %s 重试耗尽: %s", code, exc)
            return False
        if not success:
            logger.error("[财务数据] %s 失败: %s", code, error)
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
            result, 'data/financial_data', 'data/financial_data', 'stock_fin',
            source_task_ids=task_ids,
        )
        return result.get('load_message')
