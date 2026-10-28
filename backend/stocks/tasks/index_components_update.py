"""指数成份采集（队列任务，与 INDEX_Update 同一套模式）。

生成阶段：取指数列表（akshare），按模式挑出要抓的指数入队——``incremental``
跳过本地已有 CSV 的（断点续传），``refresh`` 全量重抓。队列里已有同代码任务的
跳过。

执行阶段：抓单个指数的成份股写 CSV，不碰 ClickHouse。装载是整目录的批量操作，
由队列跑空后的 ``finalize`` 统一触发。

成份股半年调样一次，天天全量重抓没有意义；定时计划因此只在周六生成任务。
"""

import json
import logging
import os
from datetime import datetime
from typing import Dict, Optional

from .base import BaseTask, active_codes

logger = logging.getLogger(__name__)


class IndexComponentsTask(BaseTask):
    """指数成份抓取（队列任务）。

    ``params`` 支持 ``mode``：``incremental``（默认，跳过已有 CSV）或
    ``refresh``（全量重抓）。
    """

    def __init__(self, orm=None):
        super().__init__(orm, task_type="", task_desc="", params=None, priority=0)

    @classmethod
    def taskID(cls) -> str:
        return "INDEX_COMPONENTS_Update"

    def _read_params(self, params_str: Optional[str] = None) -> Dict:
        if params_str:
            self.params_str = params_str
        try:
            return json.loads(self.params_str or "{}")
        except Exception:
            return {}

    def generate(self, task_type: str, task_desc: str = "", params: Optional[Dict] = None,
                 priority: int = 1, conn=None, dry_run: bool = False) -> Dict[str, int]:
        """取指数列表并逐个入队。"""
        params = params or {}
        mode = str(params.get("mode") or "incremental").strip().lower()
        if mode not in ("incremental", "refresh"):
            mode = "incremental"
        force = str(params.get("force", "")).lower() in ("1", "true", "yes")

        # 成份股半年调样一次，非周六不生成（定时计划用这个口径）；手工触发带
        # force=True 不受限制——点了按钮却什么都没生成会让人以为功能坏了。
        if not force and datetime.now().weekday() != 5:
            logger.info("[指数成份任务] 非周六且未强制，跳过生成")
            return {"generated": 0, "skipped_duplicate": 0, "skipped_no_range": 0,
                    "total": 0, "dry_run": dry_run, "mode": mode,
                    "skipped_reason": "指数成份只在周六更新"}

        from global_config.data_fetch import AkshareFetcher
        from views.index_components_views import components_csv_path

        indices = AkshareFetcher().get_all_indices()
        if not indices:
            raise RuntimeError("无法获取指数列表，请检查 AkShare 数据源或网络连接")

        pending = []
        skipped_existing = 0
        for item in indices:
            code = item.get("code")
            if not code:
                continue
            # 增量模式跳过已落盘的 CSV（断点续传）；refresh 模式全量重抓
            if mode == "incremental" and os.path.exists(components_csv_path(code)):
                skipped_existing += 1
                continue
            pending.append((code, item.get("name") or code))

        if not pending:
            logger.info("[指数成份任务] 没有待抓的指数 mode=%s", mode)
            return {"generated": 0, "skipped_duplicate": 0, "skipped_no_range": skipped_existing,
                    "total": len(indices), "dry_run": dry_run, "mode": mode}

        active = active_codes(self.orm, task_type)

        generated = 0
        skipped = 0
        for code, name in pending:
            if code in active:
                skipped += 1
                continue
            if dry_run:
                generated += 1
                active.add(code)
                continue
            self.task_type = task_type
            self.task_desc = f"指数成份 {code} {name}"
            self.params_str = json.dumps({"code": code, "name": name, "mode": mode},
                                         ensure_ascii=False)
            self.priority = priority
            super().generate()
            generated += 1
            active.add(code)

        logger.info(
            "[指数成份任务] 生成完成%s mode=%s generated=%d skipped_duplicate=%d "
            "skipped_existing=%d total=%d",
            "(预览)" if dry_run else "", mode, generated, skipped, skipped_existing, len(indices),
        )
        return {"generated": generated, "skipped_duplicate": skipped,
                "skipped_no_range": skipped_existing, "total": len(indices),
                "dry_run": dry_run, "mode": mode}

    def run(self, conn=None, params_str: Optional[str] = None) -> bool:
        """抓一个指数的成份股写 CSV；没有成份股算失败（与线程版口径一致）。"""
        params = self._read_params(params_str)
        code = params.get("code")
        if not code:
            logger.error("[指数成份任务] 缺少 code: %s", params)
            return False

        from views.index_components_views import fetch_index_components_csv

        success, _count, error = fetch_index_components_csv(code, params.get("name") or code)
        if not success:
            logger.error("[指数成份] %s 失败: %s", code, error)
        return success

    @classmethod
    def finalize(cls, stats=None, task_ids=None):
        """队列跑空后把整个 CSV 目录装载进 ClickHouse（stock_index）。"""
        from views.restore_backup import trigger_load_after_download

        result = {}
        trigger_load_after_download(
            result, 'data/index_components', 'data/index_components', 'stock_index',
            source_task_ids=task_ids,
        )
        return result.get('load_message')
