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
        self.retryable = True
        self.counts_toward_circuit = True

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
                    "skipped_known_no_data": 0, "total": 0, "dry_run": dry_run,
                    "mode": mode, "skipped_reason": "指数成份只在周六更新"}

        # 同一自然日只生成一批 refresh。2026-11-07 19:33 进程重启后 16 条逾期
        # 日计划集中补跑，19:34 与 20:30 各生成 1789 / 1478 条 refresh 任务，
        # 10 线程并发把中证与新浪打到限流。快照型任务一天一次足够；preview 与
        # 手工 force 不受限。判定放在任务层而不是调度器：STOCK/ETF 这类按日期
        # 驱动的增量任务每个调度日都必须跑一次，全局去重会漏掉当天的行情。
        generated_today = getattr(self.orm, 'generated_tasks_today', None)
        if (not force and not dry_run and mode == 'refresh'
                and callable(generated_today) and generated_today(task_type)):
            logger.info("[指数成份任务] 今天已生成过 refresh 任务，跳过重复批次")
            return {"generated": 0, "skipped_duplicate": 0, "skipped_no_range": 0,
                    "skipped_known_no_data": 0, "total": 0, "dry_run": dry_run,
                    "mode": mode, "skipped_reason": "今天已生成过指数成份刷新任务"}

        # 已知「双源确定无成份」的指数不再入队：每个要白等约 18 秒（两个源各带
        # 指数退避），311 个就是 1.5 小时，还会把真实数据源故障计数顶到熔断。
        # 白名单来自任务表的 成功+no_data 终态，手工 force 可强制重查。
        skip_codes = set()
        no_data_loader = getattr(self.orm, 'known_no_data_codes', None)
        if not force and callable(no_data_loader):
            try:
                skip_codes = no_data_loader(task_type) or set()
            except Exception as exc:
                logger.warning("[指数成份任务] 读取无成份白名单失败，按全量生成: %s", exc)

        from global_config.data_fetch import AkshareFetcher
        from views.index_components_views import components_csv_path

        indices = AkshareFetcher().get_all_indices()
        if not indices:
            raise RuntimeError("无法获取指数列表，请检查 AkShare 数据源或网络连接")

        pending = []
        skipped_existing = 0
        skipped_no_data = 0
        for item in indices:
            code = item.get("code")
            if not code:
                continue
            if code in skip_codes:
                skipped_no_data += 1
                continue
            # 增量模式跳过已落盘的 CSV（断点续传）；refresh 模式全量重抓
            if mode == "incremental" and os.path.exists(components_csv_path(code)):
                skipped_existing += 1
                continue
            pending.append((code, item.get("name") or code))

        if not pending:
            logger.info("[指数成份任务] 没有待抓的指数 mode=%s", mode)
            return {"generated": 0, "skipped_duplicate": 0,
                    "skipped_no_range": skipped_existing,
                    "skipped_known_no_data": skipped_no_data,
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
            "skipped_existing=%d skipped_no_data=%d total=%d",
            "(预览)" if dry_run else "", mode, generated, skipped,
            skipped_existing, skipped_no_data, len(indices),
        )
        return {"generated": generated, "skipped_duplicate": skipped,
                "skipped_no_range": skipped_existing,
                "skipped_known_no_data": skipped_no_data,
                "total": len(indices), "dry_run": dry_run, "mode": mode}

    def run(self, conn=None, params_str: Optional[str] = None) -> bool:
        """抓一个指数的成份股写 CSV；双源确认无成份时按无数据处理。"""
        self.last_error = ''
        self.retryable = True
        self.counts_toward_circuit = True
        self.no_new_data = False
        params = self._read_params(params_str)
        code = params.get("code")
        if not code:
            logger.error("[指数成份任务] 缺少 code: %s", params)
            self.record_error("指数成份任务缺少 code")
            return False

        from views.index_components_views import fetch_index_components_csv

        result = fetch_index_components_csv(code, params.get("name") or code)
        success, _count, error = result[:3]
        failure_kind = result[3] if len(result) > 3 else 'SOURCE_ERROR'
        metadata = result[4] if len(result) > 4 else {}
        self.retryable = bool(metadata.get('retryable', True))
        self.counts_toward_circuit = bool(metadata.get('counts_toward_circuit', True))
        if not success:
            self.record_error(error or f"指数 {code} 成份股抓取失败")
            if failure_kind == 'NO_COMPONENTS':
                self.no_new_data = True
                logger.info("[指数成份] %s 无成份数据，按无数据处理", code)
                return True
            logger.error("[指数成份] %s 失败 kind=%s: %s", code, failure_kind, error)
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
