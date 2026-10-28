"""全量下载股票日线数据任务。

按股票代码逐只从 akshare 抓取指定日期区间的日线（仅不复权），写入
``data/daily/<code>.csv``。数据先落 CSV，队列跑空后由 ``finalize()`` 触发
「合并 → 打包 → 导入 ClickHouse」批量装载进 stock_daily 表。

不再逐行直写 ClickHouse：4800+ 只股票 × 20 年，逐行 INSERT 远比批量导入慢。
"""
import json
import logging
import os
import time
from typing import Any, Dict, List, Optional
from datetime import datetime

from django.conf import settings

from global_config.utils import save_to_csv
from global_config import norm_date
from global_config.data_fetch import AkshareFetcher
from .base import BaseTask

# 全量下载的失败比例阈值：超过这个比例（且至少 10 只）判任务失败
DOWNLOAD_FAIL_RATIO = 0.1

# 完整目录：全量下载的落盘位置。增量下载写 data/daily_append，待装载时合并进来。
STOCK_DAILY_DIR = 'data/daily'
STOCK_DAILY_APPEND_DIR = 'data/daily_append'


def _stock_daily_dir(relative_dir: str) -> str:
    base = getattr(settings, 'BASE_DIR', None) or os.getcwd()
    directory = os.path.join(base, *relative_dir.split('/'))
    os.makedirs(directory, exist_ok=True)
    return directory


def ensure_stock_daily_csv_dirs() -> None:
    """确保完整目录与待装载目录都存在。

    装载链路要求两个目录都能解析到；首次运行时完整目录可能还不存在，
    只创建待装载目录会让 finalize 的装载直接失败。
    """
    for relative in (STOCK_DAILY_DIR, STOCK_DAILY_APPEND_DIR):
        _stock_daily_dir(relative)





# 依赖：数据源
fetcher = AkshareFetcher()

logger = logging.getLogger(__name__)


def _short_code_list(codes: List[str], limit: int = 5) -> str:
    if not codes:
        return "-"
    if len(codes) <= limit:
        return ",".join(codes)
    return f"{','.join(codes[:limit])} ... 共{len(codes)}只"


def _format_failed_codes(failed_codes: List[Any], limit: int = 5) -> str:
    if not failed_codes:
        return "-"
    preview = []
    for item in failed_codes[:limit]:
        if isinstance(item, (list, tuple)) and len(item) >= 2:
            preview.append(f"{item[0]}:{item[1]}")
        else:
            preview.append(str(item))
    if len(failed_codes) > limit:
        preview.append(f"... 其余{len(failed_codes) - limit}项")
    return " | ".join(preview)


class DownloadDailyTask(BaseTask):
    """
    下载所有股票日期的数据，一般是第一次运行时使用。
    从 BaseTask 派生的任务：下载并写入股票日线数据到 ClickHouse（stock_daily）。
    params 支持：
      - code: 单个股票代码（字符串）
      - codes: 多个股票代码（列表）
      - market: 市场标识（可选，'SH'/'SZ'/'BJ'，默认空）
      - start_date: 开始日期（'YYYYMMDD'或'YYYY-MM-DD'）
      - end_date: 结束日期（'YYYYMMDD'或'YYYY-MM-DD'）
    执行逻辑：为每个股票调用 ak.stock_zh_a_hist 并写入 ClickHouse。
    """

    def __init__(self, orm = None):
        # 仅要求传入 orm，其余字段在 generate() 时设置
        super().__init__(orm, task_type="", task_desc="", params=None, priority=0)

    def generate(self, task_type: str, task_desc: str = "", params: Optional[Dict[str, Any]] = None, priority: int = 0,conn=None) -> str:
        # 在生成前配置必要字段
        self.task_type = task_type
        self.task_desc = task_desc
        self.params_str = self._ensure_json_str(params)
        self.priority = priority
        return super().generate()

    def _parse_params(self) -> Dict[str, Any]:
        try:
            return json.loads(self.params_str or '{}')
        except Exception:
            return {}
    @classmethod
    def taskID(cls) -> str:
        return "Download_Full_Daily"
    def run(self, conn=None,params_str: str = None) -> bool:
        """执行下载：解析参数取代码列表与日期区间，逐只抓取并写入待装载 CSV。

        数据落 ``data/daily/<code>.csv``，由队列跑空后的 ``finalize()`` 统一
        批量装载进 ClickHouse。不再直写库。

        返回是否至少写入一行（全部失败或无数据返回 False）。
        """
        started_at = time.perf_counter()
        # 检查依赖
        if params_str:
            self.params_str = params_str
        params = self._parse_params()
        market = (params.get('market') or '').upper()
        
        start_date = norm_date(params.get('start_date')) or '19900101'
        end_date = norm_date(params.get('end_date')) or datetime.now().strftime('%Y%m%d')

        # 收集目标代码列表
        codes: List[str] = []
        code_single = params.get('code')
        codes_multi = params.get('codes')
        if isinstance(code_single, str) and code_single.strip():
            codes.append(code_single.strip())
        if isinstance(codes_multi, list):
            for c in codes_multi:
                if isinstance(c, str) and c.strip():
                    codes.append(c.strip())
        # 去重
        codes = list(dict.fromkeys(codes))
        if not codes:
            logger.warning("[下载任务] task_id=%s 未提供有效的股票代码（params 需包含 'code' 或 'codes'）", self.task_id or "-")
            return False
        
        task_prefix = (
            f"[下载任务] task_id={self.task_id or '-'} type={self.task_type or self.taskID()} "
            f"codes={len(codes)} sample={_short_code_list(codes)} "
            f"range={start_date}~{end_date} market={market or '-'} save_to=CSV文件"
        )
        summary_log = logger.info if len(codes) > 1 else logger.debug
        summary_log("%s 开始执行", task_prefix)

        try:
            # 用于存储结果
            result_dict = {
                'total_saved': 0,
                'success_codes': [],
                'failed_codes': [],
                'fetched_rows': 0,
                'no_data_count': 0,
                'zero_saved_codes': [],
            }

            ensure_stock_daily_csv_dirs()
            csv_dir = _stock_daily_dir(STOCK_DAILY_DIR)

            for code in codes:
                try:
                    logger.debug("%s code=%s 开始抓取", task_prefix, code)
                    # 只获取不复权的数据
                    df = fetcher.fetch_stock_daily(code=code, start_date=start_date, end_date=end_date)
                    if df is not None and not df.empty:
                        result_dict['fetched_rows'] += len(df)
                        saved_count = save_to_csv(code, df, file_name=csv_dir)
                        result_dict['total_saved'] += saved_count

                        if saved_count > 0:
                            result_dict['success_codes'].append(code)
                            logger.debug("%s code=%s 抓取完成并已保存到CSV fetched_rows=%d saved_rows=%d", task_prefix, code, len(df), saved_count)
                        else:
                            result_dict['zero_saved_codes'].append(code)
                            logger.debug("%s code=%s 已抓取到数据但保存结果为0行 fetched_rows=%d", task_prefix, code, len(df))
                    else:
                        result_dict['no_data_count'] += 1
                        logger.debug("%s code=%s 未抓取到数据", task_prefix, code)
                except Exception as e:
                    logger.error("%s code=%s 数据获取或保存失败: %s", task_prefix, code, e)
                    result_dict['failed_codes'].append((code, str(e)))

            # 记录结果
            total_saved = result_dict['total_saved']
            success_count = len(result_dict['success_codes'])
            failed_count = len(result_dict['failed_codes'])
            zero_saved_count = len(result_dict['zero_saved_codes'])
            elapsed = time.perf_counter() - started_at
            summary_log(
                "%s 执行完成 fetched_rows=%d saved_rows=%d success_codes=%d no_data=%d zero_saved=%d failed_codes=%d elapsed=%.2fs",
                task_prefix,
                result_dict['fetched_rows'],
                total_saved,
                success_count,
                result_dict['no_data_count'],
                zero_saved_count,
                failed_count,
                elapsed,
            )
            
            if zero_saved_count > 0:
                logger.warning("%s 保存0行摘要: %s", task_prefix, _short_code_list(result_dict['zero_saved_codes']))

            if failed_count > 0:
                logger.warning("%s 失败摘要: %s", task_prefix, _format_failed_codes(result_dict['failed_codes']))

            # 部分股票抓不到（停牌/退市）属正常；但大面积失败说明数据源或写库
            # 出了问题，不能因为「有几只成功」就记成功。
            attempted = len(codes)
            if total_saved <= 0:
                return False
            if attempted and failed_count > max(10, attempted * DOWNLOAD_FAIL_RATIO):
                logger.error("%s 失败比例过高 failed=%d attempted=%d", task_prefix, failed_count, attempted)
                return False
            return True
        except Exception as e:
            elapsed = time.perf_counter() - started_at
            logger.error("%s 执行异常 elapsed=%.2fs error=%s", task_prefix, elapsed, e)
            return False

    @classmethod
    def finalize(cls, stats=None, task_ids=None) -> Optional[str]:
        """队列跑空后把 data/daily 装载进 ClickHouse。

        全量下载与增量下载落在不同目录（data/daily 与 data/daily_append），
        装载链路会把两者合并后按 delta 比对入库，因此重复触发不会重复写行。
        """
        from views.restore_backup import trigger_load_after_download

        ensure_stock_daily_csv_dirs()
        result: Dict[str, Any] = {}
        trigger_load_after_download(
            result,
            STOCK_DAILY_DIR,
            STOCK_DAILY_APPEND_DIR,
            'stock_daily',
            source_task_ids=task_ids,
        )
        return result.get('load_message') or '已触发装载（stock_daily）'
