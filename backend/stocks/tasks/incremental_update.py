"""股票日线增量更新任务。

对每只股票，从 stock_daily 已有数据的次日增量抓到「最近交易日」，写入
``data/daily_append/<code>.csv``（仅不复权；复权由 fq_factor 视图计算）。
队列跑空后由 ``finalize()`` 把它合并进 ``data/daily`` 并批量装载进 ClickHouse。

生成阶段按参数指纹去重：相同 (code, start_date, end_date) 已在待处理/处理中
队列中的不再重复入队。
"""
import os
import json
import logging
import threading
from typing import Any, Dict, Optional
from datetime import datetime, timedelta

from .base import BaseTask
# 复用全量下载的 CSV 落盘目录常量与建目录逻辑
from .download_daily import (
    STOCK_DAILY_APPEND_DIR,
    STOCK_DAILY_DIR,
    ensure_stock_daily_csv_dirs,
)
from stocks.price_scale import frame_first_close, is_amplified, select_unadjusted_frame
from global_config.utils import is_all_holiday, norm_date, save_to_csv
from global_config.file_config import FileConfig
from stocks.trading_calendar import latest_trading_day
# 导入全局路径工具
from stocks.utils import join_path
# 依赖：Akshare 数据源
try:
    from global_config.data_fetch import AkshareFetcher, format_fetch_error
except Exception:
    AkshareFetcher = None

    def format_fetch_error(exc, max_length: int = 240):
        text = str(exc or "")
        return text[:max_length - 3] + "..." if len(text) > max_length else text

logger = logging.getLogger(__name__)

# generate() 的「读队列快照 → 比对 → 入队」必须整体串行，否则并发调用各自读到
# 同一份「尚不存在」的快照、各入一份，去重失效（TOCTOU）。本模块只服务
# STOCK_Update 一种 task_type，故一把进程内锁即等价于按 task_type 加锁。
# 仅对进程内并发有效：跨进程没有唯一约束可依赖（task_id 每次生成都不同），
# 多进程部署时仍可能各自入一份，去重只在单进程内成立。
_GENERATE_LOCK = threading.Lock()


def _previous_close(code, start_date, conn):
    """Return the stored close of the trading day before this batch."""
    if conn is None or not code or not str(code).isalnum():
        return None
    normalized = norm_date(start_date)
    if not normalized or len(normalized) != 8 or not normalized.isdigit():
        return None
    day = f"{normalized[:4]}-{normalized[4:6]}-{normalized[6:8]}"
    try:
        rows = conn.execute(
            "SELECT close FROM stock_daily "
            f"WHERE code = '{code}' AND date < toDate('{day}') "
            "ORDER BY date DESC LIMIT 1"
        )
        if rows and rows[0] and rows[0][0] is not None:
            return float(rows[0][0])
    except Exception as exc:
        logger.warning(
            "读取上一交易日收盘价失败 code=%s before=%s error=%s",
            code,
            day,
            format_fetch_error(exc),
        )
    return None


def _reject_amplified_daily(fetcher, code, start_date, end_date, primary, conn):
    """Refuse a batch whose first close is on a different scale from stored history.

    The other AkShare source is requested only after the first frame is amplified.
    A matching alternate is stored; two amplified frames, or no alternate, are dropped.
    """
    previous = _previous_close(code, start_date, conn)
    if not is_amplified(frame_first_close(primary), previous):
        return primary
    used = getattr(fetcher, "last_daily_source", None)
    other = "stock_zh_a_hist" if used == "stock_zh_a_daily" else "stock_zh_a_daily"
    alternate = None
    try:
        alternate = fetcher.fetch_stock_daily(
            code=code,
            start_date=start_date,
            end_date=end_date,
            adjust="",
            source=other,
        )
    except Exception as exc:
        logger.warning(
            "[增量任务执行] 备用数据源失败 code=%s source=%s error=%s",
            code,
            other,
            format_fetch_error(exc),
        )
    chosen = select_unadjusted_frame(primary, alternate, previous)
    if chosen is None:
        logger.error(
            "[增量任务执行] 价格尺度异常，拒绝入库 code=%s range=%s~%s previous=%s primary=%s alternate=%s",
            code,
            start_date,
            end_date,
            previous,
            frame_first_close(primary),
            frame_first_close(alternate),
        )
        return None
    logger.warning(
        "[增量任务执行] 主数据源价格尺度异常，改用 %s code=%s previous=%s",
        other,
        code,
        previous,
    )
    return chosen


def _task_params_key(params: Any) -> str:
    """Build a stable comparison key for task params regardless of JSON field order."""
    if isinstance(params, str):
        try:
            params = json.loads(params)
        except Exception:
            return params
    if isinstance(params, dict):
        # 增量任务当前只保存不复权行情；将历史 all/qfq/hfq 参数归一，
        # 防止旧任务与新任务被当成不同参数重复入队。
        params = dict(params)
        params['adjust'] = ''
    try:
        return json.dumps(params or {}, ensure_ascii=False, sort_keys=True)
    except Exception:
        return str(params)

#得到一个股票的最后更新日期
def _get_last_update_date(code: str, conn=None) -> Optional[datetime]:
    """
    从stock_daily表获取指定股票代码的最后更新日期。
    如果没有找到数据，则返回None。
    """
    if not conn:
        return None
    try:
        # 使用ClickHouse客户端直接执行，不需要cursor
        result = conn.execute(
            f"SELECT max(date) as last_date FROM stock_daily WHERE code = '{code}'"
        )
        row = result[0]
        if row and row[0]:
            # 确保返回datetime对象
            last_date = row[0]
            if isinstance(last_date, str):
                try:
                    last_date = datetime.strptime(last_date, '%Y-%m-%d')
                except Exception:
                    return None
            return last_date
    except Exception as e:
        logger.warning("获取最后更新日期失败: code=%s, error=%s", code, e)
    return None


def _delisted_codes() -> Dict[str, str]:
    """返回已确认退市的代码集合（含名称，便于日志排查）。

    退市股不再交易，东财/腾讯都不再返回它们的行情。ClickHouse 的
    ``stock_daily`` 里还留着这些代码的历史行，所以按它生成增量任务时，
    退市股会被反复入队、反复失败、反复重试——2026-10-27 就是这样把队列
    拖到熔断的。生成前必须过滤掉。

    只认 ``confirmed``：``pending``（待核验）说明退市状态还没核实，可能是
    误登记，过滤掉会漏掉真实缺口。
    """
    from stocks.models import DelistedStock

    try:
        return {
            item.code: item.name
            for item in DelistedStock.objects.filter(
                status=DelistedStock.STATUS_CONFIRMED
            )
        }
    except Exception as exc:  # noqa: BLE001
        # 查不到退市表时不能静默放行：宁可多生成任务，也不能漏掉过滤。
        # 这里记录告警并返回空集合，行为退回到过滤功能上线前的样子。
        logger.warning("[增量任务生成] 读取退市登记表失败，退市股过滤未生效: %s", exc)
        return {}


def _get_all_stocks_last_date(conn=None) -> Dict[str, datetime]:
    """
    获取所有股票的最后交易日日期。
    使用ClickHouse的GROUP BY和MAX语法高效获取每个股票代码的最新交易日期。
    
    Args:
        conn: 数据库连接对象
        
    Returns:
        Dict[str, datetime]: 股票代码到最后交易日日期的映射字典
    """
    result = {}
    if not conn:
        return result
    
    try:
        # 使用ClickHouse客户端直接执行，不需要cursor
        # 直接查基表 stock_daily，避免对全表做不必要的视图聚合
        # WHERE date >= today() - 3650 限制只扫最近10年的分区，覆盖全部活跃股票
        result_set = conn.execute(
            """
            SELECT code, MAX(date) as last_date 
            FROM stock_daily
            WHERE date >= today() - 3650
            GROUP BY code
            """
        )
        
        # 处理查询结果
        for row in result_set:
            if row and len(row) >= 2 and row[0]:
                code = row[0]
                last_date = row[1]
                
                # 确保last_date是datetime对象
                if isinstance(last_date, str):
                    try:
                        last_date = datetime.strptime(last_date, '%Y-%m-%d')
                    except Exception:
                        # 解析失败则跳过该记录
                        continue
                
                result[code] = last_date
        
        logger.info("[增量任务生成] 已读取最新交易日 code_count=%d", len(result))
    except Exception as e:
        # 查询失败不能返回空字典：上层会把它当成「没有需要更新的股票」，
        # 生成 0 条任务却记成功，当天数据静默缺失。
        logger.error(f"获取所有股票最后交易日失败: {e}")
        raise RuntimeError(f"读取股票最新交易日失败: {e}") from e

    return result


def _is_stock_daily_csv(filename: str) -> bool:
    """判断文件名是否为单只股票的日线 CSV。

    data/daily 下同时存放着合并产物 all.csv（可达 GB 级）和手工备份文件
    （如 300039_backup_20260803_180613.csv）。它们不是股票代码，若不排除会
    被当成股票参与增量任务生成，并且每次生成都要整文件解析 all.csv。
    只有 6 位数字代码的 CSV 才是有效输入。
    """
    if not filename.lower().endswith('.csv'):
        return False
    code = filename[:-4]
    return code.isdigit() and len(code) == 6


def _get_all_stocks_last_date_cvs() -> Dict[str, datetime]:
    """
    从CSV文件中获取所有股票的最后交易日日期。
    同时扫描data/daily和data/daily_append目录，取每个股票的最新交易日期。

    Returns:
        Dict[str, datetime]: 股票代码到最后交易日日期的映射字典
    """
    import time
    # 记录函数开始执行时间
    start_time = time.time()

    result = {}
    import pandas as pd
    import glob

    csv_dirs = [
        join_path(os.path.dirname(__file__), '../../data/daily'),
        join_path(os.path.dirname(__file__), '../../data/daily_append'),
    ]

    def parse_csv_date(value) -> Optional[datetime]:
        if pd.isna(value):
            return None
        value_str = str(value)
        date_formats = ['%Y-%m-%d', '%Y%m%d', '%Y-%m-%d %H:%M:%S', '%Y-%m-%dT%H:%M:%S.%fZ']
        for fmt in date_formats:
            try:
                return datetime.strptime(value_str, fmt)
            except ValueError:
                continue
        try:
            if value_str.endswith('Z'):
                return datetime.fromisoformat(value_str[:-1])
            return datetime.fromisoformat(value_str)
        except Exception:
            return None
    
    try:
        total_files = 0
        for csv_dir in csv_dirs:
            if not os.path.exists(csv_dir):
                logger.warning("CSV文件目录不存在: %s", csv_dir)
                continue

            csv_files = [
                f for f in glob.glob(os.path.join(csv_dir, '*.csv'))
                if _is_stock_daily_csv(os.path.basename(f))
            ]
            total_files += len(csv_files)
            logger.debug("[增量任务生成] 扫描CSV目录 dir=%s file_count=%d", csv_dir, len(csv_files))

            for csv_file in csv_files:
                try:
                    filename = os.path.basename(csv_file)
                    code = filename[:-4]

                    df = pd.read_csv(csv_file, usecols=['date'])

                    if df.empty:
                        continue
                    logger.debug("处理CSV文件: %s, 股票代码: %s, 记录数: %d", filename, code, len(df))

                    max_date = parse_csv_date(df['date'].max())
                    if not max_date:
                        logger.warning("解析日期失败: %s, 文件: %s", df['date'].max(), filename)
                        continue

                    if code not in result or max_date > result[code]:
                        result[code] = max_date

                except Exception as e:
                    logger.warning(f"处理CSV文件失败: {csv_file}, 错误: {e}")

        if total_files == 0:
            logger.info("[增量任务生成] 未找到CSV文件 dirs=%s", csv_dirs)

        logger.info("[增量任务生成] 已从CSV读取最新交易日 code_count=%d file_count=%d", len(result), total_files)
    except Exception as e:
        logger.error(f"从CSV文件获取所有股票最后交易日失败: {e}")
    
    # 记录函数执行完成时间
    end_time = time.time()
    execution_time = end_time - start_time
    logger.debug("_get_all_stocks_last_date_cvs 执行完成 elapsed=%.2fs", execution_time)
    
    return result


class IncrementalUpdateTask(BaseTask):
    """
    增量更新任务：根据stock_daily表中已有的数据，只更新最后日期到今天的数据。
    
    params 支持：
      - code: 单个股票代码（字符串，必填）
      - codes: 多个股票代码（列表，可选，与code二选一）
      - market: 市场标识（可选，'SH'/'SZ'/'BJ'，默认会尝试从数据库获取）
      - adjust: 兼容历史参数；当前增量任务始终只下载不复权行情
    
    执行逻辑：
    1. 检查指定股票代码在stock_daily表中的最后更新日期
    2. 如果有最后更新日期，则从该日期的次日开始拉取数据
    3. 如果没有历史数据，则从较早日期开始拉取（可配置默认起始日期）
    4. 使用ak.stock_zh_a_hist获取数据并写入ClickHouse
    """

    def __init__(self, orm = None):
        # 仅要求传入orm，其余字段在generate()时设置
        super().__init__(orm, task_type="", task_desc="", params=None, priority=0)

    def generate(self, task_type: str, task_desc: str = "", params: Optional[Dict[str, Any]] = None, priority: int = 1, conn=None, dry_run: bool = False) -> Dict[str, int]:
        """扫描全部股票，为存在增量区间的股票逐个入队，返回各跳过原因的计数。

        跳过规则：起止同区间（无新增）、区间全为非交易日、队列里已有同参数任务。
        dry_run=True 时只统计不入队。注意：循环内会覆盖 self.task_* 字段，逐个
        调用 super().generate()。
        """
        # 在生成前配置必要字段
        self.task_type = task_type
        self.task_desc = task_desc
        self.params_str = self._ensure_json_str(params)
        self.priority = priority

        # 获取所有股票的最后交易日日期
        from global_config.stock_info import StockInfo
        if FileConfig.get('data_source') == 'csv' :
            last_dates = _get_all_stocks_last_date_cvs()

            listing_date = StockInfo.get_all_stocks()

            # 获取所有股票的最后交易日日期
            # 将listing_date中存在但last_dates中不存在的股票补充进去
            for stock in listing_date:
                code = stock.get('code')
                list_date = stock.get('listing_date')
                if code and code not in last_dates and list_date:
                    # 确保list_date是datetime对象
                    if isinstance(list_date, str):
                        try:
                            list_date = datetime.strptime(list_date.split(' ')[0], '%Y-%m-%d')
                        except:
                            try:
                                list_date = datetime.strptime(list_date, '%Y%m%d')
                            except:
                                list_date = datetime(2020, 1, 1)
                    last_dates[code] = list_date
        else:
            last_dates = _get_all_stocks_last_date(conn=conn)

        with _GENERATE_LOCK:
            active_task_param_keys = set()
            if hasattr(self.orm, 'list_tasks'):
                for task_status in ('待处理', '处理中'):
                    try:
                        for task in self.orm.list_tasks(status=task_status, task_type=task_type, limit=100000):
                            active_task_param_keys.add(_task_params_key(task.get('task_params')))
                    except Exception as e:
                        logger.warning("查询已有增量更新任务失败: status=%s, error=%s", task_status, e)

            # 已确认退市的股票不再交易，不该有增量任务：数据源永远抓不到，
            # 只会把队列拖到熔断。退市表里 status=pending 的不排除——那还没核实，
            # 排除会漏掉真实缺口。
            delisted = _delisted_codes()

            logger.info("[增量任务生成] 开始生成 task_type=%s code_count=%d delisted=%d",
                        task_type, len(last_dates), len(delisted))

            # 结束日期取「最近交易日」（交易日 16:30 前取上一交易日，节假日/周末取最近
            # 交易日），而不是日历当天。否则假期会变成区间终点，且 end_date 逐日漂移会
            # 让去重键每天都变，同一只股票在假期里天天被重新入队。
            end_date = latest_trading_day().strftime('%Y%m%d')

            # 循环生成每个股票的增量更新任务
            task_ids = []
            skip_no_range = 0
            skip_non_trading = 0
            skip_duplicate = 0
            skip_delisted = 0
            for code, last_date in last_dates.items():

                # 已确认退市：跳过，不生成增量任务
                if code in delisted:
                    skip_delisted += 1
                    logger.debug("股票 %s 已确认退市（%s），跳过生成任务", code, delisted[code])
                    continue

                # 计算起始日期（最后交易日的次日）
                if last_date:
                    start_date = (last_date + timedelta(days=1)).strftime('%Y%m%d')
                else:
                    # 如果没有历史数据，使用默认起始日期
                    start_date = '20200101'

                # 起止日期相同表示没有可生成的增量区间，避免创建空跑任务。
                if start_date >= end_date:
                    skip_no_range += 1
                    logger.debug("股票 %s 无新增日期区间(%s~%s)，跳过生成任务", code, start_date, end_date)
                    continue

                # 判断起止日期是否均为非交易日，若是则跳过
                if is_all_holiday(start_date, end_date):
                    skip_non_trading += 1
                    logger.debug("股票 %s 的起止日期(%s~%s)均为非交易日，跳过生成任务", code, start_date, end_date)
                    continue

                # 构造任务参数
                task_params = {
                    'code': code,
                    'start_date': start_date,
                    'end_date': end_date,
                    'adjust': ''       # stock_daily 只保存不复权行情
                }

                params_str = self._ensure_json_str(task_params)
                params_key = _task_params_key(params_str)
                if params_key in active_task_param_keys:
                    skip_duplicate += 1
                    logger.debug("股票 %s 已存在相同增量更新任务(%s~%s)，跳过生成任务", code, start_date, end_date)
                    continue



                self.task_type = task_type
                self.task_desc = f"增量更新股票 {code} 从 {start_date} 到 {end_date}"
                self.priority = priority
                self.params_str = params_str
                self.priority = priority

                # dry_run：只统计将要生成的任务，不真正入队
                if dry_run:
                    task_ids.append(None)
                    active_task_param_keys.add(params_key)
                    continue

                # 生成任务ID并记录

                task_id = super().generate()
                task_ids.append(task_id)
                active_task_param_keys.add(params_key)
                logger.debug("[增量任务生成] 入队 code=%s task_id=%s range=%s~%s", code, task_id, start_date, end_date)

            logger.info(
                "[增量任务生成] 完成%s generated=%d skipped_no_range=%d skipped_non_trading=%d "
                "skipped_duplicate=%d skipped_delisted=%d total=%d",
                "(预览)" if dry_run else "",
                len(task_ids),
                skip_no_range,
                skip_non_trading,
                skip_duplicate,
                skip_delisted,
                len(last_dates),
            )
            return {
                "generated": len(task_ids),
                "skipped_no_range": skip_no_range,
                "skipped_non_trading": skip_non_trading,
                "skipped_duplicate": skip_duplicate,
                "skipped_delisted": skip_delisted,
                "total": len(last_dates),
                "dry_run": dry_run,
            }


    def _parse_params(self) -> Dict[str, Any]:
        try:
            return json.loads(self.params_str or '{}')
        except Exception:
            return {}

    @classmethod
    def taskID(cls) -> str:
        return "STOCK_Update"
    def run(self, conn=None, params_str: str = None) -> bool:
        """执行单只股票的增量抓取与写入；返回是否至少写入一行。

        统一只抓不复权（兼容旧任务里的 adjust 参数）；写入前做价格尺度校验
        （_reject_amplified_daily），尺度异常且无可用备用源时丢弃该批。
        """
        # 检查参数
        if params_str:
            self.params_str = params_str
        params = self._parse_params()
        
        code = params.get('code')
        start_date = params.get('start_date')
        end_date = params.get('end_date')
        # stock_daily 没有复权类型维度，增量任务统一只抓取不复权行情。
        # 兼容已经入队的旧任务，避免 adjust=all 再展开为三次请求。
        adjust = ''

        logger.debug("[增量任务执行] 开始 code=%s range=%s~%s adjust=%s save_to=CSV文件", code, start_date, end_date, adjust)

        if not code or not start_date or not end_date:
            logger.error("增量更新任务缺少必要参数: %s", params)
            return False

        normalized_start_date = norm_date(start_date)
        normalized_end_date = norm_date(end_date)
        if normalized_start_date and normalized_end_date and normalized_start_date == normalized_end_date:
            logger.debug(
                "[增量任务执行] 无新增日期区间，直接标记成功 code=%s range=%s~%s",
                code,
                start_date,
                end_date,
            )
            return True

        try:
            # 用于存储结果
            result_dict = {
                'total_saved': 0,
                'success_adj_types': [],
                'failed_adj_types': [],
                'total_rows': 0
            }
            
            # 使用 akshare 获取不复权日线数据；复权行情由 fq_factor 视图计算。
            adjust_all = ['']

            # 初始化AkshareFetcher
            fetcher = AkshareFetcher()
            
            # 收集不复权行情数据
            collected_data = []
            
            # 第一阶段：收集所有数据
            for adj in adjust_all:
                try:
                    # 使用AkshareFetcher获取日线数据
                    df = fetcher.fetch_stock_daily(
                        code=code,
                        start_date=start_date,
                        end_date=end_date,
                        adjust=adj
                    )
                    if df is None or df.empty:
                        logger.debug("股票 %s 在 %s~%s 无数据，跳过 adjust=%s", code, start_date, end_date, adj)
                        continue

                    df = _reject_amplified_daily(
                        fetcher,
                        code,
                        start_date,
                        end_date,
                        df,
                        conn,
                    )
                    if df is None or df.empty:
                        result_dict['failed_adj_types'].append((adj, "price scale"))
                        continue

                    # 将数据添加到收集列表中
                    collected_data.append((code, df, adj))

                    logger.debug("已收集数据: %s [%s ~ %s] adjust=%s, 行数: %d", code, start_date, end_date, adj, len(df))
                    result_dict['total_rows'] += len(df)
                except Exception as e:
                    error_summary = format_fetch_error(e)
                    logger.warning(
                        "[增量任务执行] 数据获取失败 code=%s range=%s~%s adjust=%s error=%s",
                        code,
                        start_date,
                        end_date,
                        adj or '-',
                        error_summary,
                    )
                    result_dict['failed_adj_types'].append((adj, error_summary))
                    # 失败原因写进任务记录，界面上才能看出到底错在哪
                    self.record_error(
                        f'code={code} range={start_date}~{end_date} '
                        f'adjust={adj or "-"} error={error_summary}'
                    )

            # 没有收集到任何数据：全部抓取都报错才算失败；没有新数据（区间全是
            # 非交易日、或数据源返回空）仍视为成功，避免节假日天天报警。
            if not collected_data:
                if result_dict.get('failed_adj_types'):
                    logger.warning(
                        "[增量任务执行] 抓取全部失败 code=%s range=%s~%s failed=%s",
                        code, start_date, end_date, result_dict['failed_adj_types'],
                    )
                    return False
                logger.debug("[增量任务执行] 无数据 code=%s range=%s~%s", code, start_date, end_date)
                return True

            # 保存到待装载 CSV：队列跑空后由 finalize 统一批量装载进 ClickHouse
            ensure_stock_daily_csv_dirs()
            csv_dir = join_path(os.path.dirname(__file__), '..', '..', *STOCK_DAILY_APPEND_DIR.split('/'))
            logger.debug("开始保存数据到文件: %s", csv_dir)

            for code_data, df_data, adj_data in collected_data:
                try:
                    saved_count = save_to_csv(code_data, df_data, file_name=csv_dir)
                    result_dict['total_saved'] += saved_count
                    logger.debug("已保存数据到文件: %s, 行数: %d", code_data, saved_count)
                except Exception as e:
                    logger.error("保存到文件失败: code=%s, error=%s", code_data, format_fetch_error(e))

            # 记录结果
            total_saved = result_dict['total_saved']

            logger.debug(
                "[增量任务执行] 完成 code=%s range=%s~%s fetched_rows=%d saved_rows=%s failed_adjust=%d save_to=CSV文件",
                code,
                start_date,
                end_date,
                result_dict['total_rows'],
                total_saved,
                len(result_dict['failed_adj_types']),
            )

            return total_saved > 0

        except Exception as e:
            error_summary = format_fetch_error(e)
            logger.error("增量更新过程中发生异常: code=%s range=%s~%s error=%s", code, start_date, end_date, error_summary)
            self.record_error(
                f'code={code} range={start_date}~{end_date} error={error_summary}'
            )
            return False

    @classmethod
    def finalize(cls, stats=None, task_ids=None):
        """队列跑空后把本次写出的股票增量 CSV 装载进 ClickHouse。

        与全量下载共用同一条装载链路：待装载目录合并进完整目录后按 delta 入库。
        """
        from views.restore_backup import trigger_load_after_download

        ensure_stock_daily_csv_dirs()
        result = {}
        trigger_load_after_download(
            result,
            STOCK_DAILY_DIR,
            STOCK_DAILY_APPEND_DIR,
            'stock_daily',
            source_task_ids=task_ids,
        )
        return result.get('load_message') or '已触发装载（stock_daily）'
