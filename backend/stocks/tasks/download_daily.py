"""全量下载股票日线数据任务。

按股票代码逐只从 akshare 抓取指定日期区间的日线，写入 ClickHouse 表 stock_daily
（仅不复权）。可经 FileConfig 切换为落 CSV；写库路径为每只股票起一个线程并发保存，
结果通过带锁的 result_dict 汇总。
"""
import json
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional
from datetime import datetime
from global_config.utils import save_to_csv
from global_config import norm_date
from global_config.utils import _num, _int
from global_config.data_fetch import AkshareFetcher
from global_config.file_config import FileConfig
from db.db_pool import get_conn, put_conn
from .base import BaseTask

# 全量下载的失败比例阈值：超过这个比例（且至少 10 只）判任务失败
DOWNLOAD_FAIL_RATIO = 0.1





def _insert_daily_thread(code, df, conn=None, result_dict=None):
    """在线程中执行数据插入操作并更新结果字典。

    ClickHouse 的 Client 不是线程安全的：多个写库线程共用同一个连接会串包。
    调用方传 conn=None 时本线程自己借一个连接，用完归还；显式传 conn 则沿用
    （单线程场景与测试）。
    """
    owns_conn = conn is None
    try:
        if owns_conn:
            conn = get_conn()
        saved_count = _insert_daily(code, df, conn)
        if result_dict is not None:
            with result_dict.get('lock', threading.Lock()):
                result_dict['total_saved'] += saved_count
                if saved_count > 0:
                    result_dict['success_codes'].append(code)
                else:
                    result_dict.setdefault('zero_saved_codes', []).append(code)
        if saved_count > 0:
            logger.debug("[下载任务] code=%s 数据库写入完成 saved_rows=%d", code, saved_count)
        else:
            logger.debug("[下载任务] code=%s 数据库写入结果为0行", code)
        return saved_count
    except Exception as e:
        logger.error("线程数据保存失败: code=%s, error=%s", code, e)
        if result_dict is not None:
            with result_dict.get('lock', threading.Lock()):
                result_dict['failed_codes'].append((code, str(e)))
        return 0
    finally:
        if owns_conn and conn is not None:
            try:
                put_conn(conn)
            except Exception:
                logger.warning("归还数据库连接失败 code=%s", code, exc_info=True)

def _stored_float(value):
    """Non-nullable Float64 columns reject None and NaN."""
    number = _num(value)
    if number is None or number != number or number in (float("inf"), float("-inf")):
        return 0.0
    return number


def _stored_int(value):
    """规整为整型；空值/非数/NaN 一律落 0（目标列为非空整型）。"""
    number = _int(value)
    if number is None:
        number = _num(value)
        if number is None or number != number:
            return 0
        return int(number)
    return number


def _insert_daily(code, df, conn=None):
    """把单只股票的日线 DataFrame 规范化后批量写入 stock_daily，返回写入行数。

    中文列名先映射为英文列；日期无法解析的行跳过；数值列统一走 _stored_* 兜底
    （目标列非空）。conn 必传：调用方负责借还（多线程写库时每线程一个连接）。
    """
    if df is None or getattr(df, 'empty', True):
        return 0
    conn_local = conn 
    if not conn_local:
        return 0
    try:
        cols = {
            '日期': 'date',
            '开盘': 'open',
            '收盘': 'close',
            '最高': 'high',
            '最低': 'low',
            '成交量': 'volume',
            '成交额': 'amount',
            '换手率': 'turnover',
        }
        df = df.rename(columns=cols)
        values = []
        for _, r in df.iterrows():
            d = r.get('date')
            if not d:
                continue
            try:
                date = d if isinstance(d, datetime) else datetime.strptime(str(d), '%Y-%m-%d')
            except Exception:
                continue
            values.append((
                code,
                date,
                _stored_float(r.get('open')),
                _stored_float(r.get('close')),
                _stored_float(r.get('high')),
                _stored_float(r.get('low')),
                _stored_int(r.get('volume')),
                _stored_float(r.get('amount')),
                _stored_float(r.get('turnover')),
            ))
        if values:
            try:
                # clickhouse-driver 用原生数据块写入；SQL 里的 %s 会被服务器原样解析并失败。
                conn_local.execute(
                    """
                    INSERT INTO stock_daily (
                      code, date, open, close, high, low, volume, amount, turnover
                    ) VALUES
                    """,
                    values,
                )
            except Exception as exc:
                logging.getLogger(__name__).error("写入 stock_daily 失败 code=%s error=%s", code, exc)
                return 0
        if conn is None:
            try:
                # ClickHouse客户端使用disconnect()方法关闭连接
                if hasattr(conn_local, 'disconnect'):
                    conn_local.disconnect()
                else:
                    conn_local.close()
            except Exception:
                pass
        return len(values)
    except Exception:
        try:
            if conn is None:
                # ClickHouse客户端使用disconnect()方法关闭连接
                if hasattr(conn_local, 'disconnect'):
                    conn_local.disconnect()
                else:
                    conn_local.close()
        except Exception:
            pass
        return 0

# 依赖：数据源
fetcher = AkshareFetcher()

logger = logging.getLogger(__name__)

# 写库并发上限。全量首次下载可达数千只股票，若每只各起一个线程会瞬间耗尽
# 系统线程/连接资源；改为有界线程池，并发度固定，结果与逐只 join 等价。
DB_INSERT_MAX_WORKERS = 8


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
        """执行下载：解析参数取代码列表与日期区间，逐只抓取并按配置落库/落 CSV。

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
        
        # 检查是否保存到CSV文件
        to_csv = FileConfig.get("to_csv", False)
        save_type = "CSV文件" if to_csv else "数据库"
        task_prefix = (
            f"[下载任务] task_id={self.task_id or '-'} type={self.task_type or self.taskID()} "
            f"codes={len(codes)} sample={_short_code_list(codes)} "
            f"range={start_date}~{end_date} market={market or '-'} save_to={save_type}"
        )
        summary_log = logger.info if len(codes) > 1 else logger.debug
        summary_log("%s 开始执行", task_prefix)
        
        # 如果不保存到CSV文件，则检查数据库连接
        if not to_csv:
            conn_local = conn 
            if not conn_local:
                logger.error("%s 数据库连接失败", task_prefix)
                return False
        
        try:
            # 用于存储结果
            result_dict = {
                'total_saved': 0,
                'success_codes': [],
                'failed_codes': [],
                'fetched_rows': 0,
                'no_data_count': 0,
                'zero_saved_codes': [],
                'lock': threading.Lock()
            }
            
            if to_csv:
                # 保存到CSV：不使用线程，直接保存
                for code in codes:
                    try:
                        logger.debug("%s code=%s 开始抓取", task_prefix, code)
                        # 只获取不复权的数据
                        df = fetcher.fetch_stock_daily(code=code, start_date=start_date, end_date=end_date)
                        if df is not None and not df.empty:
                            result_dict['fetched_rows'] += len(df)
                            saved_count = save_to_csv(code, df)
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
            else:
                # 保存到数据库：用有界线程池并发写入。抓取仍在主线程按顺序进行，
                # 只有写库并发；退出 with 时线程池会等待所有已提交的写入完成，
                # 与原先逐个 join 的语义一致，但线程数不再随股票数量膨胀。
                with ThreadPoolExecutor(max_workers=DB_INSERT_MAX_WORKERS) as executor:
                    for code in codes:
                        try:
                            logger.debug("%s code=%s 开始抓取", task_prefix, code)
                            # 先获取数据
                            df = fetcher.fetch_stock_daily(code=code, start_date=start_date, end_date=end_date)
                            if df is None or df.empty:
                                result_dict['no_data_count'] += 1
                                logger.debug("%s code=%s 未抓取到数据", task_prefix, code)
                                continue
                            result_dict['fetched_rows'] += len(df)
                            logger.debug("%s code=%s 抓取完成 fetched_rows=%d，准备写入数据库", task_prefix, code, len(df))

                            # 提交写库任务到线程池（有界并发）；连接由线程自己借还
                            executor.submit(_insert_daily_thread, code, df, None, result_dict)
                        except Exception as e:
                            logger.error("%s code=%s 数据获取失败: %s", task_prefix, code, e)
                            with result_dict['lock']:
                                result_dict['failed_codes'].append((code, f"获取数据失败: {str(e)}"))
            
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
        finally:
            # 只有在保存到数据库时才需要关闭连接
            if not to_csv and conn is None:
                try:
                    # ClickHouse客户端使用disconnect()方法关闭连接
                    if hasattr(conn_local, 'disconnect'):
                        conn_local.disconnect()
                    else:
                        conn_local.close()
                except Exception:
                    pass
