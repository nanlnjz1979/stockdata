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
from datetime import date, datetime, timedelta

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
from stocks.trading_calendar import is_trading_day, latest_trading_day
from stocks.security_codes import is_a_share_code
from stocks import suspension
from stocks.task_params import task_params_key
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


def _empty_result_is_suspicious(code, start_date, end_date, conn):
    """所有数据源都返回空时，判断这是「确实没数据」还是「抓取被限流」。

    正常无数据只有三种情况：区间终点不是交易日、该股当天在无成交名单里
    （停牌/退市）、库里没有任何历史（新股还没上市交易）。其余情况下空结果
    基本是数据源限流——2026-10-29 实测东财断连的同时新浪返回空表，任务被
    记成「成功」，当天行情就静默漏掉了，只能事后对账才发现。

    返回 True 表示应按失败重试。判断不了（交易日历、无成交名单、历史价任一
    不可用）时返回 False，保持原来「空即无数据」的行为，避免误报刷屏。
    """
    day_text = norm_date(end_date)
    if not day_text or len(day_text) != 8 or not day_text.isdigit():
        return False
    try:
        day = datetime.strptime(day_text, '%Y%m%d').date()
    except ValueError:
        return False

    try:
        if not is_trading_day(day):
            return False
    except Exception as exc:
        logger.warning(
            "交易日历不可用，空结果按无数据处理 code=%s day=%s error=%s",
            code, day, format_fetch_error(exc),
        )
        return False

    try:
        from stocks.models import StockNoTradeDaily
        if StockNoTradeDaily.objects.filter(code=code, trade_date=day).exists():
            return False
    except Exception as exc:
        logger.warning(
            "无成交名单不可用，空结果按无数据处理 code=%s day=%s error=%s",
            code, day, format_fetch_error(exc),
        )
        return False

    # 有历史成交、当天开市、又不在无成交名单：说明这只股票本该有行情
    return _previous_close(code, start_date, conn) is not None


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


def _is_non_trading_day(date_text: str) -> bool:
    """判断某天是否确定不是交易日。

    「确定非交易日」才返回 True：交易日历不可用、日期超出覆盖范围时返回
    False（宁可多生成一个任务，也不要漏掉真缺口）。
    """
    try:
        from stocks.trading_calendar import is_trading_day

        return not is_trading_day(date_text)
    except Exception as exc:  # noqa: BLE001
        logger.debug("[增量任务生成] 无法判定 %s 是否交易日: %s", date_text, exc)
        return False


def _suspension_day(end_date: Any = None) -> Optional[date]:
    """把任务的 end_date（YYYYMMDD）解析成 date；解析不了返回 None。"""
    normalized = norm_date(end_date)
    if normalized and len(normalized) == 8 and normalized.isdigit():
        try:
            return datetime.strptime(normalized, '%Y%m%d').date()
        except ValueError:
            return None
    return None


def _suspended_codes_for_day(day: Optional[date]) -> set:
    """取指定交易日的停牌代码全集（只读本地名单表）。

    失败时返回空集合：拿不到停牌证据时不跳过任何股票，让任务按原路径
    失败——宁可多抓一次，也不能因为证据缺失而静默漏数。
    """
    if day is None:
        return set()
    try:
        return suspension.suspended_code_set(day)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[增量任务] 停牌名单读取失败 day=%s: %s", day, exc)
        return set()


def _is_suspended_for_task(code: str, end_date: Any = None) -> bool:
    """判断任务区间末日当天该股票是否停牌（单只判定，供 run() 使用）。

    只看区间末日（``end_date``）而不是区间内任意一天：增量任务的区间是
    「上次更新日 +1 ~ 最近交易日」，其中只有最后一天可能是今天；中间的
    停牌日早就被历史数据覆盖过，不影响本次抓取。
    """
    code = str(code or '').strip()
    if not code:
        return False

    day = _suspension_day(end_date)
    if day is None:
        return False

    try:
        return suspension.is_suspended(code, trade_date=day)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[增量任务] 停牌判定失败 code=%s: %s", code, exc)
        return False


def _task_params_key(params: Any) -> str:
    """任务参数稳定比较键（实现见 stocks.task_params）。"""
    return task_params_key(params)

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


# 增量任务生成要扫的 CSV 目录：完整目录 + 待装载目录。
_CSV_DAILY_DIRS = [
    join_path(os.path.dirname(__file__), '../../data/daily'),
    join_path(os.path.dirname(__file__), '../../data/daily_append'),
]


def _csv_tail_field(fh, size: int, date_index: int, header: str) -> Optional[str]:
    """从文件尾向前逐块查找最后一条非空行的第 ``date_index`` 列。"""
    position = size
    block_size = 8192
    tail = b''
    while position > 0:
        step = min(block_size, position)
        position -= step
        fh.seek(position)
        tail = fh.read(step) + tail
        lines = tail.split(b'\n')
        if position > 0:
            # 第一行可能是被块边界切断的残余行
            lines = lines[1:]
        for raw in reversed(lines):
            raw = raw.strip()
            if not raw:
                continue
            # 只有表头没有数据时，尾部读到的就是表头本身
            if raw.decode('utf-8', errors='replace').lstrip('\ufeff') == header:
                continue
            parts = raw.decode('utf-8', errors='replace').split(',')
            if len(parts) <= date_index:
                continue
            value = parts[date_index].strip()
            return value or None
    return None


def _csv_first_field(fh, header_line: bytes, date_index: int) -> Optional[str]:
    """读取第一条数据行的 date 值（用作升序判据）。

    ``fh`` 刚读完表头，位置就在首行数据之前。
    """
    line = fh.readline()
    if not line:
        return None
    raw = line.strip()
    if not raw:
        return None
    parts = raw.decode('utf-8', errors='replace').split(',')
    if len(parts) <= date_index:
        return None
    return parts[date_index].strip() or None


def _csv_scan_max_date(path, date_index: int) -> Optional[str]:
    """全量扫描一个 CSV，返回最大的 date 值（尾部快路径不可靠时的回退）。"""
    best = None
    with open(path, 'r', encoding='utf-8-sig', errors='replace', newline='') as fh:
        fh.readline()
        for line in fh:
            raw = line.strip()
            if not raw:
                continue
            parts = raw.split(',')
            if len(parts) <= date_index:
                continue
            value = parts[date_index].strip()
            if not value:
                continue
            if best is None or value > best:
                best = value
    return best


def _csv_last_date(path) -> Optional[str]:
    """取单个 CSV 的最大 date 字符串。

    ``data/daily`` 的文件按日期升序写入（装载合并与归档合并都会先排序再落盘），
    所以最后一行就是最新日期。这里先读尾部拿到候选值，再用「尾部日期 >= 首行日期」
    作为升序的判据；不成立就回退全量扫描，保证结果与全量一致。

    只取 date 列做字典序比较：日线日期是 ``YYYY-MM-DD`` 固定宽度格式，
    字典序与时间序一致。
    """
    try:
        with open(path, 'rb') as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            if size == 0:
                return None
            fh.seek(0)
            header_line = fh.readline()
            header = header_line.decode('utf-8-sig', errors='replace').strip().split(',')
            if 'date' not in header:
                return None
            date_index = header.index('date')

            # 先取首行日期作升序判据：此时文件位置紧接表头，直接读即是首行数据
            first_value = _csv_first_field(fh, header_line, date_index)

            tail_value = _csv_tail_field(fh, size, date_index, ','.join(header))
            if tail_value is None:
                return None

            if first_value is not None and tail_value < first_value:
                # 尾部不是最新：文件未按日期升序，必须全量扫描
                return _csv_scan_max_date(path, date_index)
            return tail_value
    except OSError:
        return None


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

    csv_dirs = list(_CSV_DAILY_DIRS)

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

                    # 尾部快路径：只读文件末尾拿最新日期，避免整文件解析。
                    # 文件未按日期升序时 _csv_last_date 内部会回退全量扫描。
                    raw_date = _csv_last_date(csv_file)
                    if not raw_date:
                        continue
                    logger.debug("处理CSV文件: %s, 股票代码: %s", filename, code)

                    max_date = parse_csv_date(raw_date)
                    if not max_date:
                        logger.warning("解析日期失败: %s, 文件: %s", raw_date, filename)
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


# ---------------------------------------------------------------------------
# 「核心日线 · 一键生成」预览专用的快速快照
#
# data_source=csv 时正式生成会逐个打开 data/daily 下 5,667 个 CSV 读尾部日期，
# 这是「已经下载到哪天」的权威口径，但预览只是统计将生成多少任务，没必要
# 为了一个数字把归档重开一遍。stock_daily 就是这批 CSV 装载进去的结果，
# 用一条 GROUP BY 聚合即可复原同一份 code → max(date)。
# ---------------------------------------------------------------------------

class _PreviewSnapshotUnavailable(RuntimeError):
    """库内快照与本地 CSV 归档口径不一致，预览必须退回完整扫描。"""


# 待装载目录通常是空的；文件过多说明 ClickHouse 明显滞后，快照不可用。
_PREVIEW_APPEND_MAX_FILES = 500


def _csv_files_in(directory: str) -> list:
    """列出一个目录里的单只股票日线 CSV（只列目录，不打开文件）。"""
    import glob

    if not os.path.exists(directory):
        return []
    return [
        path for path in glob.glob(os.path.join(directory, '*.csv'))
        if _is_stock_daily_csv(os.path.basename(path))
    ]


def _normalize_last_date(value: Any) -> Optional[datetime]:
    """把 ClickHouse Date/DateTime 或 CSV 日期串统一成 naive datetime。"""
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    if isinstance(value, date):
        return datetime.combine(value, datetime.min.time())
    text = str(value or '').strip()
    if not text:
        return None
    for fmt in ('%Y-%m-%d', '%Y%m%d', '%Y-%m-%d %H:%M:%S',
                '%Y-%m-%dT%H:%M:%S.%fZ'):
        try:
            return datetime.strptime(text[:19], fmt)
        except ValueError:
            continue
    return None


def _preview_last_dates(conn, stocks) -> Dict[str, datetime]:
    """预览用的「每只股票最后交易日」快照：一条 ClickHouse 聚合 + 增量目录覆盖。

    三道口径守卫，任一不满足就抛 ``_PreviewSnapshotUnavailable`` 让调用方退回
    完整 CSV 扫描——宁可预览慢一次，也不能给出一份误导人的任务数：

    1. 没有 ClickHouse 连接时无法取快照；
    2. 归档 CSV 代码没有全部出现在库内（先比数量，再比代码集合），说明有
       CSV 尚未装载；只看数量会漏掉「少装一个、多出另一个」的抵消情况；
    3. ``data/daily_append`` 待装载文件超过阈值，说明库内快照明显滞后。

    这些守卫都只读目录、不打开文件，因此守住口径的同时不会把预览拖回慢路径。
    残留边界：归档 CSV 已追加新日期、ClickHouse 尚未装载时，代码集合仍一致，
    预览会比正式生成少算一天——顶层已经标注「基于库内快照」，允许这种细微差异。
    """
    if conn is None:
        raise _PreviewSnapshotUnavailable('预览缺少 ClickHouse 连接')

    rows = conn.execute(
        "SELECT code, max(date) AS last_date FROM stock_daily GROUP BY code"
    )
    last_dates: Dict[str, datetime] = {}
    for row in rows or []:
        if not row or not row[0]:
            continue
        parsed = _normalize_last_date(row[1])
        if parsed:
            last_dates[str(row[0])] = parsed

    daily_files = _csv_files_in(_CSV_DAILY_DIRS[0])
    if len(daily_files) > len(last_dates):
        raise _PreviewSnapshotUnavailable(
            f'归档 CSV {len(daily_files)} 个 > 库内代码 {len(last_dates)} 个，'
            '可能有 CSV 还未装载'
        )

    archive_codes = {os.path.basename(path)[:-4] for path in daily_files}
    missing_codes = archive_codes - last_dates.keys()
    if missing_codes:
        sample = ', '.join(sorted(missing_codes)[:3])
        raise _PreviewSnapshotUnavailable(
            f'{len(missing_codes)} 个归档 CSV 在库内没有日线（如 {sample}），'
            '可能有 CSV 还未装载'
        )

    append_files = _csv_files_in(_CSV_DAILY_DIRS[1])
    if len(append_files) > _PREVIEW_APPEND_MAX_FILES:
        raise _PreviewSnapshotUnavailable(
            f'待装载 CSV 过多（{len(append_files)} 个），库内快照可能严重滞后'
        )
    for csv_file in append_files:
        raw = _csv_last_date(csv_file)
        parsed = _normalize_last_date(raw) if raw else None
        if not parsed:
            continue
        code = os.path.basename(csv_file)[:-4]
        if code not in last_dates or parsed > last_dates[code]:
            last_dates[code] = parsed

    _include_listed_stocks_without_daily(last_dates, stocks)
    logger.info(
        '[增量任务生成] 快速预览快照 code_count=%d archive=%d append=%d',
        len(last_dates), len(daily_files), len(append_files),
    )
    return last_dates


def _last_dates_for_generation(conn, stocks, *, dry_run: bool,
                               fast_preview: bool) -> Dict[str, datetime]:
    """按调用场景选择「最后交易日」口径。

    只有「核心日线·一键生成」的预览同时给出 dry_run + fast_preview；快照不可用
    时静默退回原来的完整路径，保证预览永远不会因为提速改造而失败。
    """
    if dry_run and fast_preview:
        try:
            return _preview_last_dates(conn, stocks)
        except Exception as exc:  # noqa: BLE001
            logger.warning('[增量任务生成] 快速预览快照不可用，退回完整扫描: %s', exc)

    if FileConfig.get('data_source') == 'csv':
        last_dates = _get_all_stocks_last_date_cvs()
    else:
        last_dates = _get_all_stocks_last_date(conn=conn)
    # 两种模式都要以 stock_info 为主目录补全新代码；否则 stock_daily 中没有
    # 首行时，这些股票永远不会进入生成队列。
    _include_listed_stocks_without_daily(last_dates, stocks)
    return last_dates


def _listing_date_or_default(value: Any) -> datetime:
    """把上市日归一为“增量起点前一天”；缺失或损坏时使用保守默认值。

    generate() 统一按 ``last_date + 1 day`` 计算起点。这里故意返回上市日的前一天，
    使尚无日线的新代码包含上市首日；缺失上市日时则从 2020-01-01 开始。
    """
    if isinstance(value, datetime):
        listing_date = value.replace(tzinfo=None)
    elif isinstance(value, date):
        listing_date = datetime.combine(value, datetime.min.time())
    elif isinstance(value, str):
        listing_date = None
        text = value.strip()
        for pattern in ('%Y-%m-%d', '%Y%m%d', '%Y-%m-%d %H:%M:%S'):
            try:
                listing_date = datetime.strptime(text, pattern)
                break
            except ValueError:
                continue
    else:
        listing_date = None
    if listing_date is None:
        listing_date = datetime(2020, 1, 1)
    return listing_date - timedelta(days=1)


def _include_listed_stocks_without_daily(
    last_dates: Dict[str, datetime], stocks: list[dict[str, Any]]
) -> Dict[str, datetime]:
    """把 stock_info 中尚无任何行情记录的新代码补入增量扫描集合。

    ClickHouse 的 ``stock_daily`` 聚合只能看到已经抓过的代码。若生成逻辑只遍历
    这份结果，新上市或首次纳入基础信息、但日线仍为 0 行的股票永远不会生成首个
    增量任务。上市日缺失时使用 2020-01-01，避免把空值误当成“无需更新”。
    """
    for stock in stocks:
        code = stock.get('code')
        if code and code not in last_dates:
            last_dates[code] = _listing_date_or_default(stock.get('listing_date'))
    return last_dates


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

    # 本次执行是否因停牌而跳过。队列消费端据此把任务记成「成功但无新数据」，
    # 而不是「下载完成」——停牌日库里本来就没有行情，不该算作增量闭环的一环。
    no_new_data = False

    def __init__(self, orm = None):
        # 仅要求传入orm，其余字段在generate()时设置
        super().__init__(orm, task_type="", task_desc="", params=None, priority=0)

    def generate(self, task_type: str, task_desc: str = "", params: Optional[Dict[str, Any]] = None, priority: int = 1, conn=None, dry_run: bool = False, fast_preview: bool = False) -> Dict[str, int]:
        """扫描全部股票，为存在增量区间的股票逐个入队，返回各跳过原因的计数。

        跳过规则：起止同区间（无新增）、区间全为非交易日、队列里已有同参数任务。
        dry_run=True 时只统计不入队。``fast_preview=True`` 仅由「核心日线·一键生成」
        的预览传入，改用 ClickHouse 聚合快照取最后交易日，避免逐个打开 5,667 个
        CSV；正式生成与其他预览调用方保持原口径不变。
        注意：循环内会覆盖 self.task_* 字段，逐个调用 super().generate()。
        """
        # 在生成前配置必要字段
        self.task_type = task_type
        self.task_desc = task_desc
        self.params_str = self._ensure_json_str(params)
        self.priority = priority

        # 获取所有股票的最后交易日日期
        from global_config.stock_info import StockInfo
        stocks = StockInfo.get_all_stocks(raise_on_error=True)
        known_stock_codes = {
            str(stock.get('code'))
            for stock in (stocks or [])
            if is_a_share_code(stock.get('code'), stock.get('market'))
        }
        if not known_stock_codes:
            raise RuntimeError('stock_info 股票主目录为空，拒绝生成增量更新任务')

        last_dates = _last_dates_for_generation(
            conn, stocks, dry_run=dry_run, fast_preview=fast_preview,
        )

        with _GENERATE_LOCK:
            # 查重范围覆盖「待处理 / 处理中 / 失败」。
            #
            # 此前只查「待处理/处理中」，于是同一天里前一轮生成的任务失败后，
            # 下一轮生成会为同一只股票、同一区间再造一条任务。失败任务不会
            # 被队列消费，却会被「失败重试」批量拉回队列——两者叠加就是
            # 2026-11-06 观察到的 78 条重复失败任务。
            #
            # 失败态也算「已存在」，代价是：某只股票失败后当天不会被重新
            # 生成任务。这正是想要的行为——失败已经重试过一次（队列自动
            # 重试），再生成一条只是重复劳动；真想再试，走「失败重试」。
            active_task_param_keys = set()
            if hasattr(self.orm, 'list_tasks'):
                for task_status in ('待处理', '处理中', '失败'):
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

            # 停牌代码全集只取一次（读本地名单表），而不是对 5600 多只
            # 股票逐只查询。名单由 15:20 的定时计划从新浪实时行情采集。
            suspended_codes = _suspended_codes_for_day(_suspension_day(end_date))
            if suspended_codes:
                logger.info("[增量任务生成] 当日停牌 %d 只: %s",
                            len(suspended_codes),
                            ','.join(sorted(suspended_codes)) or '(无)')

            # 循环生成每个股票的增量更新任务
            task_ids = []
            skip_no_range = 0
            skip_non_trading = 0
            skip_duplicate = 0
            skip_delisted = 0
            skip_non_stock = 0
            skip_suspended = 0
            for code, last_date in last_dates.items():

                # 已确认退市：跳过，不生成增量任务
                if code in delisted:
                    skip_delisted += 1
                    logger.debug("股票 %s 已确认退市（%s），跳过生成任务", code, delisted[code])
                    continue

                # stock_daily 和历史 CSV 可能混入 ETF、指数、可转债等代码。
                # 增量更新只处理 stock_info 的可信 A 股主目录；不在主目录里的
                # 代码单独计数，避免把非股票代码重新放回 STOCK_Update 队列。
                if not is_a_share_code(code) or code not in known_stock_codes:
                    skip_non_stock += 1
                    logger.info("代码 %s 不是可信 A 股，跳过增量任务生成", code)
                    continue

                # 计算起始日期（最后交易日的次日）
                if last_date:
                    start_date = (last_date + timedelta(days=1)).strftime('%Y%m%d')
                else:
                    # 如果没有历史数据，使用默认起始日期
                    start_date = '20200101'

                # 起止日期相同表示没有可生成的增量区间，避免创建空跑任务。
                if start_date > end_date:
                    skip_no_range += 1
                    logger.debug("股票 %s 无新增日期区间(%s~%s)，跳过生成任务", code, start_date, end_date)
                    continue

                # start == end 时要分两种情况：
                # - 那天是非交易日（如假期最后一天）：区间里没有真正的交易日，
                #   生成任务只会空跑，跳过（这是 002813 用例的意图）；
                # - 那天是交易日：说明库里就缺这一天，是真缺口，必须补抓。
                #   早先一律跳过，导致 2026-10-28 有 1052 只股票永远停在
                #   前一交易日（抓取失败后没再补）。
                if start_date == end_date and _is_non_trading_day(start_date):
                    skip_no_range += 1
                    logger.debug(
                        "股票 %s 区间(%s~%s)全为非交易日，跳过生成任务",
                        code, start_date, end_date,
                    )
                    continue

                # 判断起止日期是否均为非交易日，若是则跳过
                if is_all_holiday(start_date, end_date):
                    skip_non_trading += 1
                    logger.debug("股票 %s 的起止日期(%s~%s)均为非交易日，跳过生成任务", code, start_date, end_date)
                    continue

                # 停牌股当天必然没有行情，生成任务只会失败、失败、再失败。
                # 在生成阶段就跳过，避免每天为同一只停牌股新增一条注定
                # 失败的任务（2026-11-06 实测 6 只停牌股产生了 78 条重复
                # 失败任务）。
                if code in suspended_codes:
                    skip_suspended += 1
                    logger.info("股票 %s 当日停牌，跳过增量任务生成", code)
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
                "skipped_duplicate=%d skipped_delisted=%d skipped_non_stock=%d "
                "skipped_suspended=%d total=%d",
                "(预览)" if dry_run else "",
                len(task_ids),
                skip_no_range,
                skip_non_trading,
                skip_duplicate,
                skip_delisted,
                skip_non_stock,
                skip_suspended,
                len(last_dates),
            )
            return {
                "generated": len(task_ids),
                "skipped_no_range": skip_no_range,
                "skipped_non_trading": skip_non_trading,
                "skipped_duplicate": skip_duplicate,
                "skipped_delisted": skip_delisted,
                "skipped_non_stock": skip_non_stock,
                "skipped_suspended": skip_suspended,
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
        # 队列通常为每条任务创建实例，但测试、手工调用和某些 worker 路径会
        # 复用实例；停牌标记只属于当前这一次执行，不能泄漏到下一条任务。
        self.no_new_data = False

        # 检查参数
        if params_str:
            self.params_str = params_str
        params = self._parse_params()
        
        code = str(params.get('code') or '').strip()
        start_date = params.get('start_date')
        end_date = params.get('end_date')
        # stock_daily 没有复权类型维度，增量任务统一只抓取不复权行情。
        # 兼容已经入队的旧任务，避免 adjust=all 再展开为三次请求。
        adjust = ''
        # 巡检生成的补数任务带 prefer_source：让东财排到降级链首位，补回
        # 新浪源漏采的历史日线。正常 16:30 增量任务不带该字段，走默认多源降级。
        # 旧任务（无此字段）也自然兼容，值为 None。
        prefer_source = params.get('prefer_source') or None

        logger.debug(
            "[增量任务执行] 开始 code=%s range=%s~%s adjust=%s prefer=%s save_to=CSV文件",
            code, start_date, end_date, adjust, prefer_source or '-')

        if not code or not start_date or not end_date:
            logger.error("增量更新任务缺少必要参数: %s", params)
            return False

        # 执行期再次校验，不能相信历史任务表。此前债券代码从污染主目录入队后，
        # run() 仍会调用行情源并把结果写入 daily_append，最终被当作股票装载。
        if not is_a_share_code(code):
            message = f"code={code} 非 A 股代码，拒绝执行"
            logger.error("[增量任务执行] %s", message)
            self.record_error(message)
            return False

        # 停牌股直接跳过：停牌当天行情源必然拿不到数据（新浪/腾讯返空、
        # 东财报错），继续抓只会得到「所有数据源都返回空」的失败结论，
        # 再被队列重试一次，最后反复失败把队列拖到熔断。
        # 判定失败（拿不到停牌证据）时不跳过，保持原有失败路径——宁可多抓
        # 一次，也不能因为证据缺失而静默漏数。
        if _is_suspended_for_task(code, end_date):
            logger.info("[增量任务执行] %s 停牌，跳过抓取", code)
            # no_new_data：停牌不是「下载完成」，别把它算进「今日增量闭环」
            # 的已完成数，否则闭环会显示成功而库里其实没有这一天的数据。
            self.no_new_data = True
            return True

        normalized_start_date = norm_date(start_date)
        normalized_end_date = norm_date(end_date)
        # start == end 不代表「没有新增区间」：它表示只差一天（库里缺这一天），
        # 正是需要补抓的场景。早先一律当空区间跳过，导致补抓任务秒退、
        # 标记成功却什么都没抓，缺口永远补不上（2026-10-28 实测 1052 只）。
        # 真正的空区间是 start > end，生成阶段已经过滤掉了。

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
                        adjust=adj,
                        prefer_source=prefer_source,
                    )
                    if df is None or df.empty:
                        # 空结果不等于「没数据」：数据源限流时同样会返回空表，
                        # 记成成功会把当天行情静默漏掉。交易日 + 有历史 + 不在
                        # 无成交名单时按失败处理，交给队列重试一次。
                        #
                        # 例外：抓取器已用可信源确认「区间内确实零成交」
                        # （no_trade_confirmed）。这与「数据源限流返空」不同，
                        # 是停牌/退市这类真实无成交，必须按正常跳过处理。
                        # 2026-11-02 实测 38 只停牌股（002827/601326/002717 等）
                        # 在东财 push2his 整体不可达时呈现「新浪空 + 腾讯空 +
                        # 东财报错」，此前被判成失败；无成交名单表当时几乎是空的，
                        # 靠名单无法识别停牌，只能由可信源给出结论。
                        if not getattr(fetcher, "no_trade_confirmed", False) and \
                                _empty_result_is_suspicious(code, start_date, end_date, conn):
                            raise RuntimeError(
                                f"所有数据源都返回空 code={code} range={start_date}~{end_date}，"
                                "按抓取失败处理（可能是数据源限流）"
                            )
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
