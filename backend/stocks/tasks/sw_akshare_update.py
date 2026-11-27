"""申万指数日频数据抓取（数据源：akshare index_analysis_daily_sw）。

每日定时或手动触发：按申万指数层级逐年下载，把记录**按指数代码**落到本地增量目录
`data/sw_index_append/<code>.csv`（14 列），随后复用装载链路把「增量 → 完整」合并、
打包成一个临时 all.csv、经 HTTP 导入 ClickHouse `sw_index`（ReplacingMergeTree，按
(IndustryCode,date) 去重），导入成功后删除临时文件。

本地落盘（2026-10-07 起，按指数）：
- `data/sw_index_download/<code>.csv` —— 每个指数的完整历史；
- `data/sw_index_append/<code>.csv` —— 每个指数待装载的增量（装载成功后清空）。

旧的「按层级/年区间」碎片文件（`sw_index_download/<level>/<起>_<止>.csv`）已废弃；
旧表由浏览器插件导出、经 restore 导入，已归档为 `sw_index_legacy`（见 db/sql/sw_index.sql）。
"""

import logging
import math
import csv
import os
import threading
import time
from datetime import date, datetime, timedelta
from typing import List, Optional

import requests
from django.conf import settings

from db.db_pool import get_conn, put_conn

from stocks.dates import to_date

logger = logging.getLogger(__name__)

TABLE = 'sw_index'
# 本地落盘目录（相对 BASE_DIR）
MAIN_DIR = 'data/sw_index_download'
APPEND_DIR = 'data/sw_index_append'
# 申万指数层级（akshare symbol 取值）；三级行业已实测可用
SYMBOLS = ['一级行业', '二级行业', '三级行业', '风格指数']
SYMBOL_KEYS = {
    '一级行业': 'level1',
    '二级行业': 'level2',
    '三级行业': 'level3',
    '风格指数': 'style',
}
# 全量回填的默认起点（表为空时）
DEFAULT_START = date(2021, 1, 1)
# 层级之间的间隔，避免连续请求过快
SYMBOL_DELAY_SECONDS = 1.0
# 分页大小、最大尝试次数、各次重试前的等待秒数
PAGE_SIZE = 1000
REQUEST_ATTEMPTS = 3
RETRY_DELAYS_SECONDS = (1.0, 2.0)
# 申万研究所指数分析接口（不走 akshare，直接 HTTP 请求）
INDEX_ANALYSIS_URL = 'https://www.swsresearch.com/institute-sw/api/index_analysis/index_analysis_report/'
INDEX_ANALYSIS_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                  '(KHTML, like Gecko) Chrome/114.0.0.0 Safari/537.36',
}
# TLS 校验开关。申万研究站（swsresearch.com）的证书链在部分部署环境不被信任，
# 若强制校验会导致采集直接失败，故默认关闭（verify=False）以保持现有行为。
# 在已信任该证书链的环境可设 SW_AKSHARE_VERIFY_TLS=1 打开校验（推荐生产环境开启）。
# 关闭校验时每次请求都会打一条 warning，避免「静默降级」无人察觉。
VERIFY_TLS = os.getenv('SW_AKSHARE_VERIFY_TLS', '') in ('1', 'true', 'yes')

# akshare 中文列 → sw_index 列（顺序与 INSERT 一致）
COLUMN_MAP = [
    ('指数代码', 'IndustryCode', str),
    ('发布日期', 'date', None),          # date 单独处理
    ('收盘指数', 'indexClose', float),
    ('成交量', 'volume', float),
    ('涨跌幅', 'pctChange', float),
    ('换手率', 'turnoverRate', float),
    ('市盈率', 'pe', float),
    ('市净率', 'pb', float),
    ('均价', 'avgPrice', float),
    ('成交额占比', 'amountRatio', float),
    ('流通市值', 'floatMv', float),
    ('平均流通市值', 'avgFloatMv', float),
    ('股息率', 'dividendYield', float),
]
INSERT_COLUMNS = [col for _, col, _ in COLUMN_MAP]

_lock = threading.Lock()
_state = {
    'running': False,
    'stopping': False,
    'total': 0,       # 总层级数
    'done': 0,
    'rows': 0,        # 累计写入增量行数
    'failed': [],     # 抓取/装载失败的层级
    # 补洞后仍缺的交易日：数据源没返回（不是我们没抓），需要人工确认。
    # 与 failed 分开：这不代表本次任务失败，但要能看见。
    'still_missing': [],
    'current': '',
    'message': '空闲',
    'started_at': None,
    'ended_at': None,
    'start_date': None,
    'end_date': None,
}
_thread: Optional[threading.Thread] = None


def get_state() -> dict:
    """返回当前更新状态的快照副本（加锁读取，避免调用方读到半更新状态）。"""
    with _lock:
        return dict(_state)


def _is_stopping() -> bool:
    """加锁读取停止标志：写入方持 _lock，读取也必须持锁，避免读到撕裂/过期值。"""
    with _lock:
        return bool(_state['stopping'])


def _min_stored_date(conn) -> Optional[date]:
    """所有指数里「最早一个的最新日期」，用于补齐单个指数的历史空洞。

    以前取全表 max(date)：只要有一只指数更新到最新，其它指数缺失的历史区间
    就永远不会再被抓（起点永远是 max+1）。改成按指数取各自的 max，再取最小，
    这样落后的指数会把自己的缺口重新拉一遍；正常情况下各指数日期一致，
    行为与原来相同。
    """
    # ClickHouse 聚合在空表上返回 epoch 零值，用 minOrNull 区分「没有数据」
    rows = conn.execute(
        f"SELECT minOrNull(last_date) FROM ("
        f"SELECT IndustryCode, maxOrNull(date) AS last_date FROM {TABLE} "
        f"GROUP BY IndustryCode)"
    )
    if not rows or rows[0][0] is None:
        return None
    return to_date(rows[0][0])


def _missing_trading_days(conn, start: date, end: date) -> List[date]:
    """找出区间内「交易日历判为开市、但 sw_index 里没有数据」的交易日。

    增量的起点是「各指数最新日期的最小值 + 1」，只能往后补，**永远补不到
    中间的洞**：2026-10-15 整表缺失时，之后每天的增量都从最新日期往后走，
    那个洞一直留着（申万拥挤度与周期状态因此在 10-15 与 11-12 两列显示
    「未知」——后者是前者往后 20 个交易日的动量基准）。

    数据源偶尔会整日不返回（申万研究所接口当天缺页），所以补数必须能定位
    中间的缺口，而不是只看「落后了几天」。

    日历不可用时返回空：宁可漏补也不据工作日瞎猜。
    """
    from stocks.trading_calendar import (
        CalendarSyncError,
        get_projected_days,
        get_published_calendar,
    )

    try:
        calendar = get_published_calendar()
        projected = get_projected_days()
    except CalendarSyncError as exc:
        logger.warning("[申万akshare] 交易日历不可用，跳过漏日检测: %s", exc)
        return []

    open_days = {
        day for day, is_open in calendar.items()
        if is_open and day not in projected and start <= day <= end
    }
    if not open_days:
        return []
    rows = conn.execute(
        f"SELECT DISTINCT toDate(date) FROM {TABLE} "
        f"WHERE date >= %(start)s AND date <= %(end)s",
        {"start": start.isoformat(), "end": end.isoformat()},
    )
    present = {to_date(row[0]) for row in rows if row and row[0] is not None}
    return sorted(day for day in open_days if day not in present)


def _row_tuple(record: dict) -> tuple:
    """把 akshare 的一条记录映射成 INSERT 的元组。"""
    out = []
    for src, _col, caster in COLUMN_MAP:
        value = record.get(src)
        if caster is str:
            out.append(str(value) if value is not None else '')
        elif caster is None:
            day = to_date(value)
            out.append(datetime(day.year, day.month, day.day) if day else datetime(1970, 1, 1))
        else:
            try:
                out.append(float(value) if value is not None else 0.0)
            except (TypeError, ValueError):
                out.append(0.0)
    return tuple(out)


def _year_ranges(start: date, end: date):
    """把 [start, end] 切成按自然年对齐的区间，逐段 yield (段起, 段止)。"""
    current = start
    while current <= end:
        chunk_end = min(date(current.year, 12, 31), end)
        yield current, chunk_end
        current = chunk_end + timedelta(days=1)


def _append_dir() -> str:
    directory = os.path.join(str(settings.BASE_DIR), *APPEND_DIR.split('/'))
    os.makedirs(directory, exist_ok=True)
    return directory


def _append_csv_path(code: str) -> str:
    return os.path.join(_append_dir(), f'{code}.csv')


def _append_records_by_code(records: List[dict]) -> int:
    """把一批抓取记录按指数代码分组，追加到 `sw_index_append/<code>.csv`。

    新文件先写表头；返回实际写入的行数。重复行交由合并阶段（按行去重）消解。

    缺指数代码的记录会被跳过，但**必须计数告警**：2026-10-15 整表少一天、
    且没有任何报错，就是「数据源返回了行、但字段不全」这类情况最难查——
    静默丢弃会让整天的数据凭空消失，下次排查只能靠反推。
    """
    grouped: dict = {}
    skipped = 0
    for record in records:
        code = str(record.get('指数代码') or '').strip()
        if not code:
            skipped += 1
            continue
        grouped.setdefault(code, []).append(record)
    if skipped:
        logger.warning(
            "[申万akshare] %d 条记录缺指数代码，已跳过（占本批 %d 条）",
            skipped, len(records),
        )

    written = 0
    for code, recs in grouped.items():
        path = _append_csv_path(code)
        is_new = not os.path.exists(path)
        with open(path, 'a', encoding='utf-8', newline='') as staged:
            writer = csv.writer(staged)
            if is_new:
                writer.writerow(INSERT_COLUMNS)
            for record in recs:
                writer.writerow(_row_tuple(record))
        written += len(recs)
    return written


def _clear_append_dir() -> None:
    """装载成功后清空增量目录，使 append 只保留「待装载」的增量。"""
    directory = _append_dir()
    for name in os.listdir(directory):
        if name.lower().endswith('.csv'):
            try:
                os.remove(os.path.join(directory, name))
            except OSError:
                logger.warning("[申万akshare] 清理增量文件失败 %s", name)


def _load_into_clickhouse() -> bool:
    """合并增量→完整、打包临时 all.csv、HTTP 导入、删临时文件（复用装载链路）。

    成功（无失败层级）时清空增量目录。返回是否成功。
    """
    from views.restore_backup import run_load_pipeline_sync, PipelineBusy

    with _lock:
        _state['message'] = '装载 ClickHouse（合并 → 打包 → 导入）'
    try:
        job = run_load_pipeline_sync(MAIN_DIR, APPEND_DIR, TABLE)
    except PipelineBusy:
        logger.warning("[申万akshare] 已有装载任务在执行，本次跳过自动装载")
        return False

    if job.get('status') == 'completed' and not job.get('failed_count'):
        _clear_append_dir()
        logger.info("[申万akshare] 装载完成，增量目录已清空")
        return True
    logger.error(
        "[申万akshare] 装载未完成 status=%s failed=%s error=%s",
        job.get('status'), job.get('failed_count'), job.get('error'),
    )
    return False


def _fetch_symbol(symbol: str, start: date, end: date, on_progress=None,
                  on_retry=None) -> List[dict]:
    """分页抓取一个层级；扩大单页并报告页进度，避免全量回填长时间无反馈。"""
    import akshare as ak
    from global_config.data_fetch import AkshareFetcher

    def fetch_pages(symbol, start_date, end_date, on_progress, on_retry):
        def fetch_page(params, page, total_pages):
            params['page'] = page
            if on_progress:
                on_progress(page, total_pages, params['start_date'], params['end_date'])
            for attempt in range(1, REQUEST_ATTEMPTS + 1):
                try:
                    # 默认关闭 TLS 校验（该站点证书链不被本环境信任）；每次请求都记一条
                    # warning，提醒当前处于「未校验证书」状态。设 SW_AKSHARE_VERIFY_TLS=1
                    # 可改为校验（见模块顶部说明）。
                    if not VERIFY_TLS:
                        logger.warning("[申万akshare] 已关闭 TLS 校验（SW_AKSHARE_VERIFY_TLS 未开启）")
                    response = requests.get(
                        INDEX_ANALYSIS_URL, params=params, headers=INDEX_ANALYSIS_HEADERS,
                        verify=VERIFY_TLS,
                    )
                    response.raise_for_status()
                    return response.json()['data']
                except (requests.RequestException, ValueError):
                    if attempt >= REQUEST_ATTEMPTS:
                        raise
                    if on_retry:
                        on_retry(
                            page, attempt + 1, REQUEST_ATTEMPTS,
                            params['start_date'], params['end_date'],
                        )
                    time.sleep(RETRY_DELAYS_SECONDS[attempt - 1])

        records = []
        chunk_start = start_date
        while chunk_start <= end_date:
            chunk_end = min(date(chunk_start.year, 12, 31), end_date)
            params = {
                'page': 1,
                'page_size': PAGE_SIZE,
                'index_type': symbol,
                'start_date': chunk_start.strftime('%Y-%m-%d'),
                'end_date': chunk_end.strftime('%Y-%m-%d'),
                'type': 'DAY',
                'swindexcode': 'all',
            }
            payload = fetch_page(params, 1, 0)
            total_pages = math.ceil(int(payload['count']) / PAGE_SIZE)
            if total_pages:
                if on_progress:
                    on_progress(1, total_pages, params['start_date'], params['end_date'])
                records.extend(payload.get('results') or [])
                for page in range(2, total_pages + 1):
                    payload = fetch_page(params, page, total_pages)
                    records.extend(payload.get('results') or [])
            chunk_start = chunk_end + timedelta(days=1)

        columns = {
            'swindexcode': '指数代码',
            'swindexname': '指数名称',
            'bargaindate': '发布日期',
            'closeindex': '收盘指数',
            'bargainamount': '成交量',
            'markup': '涨跌幅',
            'turnoverrate': '换手率',
            'pe': '市盈率',
            'pb': '市净率',
            'meanprice': '均价',
            'bargainsumrate': '成交额占比',
            'negotiablessharesum1': '流通市值',
            'negotiablessharesum2': '平均流通市值',
            'dp': '股息率',
        }
        return [
            {columns.get(key, key): value for key, value in row.items()}
            for row in records
        ]

    return AkshareFetcher(ak=ak)._call_with_requests_timeout(
        fetch_pages,
        timeout=12,
        symbol=symbol,
        start_date=start,
        end_date=end,
        on_progress=on_progress,
        on_retry=on_retry,
    )


def _run(start: date, end: date, repair_gaps: bool = True,
         repair_dates: Optional[List[date]] = None) -> None:
    """后台线程主体：按层级逐年抓取落盘，全部完成后触发一次装载。

    单个层级失败不中断整体（记入 failures）；_state 的 running/stopping 由外部
    读写，本函数只负责在结束时复位状态。

    ``repair_gaps=True`` 时，采集完成后额外做一轮**补洞**：定位表内缺失的
    交易日并只抓这些天。常规增量只会往后补（起点是各指数最新日期 +1），
    中间的洞永远补不上（2026-10-15 整表缺失就是这么留下的）。
    """
    total_rows = 0
    failures: List[str] = []
    still_missing: List[str] = []
    try:
        if repair_dates is None:
            for idx, symbol in enumerate(SYMBOLS):
                if _is_stopping():
                    break
                with _lock:
                    _state['current'] = symbol
                    _state['message'] = f'准备下载 {symbol}'
                try:
                    for chunk_start, chunk_end in _year_ranges(start, end):
                        if _is_stopping():
                            break

                        def report_page(page, total_pages, period_start, period_end):
                            with _lock:
                                page_count = str(total_pages) if total_pages else '等待数据源响应'
                                _state['message'] = (
                                    f'下载 {symbol}（{period_start[:4]} 年，'
                                    f'数据页 {page}/{page_count}）'
                                )

                        def report_retry(page, attempt, max_attempts, period_start, period_end):
                            with _lock:
                                _state['message'] = (
                                    f'下载 {symbol}（{period_start[:4]} 年，数据页 {page}，请求失败，'
                                    f'重试 {attempt}/{max_attempts}）'
                                )

                        records = _fetch_symbol(
                            symbol, chunk_start, chunk_end,
                            on_progress=report_page, on_retry=report_retry,
                        )
                        written = _append_records_by_code(records)
                        total_rows += written
                        logger.info(
                            "[申万akshare] %s %s 年写入增量 %d 行",
                            symbol, chunk_start.year, written,
                        )
                        with _lock:
                            _state['rows'] = total_rows
                            _state['message'] = (
                                f'写入增量 {symbol}（{chunk_start.year} 年，{written} 行）'
                            )
                except Exception as exc:
                    failures.append(symbol)
                    logger.error("[申万akshare] %s 下载失败: %s", symbol, exc)
                with _lock:
                    _state['done'] = idx + 1
                    _state['rows'] = total_rows
                    _state['failed'] = list(failures)
                time.sleep(SYMBOL_DELAY_SECONDS)

        # 补洞：常规增量只往后走，中间的缺失交易日要单独抓一遍。
        if repair_gaps and not _is_stopping():
            try:
                total_rows += _repair_missing_days(start, end, requested_dates=repair_dates)
            except Exception as exc:
                logger.exception("[申万akshare] 补洞失败")
                failures.append('补洞')

        # 采集完成 → 合并增量、打包临时文件、HTTP 导入、删临时
        if not _is_stopping() and (total_rows or repair_dates is not None):
            try:
                if not _load_into_clickhouse():
                    failures.append('装载')
                elif repair_gaps:
                    # 装载成功后再复核：仍然缺的日子说明数据源没给，
                    # 不是我们没抓——要明确报出来，不能假装补上了。
                    still_missing = _verify_sw_index_gaps()
            except Exception as exc:
                logger.exception("[申万akshare] 装载异常")
                failures.append('装载')
                with _lock:
                    _state['failed'] = list(failures)
    finally:
        with _lock:
            _state.update({
                'running': False,
                'stopping': False,
                'current': '',
                'failed': list(failures),
                'still_missing': list(still_missing),
                'message': f'完成：写入 {total_rows} 行'
                           + (f'，失败 {len(failures)} 项' if failures else '')
                           + (f'，仍缺 {len(still_missing)} 个交易日（数据源未返回）'
                              if still_missing else ''),
                'ended_at': datetime.now().isoformat(),
            })


def _repair_missing_days(start: date, end: date,
                         requested_dates: Optional[List[date]] = None) -> int:
    """重抓表内缺失的交易日，返回写入行数。

    先算出「日历判为开市、表里却没有」的交易日，再按层级把这些天单独抓一遍。
    抓到的数据与常规增量落在同一个 append 目录，最后由同一条装载链路入库，
    因此补洞与正常更新走的是完全相同的路径（幂等、可重跑）。

    扫描窗口是**表内已有的全部区间**而不是本次增量区间：增量起点是
    「各指数最新日期 + 1」，那个区间里根本没有漏日可言。

    缺失日按邻近度分组再抓：两个缺失日相隔很远时若合成一个区间，会把
    中间几年整个重抓一遍（2021-08 与 2026-10 之间的跨度是 5 年）。
    """
    if requested_dates is not None:
        missing = sorted({day for day in requested_dates if start <= day <= end})
    else:
        conn = get_conn()
        try:
            rows = conn.execute(f"SELECT min(toDate(date)), max(toDate(date)) FROM {TABLE}")
            if not rows or not rows[0] or not rows[0][0]:
                return 0
            table_start = to_date(rows[0][0])
            table_end = to_date(rows[0][1]) if rows[0][1] else end
            # 扫描到表内最新日为止（含），这样「最新日之后的停更」由时效检查负责，
            # 不在这里重复处理。
            scan_end = min(table_end, end)
            missing = _missing_trading_days(conn, table_start, scan_end)
        finally:
            put_conn(conn)
    if not missing:
        return 0

    logger.info(
        "[申万akshare] 检测到 %d 个缺失交易日，开始补洞：%s",
        len(missing),
        "、".join(day.isoformat() for day in missing[:10]),
    )
    with _lock:
        _state['message'] = f'补洞 {len(missing)} 个缺失交易日'

    written = 0
    failures: List[str] = []
    for symbol in SYMBOLS:
        if _is_stopping():
            break
        try:
            for chunk_start, chunk_end in _group_missing_days(missing):
                if _is_stopping():
                    break
                records = _fetch_symbol(symbol, chunk_start, chunk_end)
                count = _append_records_by_code(records)
                written += count
                logger.info(
                    "[申万akshare] 补洞 %s %s~%s 写入 %d 行",
                    symbol, chunk_start, chunk_end, count,
                )
        except Exception as exc:
            failures.append(symbol)
            logger.error("[申万akshare] %s 补洞失败: %s", symbol, exc)
    if failures:
        logger.warning("[申万akshare] 补洞部分层级失败: %s", "、".join(failures))
    return written


def _verify_sw_index_gaps() -> List[str]:
    """装载后复核表内是否仍有缺失交易日，返回仍缺的日期（ISO 字符串）。

    补洞只是「再抓一遍」；如果数据源本身不返回这一天，抓多少次都补不上
    （2026-10-15 就是：上游的 10-16 涨跌幅是相对 10-15 算的，说明它有这天的
    收盘价，但报表接口没把那一行交给我们）。所以补完必须复核并把结果报出来，
    否则「补洞成功」会是个假象。
    """
    conn = get_conn()
    try:
        rows = conn.execute(f"SELECT min(toDate(date)), max(toDate(date)) FROM {TABLE}")
        if not rows or not rows[0] or not rows[0][0]:
            return []
        table_start = to_date(rows[0][0])
        table_end = to_date(rows[0][1])
        missing = _missing_trading_days(conn, table_start, table_end)
    except Exception as exc:  # 复核失败不应把整次更新记为失败
        logger.warning("[申万akshare] 补洞复核失败: %s", exc)
        return []
    finally:
        put_conn(conn)
    if missing:
        logger.warning(
            "[申万akshare] 装载后仍缺 %d 个交易日：%s；数据源未返回这些日期，需人工确认",
            len(missing), "、".join(day.isoformat() for day in missing[:10]),
        )
    return [day.isoformat() for day in missing]


def _group_missing_days(missing: List[date], max_span_days: int = 7) -> List[tuple]:
    """把缺失日按邻近度分组，返回 [(段起, 段止)]。

    相邻不超过 ``max_span_days`` 的缺失日合成一段（一次请求覆盖），
    跨度太远的分开抓，避免为了补一天而把中间几年全抓一遍。
    """
    groups: List[tuple] = []
    if not missing:
        return groups
    current_start = missing[0]
    current_end = missing[0]
    for day in missing[1:]:
        if (day - current_end).days <= max_span_days:
            current_end = day
            continue
        groups.append((current_start, current_end))
        current_start = day
        current_end = day
    groups.append((current_start, current_end))
    return groups


def _resolve_range(start: Optional[date], end: Optional[date]) -> tuple:
    """确定抓取区间：显式给定则用之；否则增量（最落后指数的 max(date)+1 ~ 今天）。"""
    if end is None:
        end = date.today()
    if start is None:
        conn = get_conn()
        try:
            last = _min_stored_date(conn)
        finally:
            put_conn(conn)
        start = (last + timedelta(days=1)) if last else DEFAULT_START
    return start, end


def start_update(start: Optional[date] = None, end: Optional[date] = None) -> dict:
    """启动一次抓取（后台线程）。返回 {started, start_date, end_date, ...}。"""
    global _thread
    with _lock:
        if _state['running']:
            return {'started': False, 'message': '已有更新在进行中'}
    try:
        start, end = _resolve_range(start, end)
    except Exception as exc:
        return {'started': False, 'message': f'确定抓取区间失败: {exc}'}
    if start > end:
        return {'started': False, 'message': f'区间为空（{start} ~ {end}），无需更新'}

    with _lock:
        _state.update({
            'running': True, 'stopping': False, 'total': len(SYMBOLS),
            'done': 0, 'rows': 0, 'failed': [], 'still_missing': [], 'current': '', 'message': '启动中',
            'started_at': datetime.now().isoformat(), 'ended_at': None,
            'start_date': start.isoformat(), 'end_date': end.isoformat(),
        })
    _thread = threading.Thread(target=_run, args=(start, end),
                               name="sw-akshare-update", daemon=True)
    _thread.start()
    return {'started': True, 'start_date': start.isoformat(), 'end_date': end.isoformat(),
            'total': len(SYMBOLS), 'message': '已启动'}


def start_gap_repair(missing_dates: List[str]) -> dict:
    """只修复巡检报告的申万缺失交易日，复用现有抓取/装载线程。"""
    parsed = sorted({to_date(value) for value in (missing_dates or []) if to_date(value)})
    if not parsed:
        return {'started': False, 'message': '没有有效的申万缺失日期'}
    with _lock:
        if _state['running']:
            return {'started': False, 'message': '已有更新在进行中'}
        _state.update({
            'running': True, 'stopping': False, 'total': 0, 'done': 0,
            'rows': 0, 'failed': [], 'still_missing': [], 'current': '',
            'message': f'准备修复 {len(parsed)} 个申万缺失交易日',
            'started_at': datetime.now().isoformat(), 'ended_at': None,
            'start_date': parsed[0].isoformat(), 'end_date': parsed[-1].isoformat(),
        })
    global _thread
    _thread = threading.Thread(
        target=_run,
        args=(parsed[0], parsed[-1]),
        kwargs={'repair_dates': parsed},
        name='sw-akshare-gap-repair', daemon=True,
    )
    _thread.start()
    return {
        'started': True,
        'dates': [day.isoformat() for day in parsed],
        'message': '已启动申万缺口修复',
    }


def stop_update() -> dict:
    with _lock:
        if not _state['running']:
            return {'stopped': False, 'message': '当前没有更新在进行'}
        _state['stopping'] = True
    return {'stopped': True, 'message': '已请求停止'}


def _alert_failure(start, end, rows, failed) -> None:
    """更新异常（有层级失败或零写入）时发告警；未配置 webhook 时静默。"""
    try:
        from stocks.notifications import send_alert
        send_alert(
            "申万指数更新异常",
            f"区间 {start} ~ {end}：写入 {rows} 行；失败层级 {failed or '无'}。"
            "常见原因：sw_index 表结构未迁移（仍是旧 44 列），写入报 No such column——"
            "执行 `python manage.py migrate_sw_index --apply` 修复。",
            level="warning",
            extra={"start": str(start), "end": str(end), "rows": rows, "failed": failed},
        )
    except Exception:
        logger.exception("[申万akshare] 发送告警失败")


def sw_akshare_job() -> str:
    """调度器任务入口：同步跑完一次增量更新，异常不外抛。

    返回 ``done:`` / ``noop:`` / ``skipped:`` / ``failed:`` 状态串；有层级或装载
    失败时返回 ``failed:``（零写入但无失败仍算 done，仅告警）。
    """
    with _lock:
        if _state['running']:
            return "skipped: 已有更新在进行中"
    start = end = None
    try:
        start, end = _resolve_range(None, None)
        if start > end:
            return f"noop: 区间为空（{start} ~ {end}）"
        with _lock:
            _state.update({
                'running': True, 'stopping': False, 'total': len(SYMBOLS),
                'done': 0, 'rows': 0, 'failed': [], 'still_missing': [], 'current': '', 'message': '启动中',
                'started_at': datetime.now().isoformat(), 'ended_at': None,
                'start_date': start.isoformat(), 'end_date': end.isoformat(),
            })
        _run(start, end)
        rows = _state.get('rows') or 0
        failed = _state.get('failed') or []
        if failed or rows == 0:
            _alert_failure(start, end, rows, failed)
        # 有层级/装载失败时必须返回 failed：调度器按返回值判定成败（见
        # scheduler_light._outcome_is_success），任务监控页也展示这个字符串。
        # 若仍返回 done，一次「3 个层级成功、1 个层级失败」的运行会被记成成功。
        # 零写入（非交易日）不算失败，只告警，避免每个周末都记一条假失败。
        if failed:
            return (f"failed: {start} ~ {end}, rows={rows}, "
                    f"failed={','.join(failed)}")
        still_missing = _state.get('still_missing') or []
        if still_missing:
            # 补洞抓过但数据源没返回：任务本身成功了，但缺口仍在。
            # 不记 failed（否则每天一条红），但要在结果里看得见。
            return (f"done: {start} ~ {end}, rows={rows}, "
                    f"still_missing={len(still_missing)}")
        return f"done: {start} ~ {end}, rows={rows}"
    except Exception as exc:
        logger.exception("[申万akshare] 定时任务异常")
        with _lock:
            _state.update({'running': False, 'message': f'失败: {exc}'})
        _alert_failure(start, end, 0, [str(exc)])
        return f"failed: {exc}"
