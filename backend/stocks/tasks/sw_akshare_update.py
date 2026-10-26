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
    """
    grouped: dict = {}
    for record in records:
        code = str(record.get('指数代码') or '').strip()
        if not code:
            continue
        grouped.setdefault(code, []).append(record)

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


def _run(start: date, end: date) -> None:
    """后台线程主体：按层级逐年抓取落盘，全部完成后触发一次装载。

    单个层级失败不中断整体（记入 failures）；_state 的 running/stopping 由外部
    读写，本函数只负责在结束时复位状态。
    """
    total_rows = 0
    failures: List[str] = []
    try:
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

        # 采集完成 → 合并增量、打包临时文件、HTTP 导入、删临时
        if not _is_stopping() and total_rows:
            try:
                if not _load_into_clickhouse():
                    failures.append('装载')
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
                'message': f'完成：写入 {total_rows} 行'
                           + (f'，失败 {len(failures)} 项' if failures else ''),
                'ended_at': datetime.now().isoformat(),
            })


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
            'done': 0, 'rows': 0, 'failed': [], 'current': '', 'message': '启动中',
            'started_at': datetime.now().isoformat(), 'ended_at': None,
            'start_date': start.isoformat(), 'end_date': end.isoformat(),
        })
    _thread = threading.Thread(target=_run, args=(start, end),
                               name="sw-akshare-update", daemon=True)
    _thread.start()
    return {'started': True, 'start_date': start.isoformat(), 'end_date': end.isoformat(),
            'total': len(SYMBOLS), 'message': '已启动'}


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
                'done': 0, 'rows': 0, 'failed': [], 'current': '', 'message': '启动中',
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
        return f"done: {start} ~ {end}, rows={rows}"
    except Exception as exc:
        logger.exception("[申万akshare] 定时任务异常")
        with _lock:
            _state.update({'running': False, 'message': f'失败: {exc}'})
        _alert_failure(start, end, 0, [str(exc)])
        return f"failed: {exc}"
