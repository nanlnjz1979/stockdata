"""申万指数日频数据抓取（数据源：akshare index_analysis_daily_sw）。

每日定时或手动触发：按申万指数层级逐年下载日频 CSV，再通过恢复导入器装载到
ClickHouse `sw_index` 表（ReplacingMergeTree，按 (IndustryCode,date) 去重）。

与旧链路的关系：旧表由浏览器插件导出 CSV、经 restore 导入；本模块改为
akshare 直取，旧表已归档为 `sw_index_legacy`（见 db_script/sw_index.sql）。
"""

import logging
import math
import csv
import os
import tempfile
import threading
import time
from datetime import date, datetime, timedelta
from typing import List, Optional

import requests
from django.conf import settings

from db.db_pool import get_conn, put_conn

logger = logging.getLogger(__name__)

TABLE = 'sw_index'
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
PAGE_SIZE = 1000
REQUEST_ATTEMPTS = 3
RETRY_DELAYS_SECONDS = (1.0, 2.0)
INDEX_ANALYSIS_URL = 'https://www.swsresearch.com/institute-sw/api/index_analysis/index_analysis_report/'
INDEX_ANALYSIS_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                  '(KHTML, like Gecko) Chrome/114.0.0.0 Safari/537.36',
}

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
    'rows': 0,        # 累计写入行数
    'failed': [],     # 抓取/写入失败的层级
    'current': '',
    'message': '空闲',
    'started_at': None,
    'ended_at': None,
    'start_date': None,
    'end_date': None,
}
_thread: Optional[threading.Thread] = None


def get_state() -> dict:
    with _lock:
        return dict(_state)


def _to_date(value) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).split()[0].split('T')[0]
    try:
        return datetime.strptime(text, '%Y-%m-%d').date()
    except ValueError:
        return None


def _max_stored_date(conn) -> Optional[date]:
    # ClickHouse max(DateTime) 在空表上返回 epoch 零值，而不是 NULL。
    rows = conn.execute(f"SELECT maxOrNull(date) FROM {TABLE}")
    if not rows or rows[0][0] is None:
        return None
    return _to_date(rows[0][0])


def _row_tuple(record: dict) -> tuple:
    """把 akshare 的一条记录映射成 INSERT 的元组。"""
    out = []
    for src, _col, caster in COLUMN_MAP:
        value = record.get(src)
        if caster is str:
            out.append(str(value) if value is not None else '')
        elif caster is None:
            day = _to_date(value)
            out.append(datetime(day.year, day.month, day.day) if day else datetime(1970, 1, 1))
        else:
            try:
                out.append(float(value) if value is not None else 0.0)
            except (TypeError, ValueError):
                out.append(0.0)
    return tuple(out)


def _year_ranges(start: date, end: date):
    current = start
    while current <= end:
        chunk_end = min(date(current.year, 12, 31), end)
        yield current, chunk_end
        current = chunk_end + timedelta(days=1)


def _stage_csv_path(symbol: str, start: date, end: date) -> str:
    directory = os.path.join(
        str(settings.BASE_DIR), 'data', 'sw_index_download', SYMBOL_KEYS[symbol]
    )
    os.makedirs(directory, exist_ok=True)
    return os.path.join(directory, f'{start.isoformat()}_{end.isoformat()}.csv')


def _write_stage_csv(path: str, records: List[dict]) -> int:
    directory = os.path.dirname(path)
    with tempfile.NamedTemporaryFile(
        mode='w', encoding='utf-8', newline='', suffix='.tmp',
        prefix='.sw-index-', dir=directory, delete=False,
    ) as staged:
        temp_path = staged.name
        writer = csv.writer(staged)
        writer.writerow(INSERT_COLUMNS)
        rows = [_row_tuple(record) for record in records]
        writer.writerows(rows)
    os.replace(temp_path, path)
    return len(rows)


def _count_stage_rows(path: str) -> int:
    with open(path, 'r', encoding='utf-8', newline='') as staged:
        return max(0, sum(1 for _ in csv.reader(staged)) - 1)


def _load_stage_csv(path: str):
    from views.restore_import import import_csv_to_database

    schema = f"({', '.join(INSERT_COLUMNS)})"
    return import_csv_to_database(
        csv_file_path=path,
        table_name=TABLE,
        schema=schema,
        timestamp_col='date',
        partition_by='MONTH',
        delimiter=',',
        force_header=True,
        atomic=True,
    )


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
                    response = requests.get(
                        INDEX_ANALYSIS_URL, params=params, headers=INDEX_ANALYSIS_HEADERS,
                        verify=False,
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
    total_rows = 0
    failures: List[str] = []
    try:
        for idx, symbol in enumerate(SYMBOLS):
            if _state['stopping']:
                break
            with _lock:
                _state['current'] = symbol
                _state['message'] = f'准备下载 {symbol}'
            try:
                for chunk_start, chunk_end in _year_ranges(start, end):
                    if _state['stopping']:
                        break
                    stage_path = _stage_csv_path(symbol, chunk_start, chunk_end)
                    if os.path.exists(stage_path):
                        staged_rows = _count_stage_rows(stage_path)
                        with _lock:
                            _state['message'] = (
                                f'装载本地 CSV {symbol}（{chunk_start.year} 年，{staged_rows} 行）'
                            )
                    else:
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
                        staged_rows = _write_stage_csv(stage_path, records)
                        logger.info(
                            "[申万akshare] %s %s 年下载 %d 行到 %s",
                            symbol, chunk_start.year, staged_rows, stage_path,
                        )

                    if staged_rows:
                        with _lock:
                            _state['message'] = (
                                f'装载 ClickHouse {symbol}（{chunk_start.year} 年，{staged_rows} 行）'
                            )
                        success, message, _ = _load_stage_csv(stage_path)
                        if not success:
                            raise RuntimeError(f'{chunk_start.year} 年 CSV 装载失败: {message}')
                    total_rows += staged_rows
                    with _lock:
                        _state['rows'] = total_rows
                logger.info("[申万akshare] %s 年度数据处理完成", symbol)
            except Exception as exc:
                failures.append(symbol)
                logger.error("[申万akshare] %s 下载/装载失败: %s", symbol, exc)
            with _lock:
                _state['done'] = idx + 1
                _state['rows'] = total_rows
                _state['failed'] = list(failures)
            time.sleep(SYMBOL_DELAY_SECONDS)
    finally:
        with _lock:
            _state.update({
                'running': False,
                'stopping': False,
                'current': '',
                'failed': list(failures),
                'message': f'完成：写入 {total_rows} 行'
                           + (f'，失败 {len(failures)} 个层级' if failures else ''),
                'ended_at': datetime.now().isoformat(),
            })


def _resolve_range(start: Optional[date], end: Optional[date]) -> tuple:
    """确定抓取区间：显式给定则用之；否则增量（表内 max(date)+1 ~ 今天）。"""
    if end is None:
        end = date.today()
    if start is None:
        conn = get_conn()
        try:
            last = _max_stored_date(conn)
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
    """调度器任务入口：同步跑完一次增量更新，异常不外抛；失败或零写入会告警。"""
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
        suffix = f", failed={failed}" if failed else ""
        return f"done: {start} ~ {end}, rows={rows}{suffix}"
    except Exception as exc:
        logger.exception("[申万akshare] 定时任务异常")
        with _lock:
            _state.update({'running': False, 'message': f'失败: {exc}'})
        _alert_failure(start, end, 0, [str(exc)])
        return f"failed: {exc}"
