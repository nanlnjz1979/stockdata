"""ETF 复权因子采集。

## 为什么要单独一张表

``etf_daily`` 存的是不复权价（2026-10-24 起主源为新浪）。ETF 分红除权后，直接用
原始价做长周期回测会失真；而 Manifest 又声明了 none/qfq/hfq 三种复权方式。这里
优先用新浪 ``qfq.js`` / ``hfq.js`` 的 ``s/u`` 事件计算因子；新浪请求失败时才回退
东财 ``fund_etf_hist_em(adjust="qfq"/"hfq")``。因子供
``etf_daily_qfq_v`` / ``etf_daily_hfq_v`` 做 ASOF JOIN：

- ``qfq = 不复权收盘 / 前复权收盘``（视图里做除法）；
- ``hfq = 后复权收盘 / 不复权收盘``（视图里做乘法）。

已有日期保留库内可信值，只用新浪事件补齐缺失日期，并以最近已有因子为锚点缩放，
避免不同上游的历史归一化口径在拼接处产生跳变。ETF 分红不频繁，默认每周六刷新
一次，因子表为空时工作日也补。

## 落盘与装载（2026-10-23 起）

因子按 ``code`` 整份写 ``data/etf_factors/<code>.csv``（4 列，快照型单目录），
装载复用股票复权因子的模式：main 与 append 指向同一目录，合并阶段自动跳过，
直接打包 all.csv 走 ClickHouse HTTP 导入。此前是直写 ClickHouse，本地没有
可恢复的数据文件。
"""

import bisect
import csv
import json
import logging
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from typing import Dict, List, Optional

from django.conf import settings

from db.db_pool import get_conn, put_conn

from stocks.dates import to_date
from stocks.utils.sql import chunk_rows_by_month

logger = logging.getLogger(__name__)

TABLE = 'etf_fq_factor'
# 快照型单目录：因子按 code 整份覆盖写，装载时 main=append、合并阶段自动跳过
# （与股票复权因子 data/adjust_factors 同款）
FACTORS_DIR = 'data/etf_factors'
# CSV 列序，必须与 db/sql/etf_fq_factor.sql 及 restore_rows 的 schema 一致
FACTOR_COLUMNS = ('code', 'date', 'qfq', 'hfq')
DEFAULT_START = date(2015, 1, 1)
FETCH_WORKERS = 8
SINA_EVENT_URL = 'https://finance.sina.com.cn/realstock/company/{symbol}/{adjust}.js'
SINA_ATTEMPTS = 3
SINA_RETRY_DELAYS_SECONDS = (0.3, 0.8)
SINA_TIMEOUT_SECONDS = 15
# 连续多只都拿不到新浪事件时停止继续打新浪；随后由东财兜底。
FAILURE_BREAKER_THRESHOLD = 8

_lock = threading.Lock()
_state = {
    'running': False,
    'phase': 'idle',      # idle / running / done / failed
    'done': 0,
    'total': 0,
    'rows': 0,
    'failed': 0,
    'message': '',
    'started_at': None,
    'ended_at': None,
}

_circuit_lock = threading.Lock()
_fetch_circuit = {
    'consecutive_failures': 0,
    'open': False,
}


def get_progress() -> dict:
    with _lock:
        return dict(_state)


def _update(**fields) -> None:
    with _lock:
        _state.update(fields)


def is_running() -> bool:
    with _lock:
        return bool(_state['running'])


def _num(value) -> Optional[float]:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number or number in (float('inf'), float('-inf')):
        return None
    return number


def _reset_fetch_circuit() -> None:
    with _circuit_lock:
        _fetch_circuit['consecutive_failures'] = 0
        _fetch_circuit['open'] = False


def _fetch_circuit_open() -> bool:
    with _circuit_lock:
        return bool(_fetch_circuit['open'])


def _record_fetch_result(success: bool) -> None:
    """记录一只 ETF 的上游抓取结果；连续失败达到阈值后熔断。"""
    with _circuit_lock:
        if success:
            _fetch_circuit['consecutive_failures'] = 0
            _fetch_circuit['open'] = False
            return
        _fetch_circuit['consecutive_failures'] += 1
        if _fetch_circuit['consecutive_failures'] >= FAILURE_BREAKER_THRESHOLD:
            if not _fetch_circuit['open']:
                logger.error(
                    '[ETF因子] 上游连续失败 %d 只，暂停后续抓取',
                    _fetch_circuit['consecutive_failures'],
                )
            _fetch_circuit['open'] = True


def _sina_symbol(code: str) -> Optional[str]:
    code = str(code or '').strip()
    if len(code) != 6 or not code.isdigit():
        return None
    return ('sh' if code.startswith('5') else 'sz') + code


def _parse_sina_events(text: str) -> List[dict]:
    """解析新浪 ``qfq.js`` / ``hfq.js``，忽略文件尾部签名注释。"""
    if not text:
        raise ValueError('新浪复权事件为空')
    start = text.find('{')
    if start < 0:
        raise ValueError('新浪复权事件格式错误：缺少 JSON')
    try:
        payload, _ = json.JSONDecoder().raw_decode(text[start:])
    except (TypeError, ValueError) as exc:
        raise ValueError('新浪复权事件 JSON 解析失败') from exc
    data = payload.get('data') if isinstance(payload, dict) else None
    if not isinstance(data, list):
        raise ValueError('新浪复权事件格式错误：data 不是列表')

    by_date = {}
    for item in data:
        if not isinstance(item, dict):
            continue
        try:
            day = date.fromisoformat(str(item.get('d') or ''))
        except ValueError:
            continue
        scale = _num(item.get('s'))
        offset = _num(item.get('u'))
        flag = _num(item.get('f'))
        if scale is None or scale <= 0 or offset is None or offset < 0:
            continue
        if flag is not None and flag != 1:
            continue
        by_date[day] = {'date': day, 's': scale, 'u': offset}
    return [by_date[day] for day in sorted(by_date)]


def _filter_sina_events(events: List[dict]) -> List[dict]:
    """过滤无操作事件和登记日伪事件，保留真实分红、份额折算与报价单位变化。"""
    ordered = sorted(events, key=lambda event: event['date'])
    filtered = []
    for index, event in enumerate(ordered):
        day = event['date']
        scale = event['s']
        offset = event['u']
        # 1900-01-01 是新浪的初始哨兵，用来定义上市初期的 s/u，不能删除。
        if day == date(1900, 1, 1):
            filtered.append(event)
            continue
        # s=1/u=0 不改变复权价；把它当事件会把普通交易日涨跌误算成除权。
        if abs(scale - 1.0) <= 1e-12 and abs(offset) <= 1e-12:
            continue
        next_event = ordered[index + 1] if index + 1 < len(ordered) else None
        if (abs(offset) <= 1e-12 and next_event is not None
                and (next_event['date'] - day).days <= 7
                and abs(next_event['s'] - scale) <= 1e-12
                and next_event['u'] > 0):
            # 例如 510500 在 2022-08-26 的零偏移登记日事件。
            continue
        filtered.append(event)
    return filtered


def _fetch_sina_events(code: str, adjust: str) -> Optional[List[dict]]:
    """抓新浪复权事件；失败返回 None，成功返回已过滤的事件列表。"""
    if _fetch_circuit_open():
        return None
    symbol = _sina_symbol(code)
    if not symbol or adjust not in ('qfq', 'hfq'):
        return None

    import time

    import requests

    url = SINA_EVENT_URL.format(symbol=symbol, adjust=adjust)
    last_error = None
    for attempt in range(SINA_ATTEMPTS):
        try:
            response = requests.get(
                url,
                timeout=SINA_TIMEOUT_SECONDS,
                headers={'User-Agent': 'Mozilla/5.0', 'Referer': 'https://finance.sina.com.cn/'},
            )
            response.raise_for_status()
            return _filter_sina_events(_parse_sina_events(response.text))
        except Exception as exc:
            last_error = exc
            logger.warning(
                '[ETF因子] 新浪 %s adjust=%s 第 %d 次失败: %s',
                code, adjust, attempt + 1, exc,
            )
            if attempt + 1 < SINA_ATTEMPTS:
                time.sleep(SINA_RETRY_DELAYS_SECONDS[min(attempt, len(SINA_RETRY_DELAYS_SECONDS) - 1)])
    logger.error('[ETF因子] 新浪 %s adjust=%s 抓取失败: %s', code, adjust, last_error)
    return None


def compute_factor_rows(raw: Dict[date, float],
                        qfq: Dict[date, float],
                        hfq: Dict[date, float]) -> List[tuple]:
    """按同一交易日对齐三份收盘价，返回 (date, qfq_factor, hfq_factor)。

    任一价格缺失或非正的行跳过：复权因子没有意义，硬算会把 0/负数带进视图。
    """
    rows = []
    for day, raw_close in raw.items():
        qfq_close = qfq.get(day)
        hfq_close = hfq.get(day)
        if not raw_close or raw_close <= 0:
            continue
        if not qfq_close or qfq_close <= 0 or not hfq_close or hfq_close <= 0:
            continue
        rows.append((day, raw_close / qfq_close, hfq_close / raw_close))
    return rows


def _fetch_adjusted(code: str, adjust: str, start: date, end: date) -> Dict[date, float]:
    """东财兜底：抓一只 ETF 的复权收盘价；空表也视为失败并重试。"""
    import time

    import akshare as ak

    for attempt in range(3):
        try:
            frame = ak.fund_etf_hist_em(
                symbol=code, period='daily',
                start_date=start.strftime('%Y%m%d'),
                end_date=end.strftime('%Y%m%d'),
                adjust=adjust,
            )
            if frame is None or getattr(frame, 'empty', True):
                raise RuntimeError('东财返回空表')
            out = {}
            for _, record in frame.iterrows():
                day = to_date(record.get('日期'))
                close = _num(record.get('收盘'))
                if day and close and close > 0:
                    out[day] = close
            if not out:
                raise RuntimeError('东财返回数据没有有效复权收盘价')
            return out
        except Exception as exc:
            logger.warning('[ETF因子] %s adjust=%s 第 %d 次失败: %s', code, adjust, attempt + 1, exc)
            time.sleep(0.5 * (attempt + 1))
    return {}


def _raw_closes(conn, code: str) -> Dict[date, float]:
    """从 etf_daily 读不复权收盘价（按 _version 取最新）。"""
    rows = conn.execute(
        f"SELECT date, argMax(close, _version) FROM default.etf_daily "
        f"WHERE code = %(code)s GROUP BY date",
        {'code': code},
    )
    out = {}
    for day, close in rows or []:
        parsed = to_date(day)
        value = _num(close)
        if parsed and value is not None and value > 0:
            out[parsed] = value
    return out


def _existing_factors(conn, code: str) -> Dict[date, tuple]:
    """读取一只 ETF 已有的可信因子，作为新浪事件续接锚点。"""
    rows = conn.execute(
        f"SELECT date, argMax(qfq, _version), argMax(hfq, _version) "
        f"FROM default.etf_fq_factor WHERE code = %(code)s GROUP BY date",
        {'code': code},
    )
    out = {}
    for day, qfq, hfq in rows or []:
        parsed = to_date(day)
        qfq_value = _num(qfq)
        hfq_value = _num(hfq)
        if (parsed and qfq_value is not None and qfq_value > 0
                and hfq_value is not None and hfq_value > 0):
            out[parsed] = (qfq_value, hfq_value)
    return out


def _sina_factor_series(raw: Dict[date, float], events: List[dict],
                        adjust: str) -> Dict[date, float]:
    """按新浪 s/u 事件生成每日复权因子候选值。"""
    if adjust not in ('qfq', 'hfq'):
        return {}
    ordered = sorted(events, key=lambda event: event['date'])
    event_dates = [event['date'] for event in ordered]
    factors = {}
    for day, close in raw.items():
        if close <= 0:
            continue
        index = bisect.bisect_right(event_dates, day) - 1
        if index < 0:
            factor = 1.0
        else:
            scale = ordered[index]['s']
            offset = ordered[index]['u']
            if adjust == 'qfq':
                if close <= offset:
                    continue
                factor = close * scale / (close - offset)
            else:
                factor = scale * (1.0 + offset / close)
        value = _num(factor)
        if value is not None and value > 0:
            factors[day] = value
    return factors


def build_factor_rows(raw: Dict[date, float],
                      existing: Dict[date, tuple],
                      qfq_events: List[dict],
                      hfq_events: List[dict]) -> List[tuple]:
    """保留已有因子，并用新浪 s/u 公式补齐缺失日期。"""
    if not raw:
        return []
    qfq_factors = _sina_factor_series(raw, qfq_events, 'qfq')
    hfq_factors = _sina_factor_series(raw, hfq_events, 'hfq')

    anchors = []
    for day in sorted(existing):
        if day not in raw or day not in qfq_factors or day not in hfq_factors:
            continue
        qfq_value, hfq_value = existing[day]
        anchors.append((
            day,
            qfq_value / qfq_factors[day],
            hfq_value / hfq_factors[day],
        ))
    anchor_dates = [anchor[0] for anchor in anchors]
    scales_by_date = {day: (qfq_scale, hfq_scale)
                      for day, qfq_scale, hfq_scale in anchors}

    rows = []
    for day in sorted(raw):
        values = existing.get(day)
        if values:
            qfq_value, hfq_value = values
        else:
            qfq_value = qfq_factors.get(day)
            hfq_value = hfq_factors.get(day)
            if qfq_value is None or hfq_value is None:
                continue
            if anchor_dates:
                index = bisect.bisect_right(anchor_dates, day) - 1
                anchor = anchor_dates[index] if index >= 0 else anchor_dates[0]
                qfq_scale, hfq_scale = scales_by_date[anchor]
                qfq_value *= qfq_scale
                hfq_value *= hfq_scale
        if qfq_value <= 0 or hfq_value <= 0:
            continue
        rows.append((day, qfq_value, hfq_value))
    return rows


# 同一只 ETF 的因子 CSV 由一个线程写；加锁是防「定时刷新 + 手动触发」同时写同一只
_CSV_LOCK = threading.Lock()


def _factors_csv_path(code: str) -> str:
    base = getattr(settings, 'BASE_DIR', None) or os.getcwd()
    directory = os.path.join(base, *FACTORS_DIR.split('/'))
    os.makedirs(directory, exist_ok=True)
    return os.path.join(directory, f'{code}.csv')


def ensure_factors_dir() -> None:
    """确保快照目录存在，装载链路要求它能解析到。"""
    base = getattr(settings, 'BASE_DIR', None) or os.getcwd()
    os.makedirs(os.path.join(base, *FACTORS_DIR.split('/')), exist_ok=True)


def write_factors_csv(code: str, rows: List[tuple]) -> int:
    """把一只 ETF 的因子行整份写入快照 CSV，返回写入行数。

    快照型：每次刷新都整份覆盖，确保恢复/重装时拿到当前完整因子序列。
    临时文件 + 原子替换，装载线程读到半份数据。
    """
    if not rows:
        return 0
    path = _factors_csv_path(code)
    with _CSV_LOCK:
        tmp_path = f'{path}.tmp'
        with open(tmp_path, 'w', encoding='utf-8', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(FACTOR_COLUMNS)
            for day, qfq, hfq in sorted(rows, key=lambda row: row[0]):
                writer.writerow((code, day.isoformat(), qfq, hfq))
        os.replace(tmp_path, path)
    return len(rows)


def _insert_rows(conn, code: str, rows: List[tuple]) -> int:
    """直写 etf_fq_factor（应急/测试用，正常链路已改为 CSV 装载）。

    按月份切块：表按 toYYYYMM(date) 分区，跨 100 个以上分区的单块 INSERT 会被
    拒绝（Code 252）。原先按行数分批（INSERT_BATCH）不解决问题——十年数据即使
    只有 2000 行，也横跨 120 个分区。
    """
    if not rows:
        return 0
    values = [(code, day, qfq, hfq) for day, qfq, hfq in rows]
    sql = f"INSERT INTO {TABLE} (code, date, qfq, hfq) VALUES"
    for chunk in chunk_rows_by_month(values, date_index=1):
        conn.execute(sql, chunk)
    return len(values)


def _etf_codes(conn) -> List[str]:
    rows = conn.execute("SELECT DISTINCT code FROM default.etf_daily ORDER BY code")
    return [str(row[0]) for row in rows or []]


def refresh_factors(codes: Optional[List[str]] = None,
                    start: Optional[date] = None,
                    end: Optional[date] = None) -> dict:
    """刷新复权因子，返回 {codes, rows, failed}。

    新浪 qfq/hfq 事件是主源，东财复权价仅在新浪请求失败时兜底；每线程独立借还
    ClickHouse 连接（Client 非线程安全）。
    """
    if is_running():
        return {'started': False, 'already_running': True, 'message': '已有刷新在进行中'}

    end = end or date.today()
    start = start or DEFAULT_START

    conn = get_conn()
    try:
        code_list = [str(c) for c in (codes or _etf_codes(conn))]
    finally:
        put_conn(conn)

    if not code_list:
        raise RuntimeError('没有可刷新因子的 ETF（etf_daily 为空）')

    _update(running=True, phase='running', done=0, total=len(code_list),
            rows=0, failed=0, message='开始刷新复权因子',
            started_at=datetime.now().isoformat(timespec='seconds'), ended_at=None)
    _reset_fetch_circuit()

    failures = []
    total_rows = 0

    def work(code: str) -> int:
        conn = None
        try:
            conn = get_conn()
            raw = _raw_closes(conn, code)
            if not raw:
                logger.warning('[ETF因子] %s 在 etf_daily 中没有数据，跳过', code)
                return 0
            qfq_events = _fetch_sina_events(code, 'qfq')
            hfq_events = _fetch_sina_events(code, 'hfq')
            sina_ok = qfq_events is not None and hfq_events is not None
            _record_fetch_result(sina_ok)
            if sina_ok:
                existing = _existing_factors(conn, code)
                rows = build_factor_rows(raw, existing, qfq_events, hfq_events)
            else:
                logger.info('[ETF因子] %s 新浪复权事件不可用，回退东财', code)
                qfq = _fetch_adjusted(code, 'qfq', start, end)
                hfq = _fetch_adjusted(code, 'hfq', start, end)
                rows = compute_factor_rows(raw, qfq, hfq)
            if not rows:
                failures.append(code)
                logger.error('[ETF因子] %s 没有可用的复权因子', code)
                return 0
            # 数据落 CSV 快照，装载由收尾统一触发；连接只用来读 etf_daily
            return write_factors_csv(code, rows)
        except Exception as exc:
            failures.append(code)
            logger.error('[ETF因子] %s 刷新失败: %s', code, exc)
            return 0
        finally:
            if conn is not None:
                try:
                    put_conn(conn)
                except Exception:
                    logger.warning('[ETF因子] 归还连接失败 code=%s', code, exc_info=True)
            with _lock:
                _state['done'] += 1

    try:
        with ThreadPoolExecutor(max_workers=FETCH_WORKERS) as executor:
            futures = [executor.submit(work, code) for code in code_list]
            for future in futures:
                total_rows += future.result() or 0
                with _lock:
                    _state['rows'] = total_rows
                    _state['failed'] = len(failures)
                    _state['message'] = f'已刷新 {_state["done"]}/{len(code_list)} 只'
    except Exception as exc:
        _update(running=False, phase='failed',
                ended_at=datetime.now().isoformat(timespec='seconds'),
                message=f'刷新失败: {exc}')
        raise

    # CSV 已写完，接上装载链路；失败不影响「刷新」本身的结果——CSV 留着可重装
    load_job = _trigger_factors_load(total_rows) if total_rows else {
        'status': 'not_requested',
    }
    load_status = str(load_job.get('status') or 'unknown')
    load_error = load_job.get('error') or load_job.get('error_message') or ''
    loaded = load_status == 'completed'

    _update(running=False, phase='done', ended_at=datetime.now().isoformat(timespec='seconds'),
            message=(f'完成：{len(code_list)} 只，写入 {total_rows} 行，失败 {len(failures)} 只；'
                     f'装载 {load_status}'))
    return {
        'started': True,
        'codes': len(code_list),
        'rows': total_rows,
        'failed': len(failures),
        'failed_codes': failures[:50],
        'load_job_id': load_job.get('job_id'),
        'load_status': load_status,
        'load_error': load_error,
        'loaded': loaded,
    }


def _trigger_factors_load(total_rows: int) -> dict:
    """刷新完成后把因子 CSV 送进装载链路，并返回可诊断的装载结果。"""
    if not total_rows:
        return {'status': 'not_requested'}
    try:
        from views.restore_backup import run_load_pipeline_sync, PipelineBusy

        ensure_factors_dir()
        job = run_load_pipeline_sync(FACTORS_DIR, FACTORS_DIR, TABLE)
        if job.get('status') == 'completed':
            logger.info('[ETF因子] 装载完成 job=%s', job.get('job_id'))
        else:
            logger.error(
                '[ETF因子] 装载未完成 status=%s error=%s（CSV 已保留，可稍后重新装载）',
                job.get('status'), job.get('error'),
            )
        return job
    except PipelineBusy:
        logger.warning('[ETF因子] 已有装载任务在执行，本次未自动装载（CSV 已保留）')
        return {'status': 'busy', 'error': '已有装载任务在执行'}
    except Exception as exc:
        logger.exception('[ETF因子] 自动装载失败（CSV 已保留）')
        return {'status': 'failed', 'error': str(exc) or '自动装载失败'}


# 因子落后行情超过这个日历天数就补刷。
# 默认周更：周六刷新时最后一个交易日是周五，到下周五正好 7 天，不能触发；
# 只有漏掉一个周六，周一 etf_daily 更新后差距才会越过 7 天。
STALE_GAP_DAYS = 7


def _missing_factor_codes(conn) -> List[str]:
    """返回有行情但因子表中一行也没有的 ETF 代码。

    只比较全表最大日期会漏掉新上市 ETF：其他代码的因子仍是最新，但新代码
    完全不在因子表中。这里按代码做反连接，直接找出这类缺口。

    反连接**只按代码**，不能带日期条件：etf_fq_factor 存的是因子变化点
    （实测 2016-11-04 起 2425 个日期），不是每日一行。按 ``r.date = f.date``
    匹配会让绝大多数正常 ETF 也被判成缺因子（实测 1717/1717 只全中），
    工作日就会触发全量因子重抓，真正的缺口反而被淹没。
    """
    rows = conn.execute(
        "SELECT DISTINCT r.code "
        "FROM default.etf_daily AS r FINAL "
        "LEFT ANTI JOIN default.etf_fq_factor AS f FINAL "
        "ON r.code = f.code "
        "ORDER BY r.code"
    )
    return [str(row[0]) for row in rows or [] if row and row[0]]


def _lagging_factor_codes(conn) -> List[str]:
    """返回因子覆盖明显落后于行情的 ETF 代码。

    按代码比较各自的 ``max(etf_daily.date)`` 与 ``max(etf_fq_factor.date)``：
    全表 ``max(factor.date)`` 会被单只新 ETF 的补刷拉新，掩盖其余上千只已经
    停在几周前的情况（2026-11-20 实测 1738 只里 809 只因子停在 11-11）。
    ETF 因子是逐日行，这个差值才是真正的覆盖缺口。
    """
    rows = conn.execute(
        "SELECT r.code FROM ("
        "  SELECT code, max(date) AS raw_last FROM default.etf_daily AS r FINAL"
        "  GROUP BY code"
        ") AS r INNER JOIN ("
        "  SELECT code, max(date) AS factor_last FROM default.etf_fq_factor AS f FINAL"
        "  GROUP BY code"
        ") AS f ON r.code = f.code "
        "WHERE dateDiff('day', f.factor_last, r.raw_last) > %(gap)s",
        {'gap': STALE_GAP_DAYS},
    )
    return [str(row[0]) for row in rows or [] if row and row[0]]


def _factor_health() -> tuple[bool, List[str]]:
    """返回 (是否需要刷新, 需要定向刷新的代码)。

    - 因子表为空：``(True, [])``，全量刷新；
    - 有整只 ETF 完全没有因子，或因子覆盖落后行情超过 ``STALE_GAP_DAYS``：
      只补这些代码，避免每个工作日都全量重抓 1700 余只；
    - 其余 ``(False, [])``。

    检查失败会向上抛出，让调度结果明确失败，而不是把未知状态当成健康。
    """
    conn = get_conn()
    try:
        missing_codes = _missing_factor_codes(conn)
        lagging_codes = _lagging_factor_codes(conn)
        rows = conn.execute(
            "SELECT (SELECT count() FROM default.etf_fq_factor), "
            "(SELECT max(date) FROM default.etf_daily), "
            "(SELECT max(date) FROM default.etf_fq_factor)"
        )
    finally:
        put_conn(conn)
    if not rows or not rows[0]:
        return True, []
    count = rows[0][0]
    if not count:
        return True, []
    codes = sorted(set(missing_codes) | set(lagging_codes))
    return bool(codes), codes


def _factors_missing() -> bool:
    """因子表为空、过期，或存在完全没有因子的 ETF 时返回 True。"""
    try:
        missing, _codes = _factor_health()
        return missing
    except Exception as exc:
        logger.warning('[ETF因子] 检查因子覆盖失败: %s', exc)
        return True


def etf_factor_sync_job():
    """调度入口：周六刷新；因子缺失/过期时工作日也补。"""
    try:
        if datetime.now().weekday() == 5:
            codes = None
        else:
            missing, codes = _factor_health()
            if not missing:
                return 'skipped: 非周六且因子覆盖完整'
        result = refresh_factors(codes=codes or None)
    except Exception as exc:
        logger.exception('[ETF因子] 定时刷新失败')
        return f'failed: {exc}'
    if result.get('failed'):
        return f'failed: {result["failed"]}/{result["codes"]} 只失败'
    load_status = result.get('load_status')
    if load_status not in (None, 'completed'):
        detail = result.get('load_error') or load_status
        return f'failed: 因子 CSV 已生成，但装载未完成（{detail}）'
    return f'done: {result["codes"]} 只，{result["rows"]} 行'
