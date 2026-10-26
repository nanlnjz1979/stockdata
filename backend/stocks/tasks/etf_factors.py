"""ETF 复权因子采集。

## 为什么要单独一张表

``etf_daily`` 存的是不复权价（2026-10-24 起主源为新浪）。ETF 分红除权后，直接用
原始价做长周期回测会失真；而 Manifest 又声明了 none/qfq/hfq 三种复权方式。这里
把东财的
``fund_etf_hist_em(adjust="qfq"/"hfq")`` 换算成因子落库，供
``etf_daily_qfq_v`` / ``etf_daily_hfq_v`` 做 ASOF JOIN：

- ``qfq = 不复权收盘 / 前复权收盘``（视图里做除法）；
- ``hfq = 后复权收盘 / 不复权收盘``（视图里做乘法）。

前复权因子会随新的分红除权整体变化，所以每次刷新整段重写；后复权因子历史不变，
重写只是幂等覆盖。ETF 分红不频繁，默认每周六刷新一次，因子表为空时工作日也补。

## 落盘与装载（2026-10-23 起）

因子按 ``code`` 整份写 ``data/etf_factors/<code>.csv``（4 列，快照型单目录），
装载复用股票复权因子的模式：main 与 append 指向同一目录，合并阶段自动跳过，
直接打包 all.csv 走 ClickHouse HTTP 导入。此前是直写 ClickHouse，本地没有
可恢复的数据文件。
"""

import csv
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
FETCH_WORKERS = 4
# 因子落后行情超过这个天数就视为需要补跑
STALE_DAYS = 10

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
    """抓一只 ETF 的复权收盘价；失败重试 3 次，仍失败返回空。"""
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
                return {}
            out = {}
            for _, record in frame.iterrows():
                day = to_date(record.get('日期'))
                close = _num(record.get('收盘'))
                if day and close and close > 0:
                    out[day] = close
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
        if parsed and value is not None:
            out[parsed] = value
    return out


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

    快照型：每次刷新都整份覆盖（qfq 因子会随分红除权整体变化，没有增量可言）。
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

    每只 ETF 要抓 qfq/hfq 两份复权价，按 FETCH_WORKERS 并发；每线程独立借还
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
            qfq = _fetch_adjusted(code, 'qfq', start, end)
            hfq = _fetch_adjusted(code, 'hfq', start, end)
            rows = compute_factor_rows(raw, qfq, hfq)
            if not rows:
                logger.warning('[ETF因子] %s 没有可用的复权价，跳过', code)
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
    _trigger_factors_load(total_rows)

    _update(running=False, phase='done', ended_at=datetime.now().isoformat(timespec='seconds'),
            message=f'完成：{len(code_list)} 只，写入 {total_rows} 行，失败 {len(failures)} 只')
    return {
        'started': True,
        'codes': len(code_list),
        'rows': total_rows,
        'failed': len(failures),
        'failed_codes': failures[:50],
    }


def _trigger_factors_load(total_rows: int) -> None:
    """刷新完成后把因子 CSV 送进装载链路（失败只记日志，不让刷新白跑）。"""
    if not total_rows:
        return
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
    except PipelineBusy:
        logger.warning('[ETF因子] 已有装载任务在执行，本次未自动装载（CSV 已保留）')
    except Exception:
        logger.exception('[ETF因子] 自动装载失败（CSV 已保留）')


def _factors_missing() -> bool:
    """因子表为空或明显落后于 etf_daily 时返回 True。"""
    try:
        conn = get_conn()
        try:
            rows = conn.execute(
                "SELECT (SELECT count() FROM default.etf_fq_factor), "
                "(SELECT max(date) FROM default.etf_daily), "
                "(SELECT max(date) FROM default.etf_fq_factor)"
            )
        finally:
            put_conn(conn)
        if not rows or not rows[0]:
            return True
        count, etf_last, factor_last = rows[0]
        if not count:
            return True
        if etf_last and factor_last:
            etf_day = to_date(etf_last)
            factor_day = to_date(factor_last)
            if etf_day and factor_day and (etf_day - factor_day).days > STALE_DAYS:
                return True
        return False
    except Exception as exc:
        logger.warning('[ETF因子] 检查因子时效失败: %s', exc)
        return False


def etf_factor_sync_job():
    """调度入口：周六刷新；因子缺失/过期时工作日也补。"""
    if datetime.now().weekday() != 5 and not _factors_missing():
        return 'skipped: 非周六且因子未过期'
    try:
        result = refresh_factors()
    except Exception as exc:
        logger.exception('[ETF因子] 定时刷新失败')
        return f'failed: {exc}'
    if result.get('failed'):
        return f'failed: {result["failed"]}/{result["codes"]} 只失败'
    return f'done: {result["codes"]} 只，{result["rows"]} 行'
