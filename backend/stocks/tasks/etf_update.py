"""ETF 日线采集（主数据源：新浪 akshare；兜底：东财）。

为什么单独一条链路：
- ETF 不是 A 股个股，不能写进 `stock_daily`——涨跌家数、增量任务生成、数据巡检
  都按「A 股个股」口径统计，混入基金会把这些数字算错。
- 2026-10-23 起与股票日线统一为「先落 CSV 再批量导入」：逐只抓取写
  ``data/etf_daily_append/<code>.csv``，队列跑空后合并进 ``data/etf_daily``、
  打包 all.csv 再走 ClickHouse HTTP 导入。本地因此有一份可恢复的数据文件。
  此前是逐只直写 ClickHouse，本地没有 CSV，恢复页也导不回来。
- 2026-10-24 起主源从东财换成新浪（``fund_etf_hist_sina``）：东财历史行情
  接口经常对部分网络环境整体拒绝（TLS 通、HTTP 层被掐，一挂一整天），
  新浪极少出问题。东财（``fund_etf_hist_em``，支持区间参数）降为兜底。
  同时去掉 change（涨跌额）与 turnover（换手率）两列：新浪不提供，
  下游（QWe SDK、数据集、API）也不消费，常 0 列没有保留价值。

口径：
- 价格、成交额：新浪原始值（元）；
- 成交量：新浪已是「份」，与 stock_daily 的股数口径对齐；
- 振幅/涨跌幅：新浪不直接提供，按前收盘推算（百分数）；
- 存**不复权**价（ETF 实际成交价）。需要总收益序列时再另取 qfq/hfq。

调度入口 `etf_daily_job` 每日 18:30 跑一次（见 stocks/tasks/scheduler.py）。
手动触发有两条路：回填/补数用 `python manage.py backfill_etf [--start ...]`；
想让它走调度器（留下 TaskRun 记录、任务监控页可见）则把 ScheduledJob 的
`next_run` 改到当前时间，调度线程会在一个轮询周期内执行。
"""

import csv
import json
import logging
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from typing import Dict, List, Optional, Sequence, Tuple

from django.conf import settings

from db.db_pool import get_conn, put_conn

from .base import BaseTask

# 失败摘要工具把第三方长报错压成一行。顶层导入可能失败（依赖链里的
# pandas / sina_fetch_entry 缺失），与 incremental_update 用同一套兜底。
try:
    from global_config.data_fetch import format_fetch_error
except Exception:  # pragma: no cover - 仅在依赖缺失时触发
    def format_fetch_error(exc, max_length: int = 240):
        text = str(exc or "")
        return text[:max_length - 3] + "..." if len(text) > max_length else text

from stocks.dates import to_date
from stocks.utils import sql_in_list
from stocks.utils.sql import chunk_rows_by_month

logger = logging.getLogger(__name__)

INFO_TABLE = 'etf_info'
DAILY_TABLE = 'etf_daily'
# 与股票日线同一套落盘约定：完整目录 + 待装载目录，装载后待装载目录清空。
# 2026-10-23 之前 ETF 是逐只直写 ClickHouse，本地没有可恢复的数据文件。
ETF_DAILY_DIR = 'data/etf_daily'
ETF_DAILY_APPEND_DIR = 'data/etf_daily_append'
# 首次回填起点：ETF 大规模上市在 2015 年之后，再早的数据意义不大
DEFAULT_START = date(2015, 1, 1)
# 并发抓取数：东财历史行情接口按只查询，4 个并发在「千只 ETF」量级下约 1~2 分钟
MAX_WORKERS = 4
# 单只 ETF 抓取失败后的重试次数与等待（秒）
FETCH_ATTEMPTS = 3
RETRY_DELAYS_SECONDS = (1.0, 2.0)
# INSERT 列顺序，必须与 db/sql/etf_daily.sql 一致。
# 2026-10-24 起去掉 change（涨跌额）与 turnover（换手率）：主数据源改为新浪，
# 新浪不提供这两列，推算值/常 0 列没有保留价值；下游（QWe SDK、数据集、API）
# 都不消费它们。旧库要做 ALTER TABLE DROP COLUMN（见 shell/create_clickhouse_tables.sh）。
DAILY_COLUMNS = (
    'code', 'date', 'open', 'close', 'high', 'low',
    'volume', 'amount', 'amplitude', 'pct_change',
)

_lock = threading.Lock()
_running = False

# 最近一次采集的进度快照，供手动触发接口轮询展示。
# 只放进程内：任务和 Web 请求在同一个进程时才有意义（手动触发就是这种情况）；
# 定时任务跑在调度进程里时，Web 进程读到的是 idle，前端会退化成只显示状态串。
_progress = {
    'phase': 'idle',       # idle / running / done
    'done': 0,
    'total': 0,
    'updated': 0,
    'failed': 0,
    'started_at': None,
}


def is_running() -> bool:
    """本进程内是否有一次采集正在执行。

    注意这只是进程内标志：定时任务跑在调度进程里时，Web 进程看到的是 False。
    调用方据此判断「这条运行记录是不是本进程跑出来的」。
    """
    return _running


def get_progress() -> dict:
    """返回进度快照的副本（调用方不要直接改内部字典）。"""
    with _lock:
        return dict(_progress)


def _update_progress(**fields) -> None:
    """更新进度快照；在已持有 _lock 的地方不要调用（Lock 不可重入）。"""
    with _lock:
        _progress.update(fields)


def _num(value) -> Optional[float]:
    """转 float；None/非数/NaN/无穷返回 None（不把缺失当 0）。"""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number or number in (float('inf'), float('-inf')):
        return None
    return number


def _stored_float(value) -> float:
    """非空 Float64 列：缺失一律落 0.0。"""
    number = _num(value)
    return 0.0 if number is None else number


def _stored_int(value) -> int:
    """非空 Int64 列：缺失一律落 0。"""
    number = _num(value)
    return 0 if number is None else int(number)


def _infer_market(code: str) -> str:
    """按 ETF 代码前缀判断交易所：5 开头沪市（51/56/58），1 开头深市（15/16）。"""
    return 'SH' if str(code).startswith('5') else 'SZ'


def _valid_codes(codes: Sequence[str]) -> List[str]:
    """只保留 6 位数字代码，供 SQL 的 IN 列表使用（其余直接丢弃）。"""
    return [code for code in codes if re.fullmatch(r'\d{6}', str(code or ''))]


def _fetch_etf_list_em() -> List[dict]:
    """东财 ETF 列表（含规模字段）。"""
    import akshare as ak

    frame = ak.fund_etf_spot_em()
    if frame is None or getattr(frame, 'empty', True):
        return []

    rows = []
    for _, record in frame.iterrows():
        code = str(record.get('代码') or '').strip()
        if not re.fullmatch(r'\d{6}', code):
            continue
        rows.append({
            'code': code,
            'name': str(record.get('名称') or '').strip(),
            'market': _infer_market(code),
            'price': _stored_float(record.get('最新价')),
            'amount': _stored_float(record.get('成交额')),
            'total_mv': _stored_float(record.get('总市值')),
            'float_mv': _stored_float(record.get('流通市值')),
            'data_date': to_date(record.get('数据日期')) or date.today(),
        })
    return rows


def _fetch_etf_list_sina() -> List[dict]:
    """新浪 ETF 列表（兜底）：只有代码/名称/价格/成交额，规模字段落 0。"""
    import akshare as ak

    frame = ak.fund_etf_category_sina(symbol='ETF基金')
    if frame is None or getattr(frame, 'empty', True):
        return []

    rows = []
    for _, record in frame.iterrows():
        raw = str(record.get('代码') or '').strip().lower()
        # 新浪返回带交易所前缀（sz159998 / sh510300），去掉后与东财口径一致
        code = raw[2:] if raw[:2] in ('sh', 'sz') else raw
        if not re.fullmatch(r'\d{6}', code):
            continue
        rows.append({
            'code': code,
            'name': str(record.get('名称') or '').strip(),
            'market': _infer_market(code),
            'price': _stored_float(record.get('最新价')),
            'amount': _stored_float(record.get('成交额')),
            'total_mv': 0.0,
            'float_mv': 0.0,
            'data_date': date.today(),
        })
    return rows


# 新浪 ETF 列表接口（Market_Center.getHQNodeDataSimple, node=etf_hq_fund）
# 只返回 927~938 只，且整个 158xxx（深市港股通类 ETF）系列缺失。实测
# 2026-11-18 东财行情列表接口被掐断后，代码退回新浪，任务生成只拿到 927 只，
# 覆盖到的 ETF 从 1720 只掉到 908 只，2026-11-18 当天数据只采了一半。
# 新浪自己给的总数（getHQNodeStockCount）也证实只有 938，不是分页参数问题。
#
# 因此新浪列表**不能**当作全量池：它的缺失是系统性的（按系列整片缺失），
# 不是偶发抖动。下面用东财 datacenter 的 ETF 全量清单做兜底源，并用
# 「数量低于本地已知池的一定比例就判为不可信」拦住这类静默截断。
EM_LIST_URL = 'https://88.push2.eastmoney.com/api/qt/clist/get'
EM_LIST_FIELDS = 'f12,f14,f2,f6,f20,f21,f124'
EM_DATACENTER_LIST_URL = 'https://datacenter-web.eastmoney.com/api/data/v1/get'
EM_DATACENTER_LIST_REPORT = 'RPT_FUND_ETFLIST'
EM_DATACENTER_LIST_PAGE_SIZE = 500

# 列表可信度下限：远端列表数量低于本地已知池的这个比例时，判定为被截断，
# 不采信、不入队。0.9 留出正常的新上市/退市波动余量；截断幅度通常在 40% 以上。
LIST_TRUST_RATIO = 0.9
# 远端列表完全没有本地池可比时的绝对下限（只跑首次、etf_info 为空）。
LIST_MIN_ABSOLUTE = 100


def _fetch_etf_list_em_dc() -> List[dict]:
    """东财 datacenter 的 ETF 全量清单（覆盖 158xxx 等新浪缺失的系列）。

    与 ``_fetch_etf_list_em``（行情快照）不同，这个接口是「清单」而非「行情」，
    不带成交额/市值，但能拿到完整的 1700+ 只 ETF 代码与名称，用来兜住新浪列表
    的系统性缺失。2026-11-18 实测：datacenter 1720 只，新浪 927 只，
    本地 etf_info 1738 只（datacenter 是其真子集）。
    """
    import requests

    rows: List[dict] = []
    page = 1
    seen = set()
    while True:
        params = {
            'reportName': EM_DATACENTER_LIST_REPORT,
            'columns': 'SECURITY_CODE,SECURITY_NAME_ABBR',
            'pageNumber': page,
            'pageSize': EM_DATACENTER_LIST_PAGE_SIZE,
            'sortColumns': '',
            'sortTypes': '',
            'source': 'WEB',
            'client': 'WEB',
        }
        response = requests.get(
            EM_DATACENTER_LIST_URL,
            params=params,
            timeout=25,
            headers={'User-Agent': 'Mozilla/5.0', 'Referer': 'https://data.eastmoney.com/'},
        )
        response.raise_for_status()
        payload = response.json() or {}
        result = payload.get('result') or {}
        data = result.get('data') or []
        for item in data:
            code = str(item.get('SECURITY_CODE') or '').strip()
            if not re.fullmatch(r'\d{6}', code) or code in seen:
                continue
            seen.add(code)
            rows.append({
                'code': code,
                'name': str(item.get('SECURITY_NAME_ABBR') or '').strip(),
                'market': _infer_market(code),
                'price': 0.0,
                'amount': 0.0,
                'total_mv': 0.0,
                'float_mv': 0.0,
                'data_date': date.today(),
            })
        pages = int(result.get('pages') or 0)
        if page >= pages:
            break
        page += 1
    return rows


def _merge_list_rows(*row_groups: Sequence[dict]) -> List[dict]:
    """合并多个列表源：按 code 去重，先出现的源优先（价格等字段更完整）。"""
    merged: Dict[str, dict] = {}
    for rows in row_groups:
        for row in rows or []:
            code = str(row.get('code') or '').strip()
            if not re.fullmatch(r'\d{6}', code) or code in merged:
                continue
            merged[code] = row
    return list(merged.values())


def fetch_etf_list(known_codes: Optional[Sequence[str]] = None) -> List[dict]:
    """抓 ETF 列表，返回待写 etf_info 的字典列表。

    三个源按「完整度」叠加，任一源失败都不影响其它源：
    1. 东财行情列表（``_fetch_etf_list_em``）：带价格/成交额/规模；
    2. 东财 datacenter 全量清单（``_fetch_etf_list_em_dc``）：覆盖 158xxx 等
       新浪缺失的系列，只带代码与名称；
    3. 新浪列表（``_fetch_etf_list_sina``）：最后的兜底。

    **不能**只信单一远端列表：2026-11-18 东财行情列表被掐断、新浪列表只给
    927 只（缺整个 158xxx 系列），代码照单全收地入队，当天 1720 只 ETF
    只采到 908 只。现在把各源并集当作候选池，再用本地已知池（etf_info）做
    数量校验：远端结果明显短于本地池就判为不可信，此时退回本地池，
    不让「被截断的列表」变成「少采一半数据」。

    所有远端源都失败（或都返回空列表）才向上抛异常，由调用方决定是否用
    etf_info 已有代码兜底。空列表不能当成功：否则任务显示完成，但一只 ETF
    都没更新。
    """
    errors: List[str] = []
    groups: List[List[dict]] = []

    try:
        em_rows = _fetch_etf_list_em()
        if em_rows:
            groups.append(em_rows)
        else:
            errors.append('东财行情列表返回空')
    except Exception as exc:
        errors.append(f'东财行情列表失败: {exc}')

    try:
        dc_rows = _fetch_etf_list_em_dc()
        if dc_rows:
            groups.append(dc_rows)
        else:
            errors.append('东财 datacenter 清单返回空')
    except Exception as exc:
        errors.append(f'东财 datacenter 清单失败: {exc}')

    try:
        sina_rows = _fetch_etf_list_sina()
        if sina_rows:
            groups.append(sina_rows)
        else:
            errors.append('新浪列表返回空')
    except Exception as exc:
        errors.append(f'新浪列表失败: {exc}')

    if not groups:
        raise RuntimeError('ETF 列表为空：' + '；'.join(errors))

    merged = _merge_list_rows(*groups)
    expected = len({str(c) for c in (known_codes or []) if re.fullmatch(r'\d{6}', str(c or ''))})
    if expected and len(merged) < expected * LIST_TRUST_RATIO:
        # 远端列表明显短于本地已知池：判定被截断，直接用本地池兜底，
        # 不让缺口一路带到「今天只采了一半」。
        logger.warning(
            "[ETF] 远端列表数量 %d 明显少于本地已知池 %d（<%.0f%%），判定被截断，"
            "改用本地 etf_info 池: %s",
            len(merged), expected, LIST_TRUST_RATIO * 100, '；'.join(errors),
        )
        if expected >= LIST_MIN_ABSOLUTE:
            return _list_rows_from_codes(known_codes)
    elif expected:
        logger.info("[ETF] 列表合并完成，共 %d 只（本地已知池 %d 只）", len(merged), expected)
    return merged


def _list_rows_from_codes(codes: Sequence[str]) -> List[dict]:
    """把本地已知代码包装成列表行。

    这些行**只用于决定入队哪些代码**，不要写回 etf_info：name 为空、价格为 0，
    写回去会把 etf_info 里已有的真实名称和价格冲掉。调用方据此跳过写入。
    """
    rows = []
    for code in codes or []:
        text = str(code or '').strip()
        if not re.fullmatch(r'\d{6}', text):
            continue
        rows.append({
            'code': text,
            'name': '',
            'market': _infer_market(text),
            'price': 0.0,
            'amount': 0.0,
            'total_mv': 0.0,
            'float_mv': 0.0,
            'data_date': date.today(),
        })
    return rows


def save_etf_info(conn, rows: Sequence[dict]) -> int:
    """把 ETF 列表写入 etf_info（ReplacingMergeTree 按 code 去重）。

    名称为空的行是「本地池兜底行」：它们只是用来决定入队哪些代码，带着空名写
    进去会把 etf_info 已有的真实名称/价格冲成空值（ReplacingMergeTree 按 code
    去重，后写的整行覆盖前一行）。这类行跳过写入。
    """
    if not rows:
        return 0
    values = [
        (row['code'], row['name'], row['market'], row['price'], row['amount'],
         row['total_mv'], row['float_mv'], row['data_date'])
        for row in rows
        if str(row.get('name') or '').strip()
    ]
    if not values:
        return 0
    conn.execute(
        f"INSERT INTO {INFO_TABLE} (code,name,market,price,amount,total_mv,float_mv,data_date) VALUES",
        values,
    )
    return len(values)


def _etf_sina_symbol(code: str) -> Optional[str]:
    """6 位 ETF 代码 → 新浪符号（5 开头沪市 sh，其余按深市 sz）。"""
    code = str(code or '').strip()
    if not re.fullmatch(r'\d{6}', code):
        return None
    return ('sh' if code.startswith('5') else 'sz') + code


def fetch_etf_daily_sina(code: str, start: date, end: date) -> List[tuple]:
    """新浪源（主）：抓单只 ETF 日线，返回列序同 DAILY_COLUMNS 的元组列表。

    2026-10-24 起成为主数据源：东财历史行情接口经常对部分网络环境整体拒绝
    （TLS 通、HTTP 层被掐，一挂就是一整天），新浪极少出问题。

    新浪 ``fund_etf_hist_sina`` 没有区间参数、一次返回全部历史（2012 年起约
    3500 行），本地按 [start, end] 过滤。口径：
    - volume 已是「份」（amount/volume 验证过均价合理），与 stock_daily 对齐；
    - amount 是「元」；postVol/postAmt 是盘后固定收益交易，不入库（量级极小）；
    - 振幅/涨跌幅按前收盘推算；涨跌额、换手率两列已随本次改造移除。
    """
    symbol = _etf_sina_symbol(code)
    if not symbol:
        return []

    import akshare as ak
    frame = ak.fund_etf_hist_sina(symbol=symbol)
    if frame is None or getattr(frame, 'empty', True):
        return []

    rows = []
    prev_close = None
    for _, record in frame.iterrows():
        day = to_date(record.get('date'))
        if day is None:
            continue
        close = _stored_float(record.get('close'))
        if prev_close:
            pct_change = round((close - prev_close) / prev_close * 100, 4)
            amplitude = round((_stored_float(record.get('high')) - _stored_float(record.get('low')))
                              / prev_close * 100, 4)
        else:
            pct_change = 0.0
            amplitude = 0.0
        if start <= day <= end:
            rows.append((
                str(code),
                day,
                _stored_float(record.get('open')),
                close,
                _stored_float(record.get('high')),
                _stored_float(record.get('low')),
                _stored_int(record.get('volume')),
                _stored_float(record.get('amount')),
                amplitude,
                pct_change,
            ))
        prev_close = close
    return rows


def fetch_etf_daily(code: str, start: date, end: date) -> List[tuple]:
    """东财源（兜底）：新浪失败时使用，支持区间参数、返回快。

    东财成交量单位是「手」，×100 换成「份」与新浪/stock_daily 对齐；
    振幅/涨跌幅东财直接提供，涨跌额、换手率列已移除，不取。
    """
    import akshare as ak

    frame = ak.fund_etf_hist_em(
        symbol=code,
        period='daily',
        start_date=start.strftime('%Y%m%d'),
        end_date=end.strftime('%Y%m%d'),
        adjust='',
    )
    if frame is None or getattr(frame, 'empty', True):
        return []

    rows = []
    for _, record in frame.iterrows():
        day = to_date(record.get('日期'))
        if day is None:
            continue
        # 东财成交量单位是「手」，×100 换成「份」与 stock_daily 对齐
        lots = _num(record.get('成交量'))
        volume = int(lots * 100) if lots is not None else 0
        rows.append((
            code,
            day,
            _stored_float(record.get('开盘')),
            _stored_float(record.get('收盘')),
            _stored_float(record.get('最高')),
            _stored_float(record.get('最低')),
            volume,
            _stored_float(record.get('成交额')),
            _stored_float(record.get('振幅')),
            _stored_float(record.get('涨跌幅')),
        ))
    return rows


def save_etf_daily(conn, rows: Sequence[tuple]) -> int:
    """直写 etf_daily，返回写入行数（应急/测试用，正常链路已改为 CSV 装载）。

    按月份切块写入：表按 toYYYYMM(date) 分区，单个 INSERT 块跨 100 个以上分区
    会被 ClickHouse 拒绝（Code 252），全量回填十年的 ETF 必然踩到。
    """
    if not rows:
        return 0
    sql = f"INSERT INTO {DAILY_TABLE} ({','.join(DAILY_COLUMNS)}) VALUES"
    for chunk in chunk_rows_by_month(rows, date_index=1):
        conn.execute(sql, chunk)
    return len(rows)


# 同一只 ETF 的 CSV 由一个线程写；加锁是防「回填线程 + 队列任务」同时写同一只
_CSV_LOCK = threading.Lock()


def _etf_csv_dir(relative_dir: str) -> str:
    base = getattr(settings, 'BASE_DIR', None) or os.getcwd()
    directory = os.path.join(base, *relative_dir.split('/'))
    os.makedirs(directory, exist_ok=True)
    return directory


def ensure_etf_csv_dirs() -> None:
    """确保完整目录与待装载目录都存在。

    装载链路要求两个目录都能解析到；首次运行时完整目录可能还不存在，
    只创建待装载目录会让 finalize 的装载直接失败。
    """
    for relative in (ETF_DAILY_DIR, ETF_DAILY_APPEND_DIR):
        _etf_csv_dir(relative)


def _etf_csv_path(relative_dir: str, code: str) -> str:
    return os.path.join(_etf_csv_dir(relative_dir), f'{code}.csv')


def _csv_value(value):
    """CSV 里日期写成 YYYY-MM-DD；其余值交给 csv 模块转字符串。"""
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return value


def write_etf_daily_csv(rows: Sequence[tuple]) -> int:
    """把 ETF 行情写入待装载 CSV，返回写入行数。

    与股票日线共用同一条「合并 → 打包 all.csv → HTTP 导入」链路：
    本地留一份可恢复的数据文件，导入走批量 HTTP，而不是逐只小批量 INSERT。

    按 code 分文件，列序与 ``DAILY_COLUMNS`` 一致（即 ``etf_daily`` 的 INSERT
    列序）。同一交易日重复写入时以最新值为准，重试/回填不会产生重复行。
    """
    if not rows:
        return 0

    ensure_etf_csv_dirs()
    by_code: Dict[str, List[tuple]] = {}
    for row in rows:
        by_code.setdefault(str(row[0]), []).append(row)

    written = 0
    with _CSV_LOCK:
        for code, items in by_code.items():
            path = _etf_csv_path(ETF_DAILY_APPEND_DIR, code)
            existing: Dict[str, List] = {}
            if os.path.exists(path):
                with open(path, 'r', encoding='utf-8-sig', newline='') as f:
                    reader = csv.reader(f)
                    header = next(reader, None)
                    date_idx = 1
                    if header and 'date' in header:
                        date_idx = header.index('date')
                    for values in reader:
                        if len(values) > date_idx:
                            existing[values[date_idx]] = values

            for row in items:
                values = [_csv_value(value) for value in row]
                existing[str(values[1])] = values
                written += 1

            # 先写临时文件再原子替换：装载线程可能正在读这个文件，
            # 直接覆写会读到半份数据。
            tmp_path = f'{path}.tmp'
            with open(tmp_path, 'w', encoding='utf-8', newline='') as f:
                writer = csv.writer(f)
                writer.writerow(DAILY_COLUMNS)
                for day in sorted(existing):
                    writer.writerow(existing[day])
            os.replace(tmp_path, path)

    return written


def _trigger_etf_load(stats: Optional[dict] = None, sync: bool = False) -> None:
    """抓取完成后把 CSV 送进装载链路（调度器/命令行路径用；队列路径走 finalize）。

    ``sync=True`` 时在当前线程跑完装载再返回，供命令行回填使用——命令结束后
    数据必须已经在库里，否则「完成」二字会误导人。
    """
    try:
        ensure_etf_csv_dirs()
        from views.restore_backup import PipelineBusy, run_load_pipeline_sync, start_load_pipeline

        if sync:
            job = run_load_pipeline_sync(ETF_DAILY_DIR, ETF_DAILY_APPEND_DIR, DAILY_TABLE)
        else:
            job = start_load_pipeline(ETF_DAILY_DIR, ETF_DAILY_APPEND_DIR, DAILY_TABLE)
        if stats is not None:
            status = job.get('status')
            stats['load_job_id'] = job.get('job_id')
            stats['load_status'] = status
            if sync and status != 'completed':
                reason = job.get('error') or job.get('import_message') or '未知原因'
                stats['load_message'] = f'装载失败：{reason}（CSV 已保留，可稍后重新装载）'
            elif sync:
                stats['load_message'] = f'已装载（{DAILY_TABLE}）'
            else:
                stats['load_message'] = f'已启动装载（{DAILY_TABLE}）'
        logger.info("[ETF] 装载 job=%s status=%s", job.get('job_id'), job.get('status'))
    except PipelineBusy:
        # 已有装载任务在跑：CSV 留着，等它结束后「立即装载」或下次跑空再装
        logger.warning("[ETF] 已有装载任务在执行，本次未自动装载")
        if stats is not None:
            stats['load_status'] = 'busy'
            stats['load_message'] = '已有装载任务在执行，CSV 已保留，稍后可点「立即装载」'
    except Exception:
        logger.exception("[ETF] 自动装载启动失败")
        if stats is not None:
            stats['load_message'] = '自动装载启动失败'


def latest_dates(conn, codes: Sequence[str]) -> Dict[str, date]:
    """查一批 ETF 各自已有的最新交易日，用于算增量起点。"""
    valid = _valid_codes(codes)
    if not valid:
        return {}
    codes_sql = sql_in_list(valid)
    rows = conn.execute(
        f"SELECT code, max(date) FROM {DAILY_TABLE} "
        f"WHERE code IN ({codes_sql}) GROUP BY code"
    )
    result = {}
    for code, day in rows or []:
        parsed = to_date(day)
        if parsed:
            result[str(code)] = parsed
    return result


def _fetch_with_retry(code: str, start: date, end: date) -> List[tuple]:
    """抓单只 ETF：新浪为主（稳定），东财兜底（区间参数、快）。

    2026-10-24 起主源换成新浪：东财历史行情接口经常整体拒绝、一挂一整天，
    4600 条任务白跑的教训见 doc/数据更新页分组方案.html §10.1.1。新浪没有
    区间参数（整段拉回再过滤），但稳定性远好于东财；东财作为兜底保留。
    两边成交量口径一致（份）；振幅/涨跌幅新浪按前收盘推算。
    """
    last_exc: Optional[Exception] = None
    for attempt in range(1, FETCH_ATTEMPTS + 1):
        try:
            return fetch_etf_daily_sina(code, start, end)
        except Exception as exc:
            last_exc = exc
            if attempt >= FETCH_ATTEMPTS:
                break
            time.sleep(RETRY_DELAYS_SECONDS[attempt - 1])
    logger.warning("[ETF] %s 新浪接口失败，改用东财兜底: %s", code, last_exc)
    try:
        return fetch_etf_daily(code, start, end)
    except Exception as exc:
        logger.warning("[ETF] %s 东财兜底也失败: %s", code, exc)
        raise last_exc


def _update_one(code: str, start: date, end: date) -> Tuple[int, Optional[str]]:
    """单个 ETF 的抓取 + 落 CSV（不再直写 ClickHouse）。"""
    try:
        rows = _fetch_with_retry(code, start, end)
        if not rows:
            return 0, None
        return write_etf_daily_csv(rows), None
    except Exception as exc:
        logger.error("[ETF] %s 更新失败: %s", code, exc)
        return 0, str(exc)


def _known_codes(conn) -> List[str]:
    """从 etf_info 读取已有代码，作为列表接口不可用时的兜底股票池。"""
    rows = conn.execute(f"SELECT DISTINCT code FROM {INFO_TABLE}")
    return [str(row[0]) for row in rows or [] if re.fullmatch(r'\d{6}', str(row[0]))]


def run_update(start: Optional[date] = None, end: Optional[date] = None,
               codes: Optional[Sequence[str]] = None,
               on_progress=None, sync_load: bool = False,
               backfill: bool = False) -> dict:
    """同步跑一次 ETF 更新，返回统计。

    Args:
        start: 显式起点（回填用）；缺省按每只 ETF 的 max(date)+1 增量。
        end: 截止日，缺省今天。
        codes: 只更新指定代码（调试/补数用）；缺省取全量 ETF 列表。
        on_progress: 可选回调 ``(done, total)``，供命令行回填打印进度。
        sync_load: True 时等装载跑完再返回（命令行回填用）。
        backfill: True 时真全量回填——已有数据的 ETF 也从 ``start`` 重拉
            （缺省 2015-01-01），不按库里最新日期截断；同日覆盖保证幂等。
            CLI ``backfill_etf`` 传这个参数；增量调度不要传。
    """
    if end is None:
        end = date.today()

    conn = None
    try:
        conn = get_conn()
        if codes is None:
            try:
                # 把本地 etf_info 池作为基线传进去：远端列表被截断时会被识别出来
                # （2026-11-18 新浪只给 927 只，缺整个 158xxx 系列）。
                info_rows = fetch_etf_list(known_codes=_known_codes(conn))
                saved_info = save_etf_info(conn, info_rows)
                codes = [row['code'] for row in info_rows]
                logger.info("[ETF] 列表更新完成，共 %d 只（写入 %d 条）", len(codes), saved_info)
            except Exception as exc:
                # 东财列表接口（push2delay）偶发代理/限流失败；此时退化为
                # 「按 etf_info 已有代码继续更新日线」，不让整次任务白跑。
                logger.warning("[ETF] 列表刷新失败，改用 etf_info 已有代码: %s", exc)
                codes = _known_codes(conn)
                if not codes:
                    raise RuntimeError(f"ETF 列表获取失败且 etf_info 为空: {exc}") from exc
        else:
            codes = _valid_codes(codes)
        existing = latest_dates(conn, codes)
    finally:
        if conn:
            put_conn(conn)

    stats = {'etfs': len(codes), 'updated': 0, 'skipped': 0, 'rows': 0, 'failed': []}
    if not codes:
        # 空列表不是「无事可做」：正常情况至少有上千只 ETF
        raise RuntimeError("没有可更新的 ETF 代码")

    # 先算好每只的区间：已是最新（起点 > 截止日）的直接跳过，不发请求
    tasks = []
    for code in codes:
        if backfill:
            # 真全量回填：无视库里已有日期，一律从起点拉（同日覆盖幂等）
            begin = start or DEFAULT_START
        elif code in existing:
            # 已有数据：从它的下一天继续；回填起点只用来限制「不早于」，避免把
            # 已经拉过的几年重新拉一遍
            incremental = existing[code] + timedelta(days=1)
            begin = max(start, incremental) if start else incremental
        else:
            begin = start or DEFAULT_START
        if begin > end:
            stats['skipped'] += 1
            continue
        tasks.append((code, begin, end))

    if not tasks:
        return stats

    _update_progress(total=len(tasks), done=0, updated=0, failed=0)

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(_update_one, code, begin, finish): code
            for code, begin, finish in tasks
        }
        total = len(futures)
        for index, (future, code) in enumerate(futures.items(), start=1):
            written, error = future.result()
            if on_progress:
                on_progress(index, total)
            if error:
                stats['failed'].append((code, error))
            elif written:
                stats['updated'] += 1
                stats['rows'] += written
            # 每处理完一只就刷新进度，前端轮询能看到「已处理 X / Y」
            _update_progress(done=index, updated=stats['updated'], failed=len(stats['failed']))

    logger.info(
        "[ETF] 更新完成：共 %d 只，更新 %d 只，跳过 %d 只，写入 %d 行，失败 %d 只",
        stats['etfs'], stats['updated'], stats['skipped'], stats['rows'], len(stats['failed']),
    )
    # 数据已写进待装载 CSV，接上装载链路；队列任务走 finalize，这里服务调度器/命令行
    if stats['rows'] > 0:
        _trigger_etf_load(stats, sync=sync_load)
    return stats


def _is_trading_day_safe(day: date) -> bool:
    """判断是否交易日；日历不可用/日期超出覆盖范围时按「是」处理。

    宁可多请求一次，也不要把「无法判定」当成休市而漏掉当天数据。
    """
    try:
        from stocks.trading_calendar import is_trading_day
        return bool(is_trading_day(day))
    except Exception:
        return True


def etf_daily_job(start=None) -> str:
    """调度器任务入口：同步跑一次更新，异常不外抛。

    ``start`` 为空时按每只 ETF 的已有最新日期做增量（定时任务走这条）；给了
    起点就是回填——没有历史的从起点开始拉，已有历史的仍从下一天继续，不会把
    已经拉过的区间重拉一遍。回填不判断「今天是否交易日」：周末补历史是正常操作。

    返回 ``done:`` / ``noop:`` / ``skipped:`` / ``failed:`` 状态串；有失败 ETF 时
    返回 ``failed:``（与申万任务一致，调度器按返回值判定成败）。
    """
    global _running
    with _lock:
        if _running:
            return "skipped: 已有 ETF 更新在进行中"
        _running = True
        _progress.update(phase='running', done=0, total=0, updated=0, failed=0,
                         started_at=time.time())
    try:
        start_date = to_date(start) if start else None
        # 非交易日不必逐只请求：周末/节假日 1710 次接口调用全部会返回空。
        # 回填（给了起点）不受此限。
        today = date.today()
        if start_date is None and not _is_trading_day_safe(today):
            return f"noop: {today} 非交易日"
        stats = run_update(start=start_date)
        if stats['failed']:
            return (f"failed: etf={stats['etfs']}, updated={stats['updated']}, "
                    f"rows={stats['rows']}, failed={len(stats['failed'])}")
        return (f"done: etf={stats['etfs']}, updated={stats['updated']}, "
                f"skipped={stats['skipped']}, rows={stats['rows']}")
    except Exception as exc:
        logger.exception("[ETF] 定时任务异常")
        return f"failed: {exc}"
    finally:
        with _lock:
            _running = False
            _progress['phase'] = 'done'


def _sync_missing_factors() -> str:
    """给「有日线但完全没有因子」的 ETF 补抓复权因子，返回结果说明。

    只补真正缺因子的代码（``_missing_factor_codes``），不做全量重抓。
    补不到不算失败——下个周期的 19:30 定时刷新会再试一次。
    """
    try:
        from stocks.tasks.etf_factors import _factor_health, refresh_factors

        missing, codes = _factor_health()
        if not missing:
            return '复权因子覆盖完整'
        if not codes:
            # 因子表为空等整体性问题：留给 19:30 的定时刷新做全量，
            # 不在 ETF 日线任务里顺手抓 1700 余只。
            return '复权因子需全量刷新，交由 19:30 定时任务处理'
        result = refresh_factors(codes=codes)
        failed = result.get('failed') or 0
        return f'补抓复权因子 {len(codes)} 只，失败 {failed} 只'
    except Exception as exc:  # noqa: BLE001
        logger.warning('[ETF] 补抓复权因子失败: %s', exc)
        return f'补抓复权因子失败: {exc}'


class EtfUpdateTask(BaseTask):
    """ETF 日线增量更新（队列任务，与 INDEX_Update 同一套模式）。

    生成阶段：取 ETF 代码（列表接口可用时顺手刷新 ``etf_info``），按每只的
    ``max(date)+1 ~ 今天`` 算区间；没有区间的跳过，队列里已有同参数的跳过。
    执行阶段：抓单只日线写 ``data/etf_daily_append/<code>.csv``；队列跑空后
    由 ``finalize()`` 触发合并与装载，与股票日线同一条链路。

    ``params`` 支持 ``start``（回填起点，YYYY-MM-DD）：给了就把它当作每只的
    最早起点，已有数据仍从下一天继续，不会把拉过的区间重拉一遍。
    """

    def __init__(self, orm=None):
        super().__init__(orm, task_type="", task_desc="", params=None, priority=0)

    @classmethod
    def taskID(cls) -> str:
        return "ETF_Update"

    def _read_params(self, params_str: Optional[str] = None) -> Dict:
        if params_str:
            self.params_str = params_str
        try:
            return json.loads(self.params_str or "{}")
        except Exception:
            return {}

    def generate(self, task_type: str, task_desc: str = "", params: Optional[Dict] = None,
                 priority: int = 1, conn=None, dry_run: bool = False,
                 fast_preview: bool = False) -> Dict[str, int]:
        """扫描 ETF 代码与库内最新日期，为有增量区间的 ETF 入队。

        ``fast_preview=True`` 仅由「核心日线·一键生成」预览传入：直接读本地
        ``etf_info`` 目录，跳过耗时的外部列表刷新；任何 dry_run 都不再写
        ``etf_info``（预览此前有写库副作用，属于契约违例）。正式生成的列表
        刷新与落库逻辑不变。

        ``params.backfill=True`` 时改为真全量回填：每只 ETF 一律从 ``start``
        （缺省 2015-01-01）开始入队，不再从「库里最新日期+1」截断——此前页面
        的「生成回填任务」走增量截断，起点填 2015 也补不出历史。回填与增量
        靠同一日覆盖保证幂等：新浪返回全量历史，区间外数据本地过滤，已入库
        的日期重写一遍结果不变。
        """
        params = params or {}
        start = to_date(params.get("start"))
        end = to_date(params.get("end")) or date.today()
        backfill = bool(params.get("backfill"))
        if start and start > end:
            return {"generated": 0, "skipped_no_range": 0, "skipped_duplicate": 0,
                    "total": 0, "dry_run": dry_run, "error": "start 晚于 end"}

        own_conn = conn is None
        if own_conn:
            conn = get_conn()
        try:
            codes = None
            if dry_run and fast_preview:
                # 预览只读本地目录：外部列表接口实测 45s+，是预览的主要耗时；
                # 本地 etf_info 由正式生成/18:30 调度刷新，作为快照足够统计任务数。
                try:
                    codes = _known_codes(conn)
                except Exception as exc:
                    logger.warning("[ETF任务生成] 预览读取 etf_info 失败: %s", exc)
                if codes:
                    logger.info(
                        "[ETF任务生成] 预览使用本地 etf_info 目录，共 %d 只", len(codes)
                    )
            if not codes:
                try:
                    # 本地 etf_info 池作为基线：远端列表被截断时立刻退回本地池，
                    # 避免只入队一半 ETF（2026-11-18 实测新浪列表缺 810 只）。
                    info_rows = fetch_etf_list(known_codes=_known_codes(conn))
                    # 预览绝不写库：此前 dry_run 也会 INSERT etf_info，与
                    # 「只统计不入队」的承诺不符。
                    if not dry_run:
                        save_etf_info(conn, info_rows)
                    codes = [row["code"] for row in info_rows]
                    logger.info("[ETF任务生成] 列表刷新完成，共 %d 只", len(codes))
                except Exception as exc:
                    # 列表接口偶发代理/限流失败，退化为按 etf_info 已有代码继续
                    logger.warning("[ETF任务生成] 列表刷新失败，改用 etf_info 已有代码: %s", exc)
                    codes = _known_codes(conn)
            existing = latest_dates(conn, codes)
        finally:
            if own_conn and conn:
                put_conn(conn)

        if not codes:
            raise RuntimeError("没有可更新的 ETF 代码")

        # 已在队列里的同参数任务不重复入队（与股票增量任务同一套去重口径）
        active = set()
        if hasattr(self.orm, "list_tasks"):
            for status in ("待处理", "处理中"):
                try:
                    for item in self.orm.list_tasks(status=status, task_type=task_type, limit=100000) or []:
                        active.add(item.get("task_params") or "{}")
                except Exception as exc:
                    logger.warning("[ETF任务生成] 查询队列失败 status=%s error=%s", status, exc)

        generated = 0
        skip_no_range = 0
        skip_duplicate = 0
        for code in codes:
            last = existing.get(code)
            if backfill:
                # 真全量回填：无视库里已有日期，一律从起点拉（同日覆盖幂等）
                begin = start or DEFAULT_START
            elif last:
                begin = last + timedelta(days=1)
                if start:
                    begin = max(start, begin)
            else:
                begin = start or DEFAULT_START
            if begin > end:
                skip_no_range += 1
                continue

            task_params = {
                "code": code,
                "start_date": begin.isoformat(),
                "end_date": end.isoformat(),
            }
            params_str = json.dumps(task_params, ensure_ascii=False)
            if params_str in active:
                skip_duplicate += 1
                continue

            if dry_run:
                generated += 1
                active.add(params_str)
                continue

            self.task_type = task_type
            prefix = "ETF 回填" if backfill else "ETF"
            self.task_desc = f"{prefix} {code} {begin.isoformat()}~{end.isoformat()}"
            self.params_str = params_str
            self.priority = priority
            super().generate()
            generated += 1
            active.add(params_str)

        logger.info(
            "[ETF任务生成] 完成%s generated=%d skipped_no_range=%d skipped_duplicate=%d total=%d",
            "(预览)" if dry_run else "", generated, skip_no_range, skip_duplicate, len(codes),
        )
        return {
            "generated": generated,
            "skipped_no_range": skip_no_range,
            "skipped_duplicate": skip_duplicate,
            "total": len(codes),
            "dry_run": dry_run,
        }

    def run(self, conn=None, params_str: Optional[str] = None) -> bool:
        """抓一只 ETF 的区间日线并写入待装载 CSV；无新数据视为成功。

        不再要求数据库连接：数据先落 CSV，由队列跑空后的 finalize 统一装载。
        """
        params = self._read_params(params_str)
        code = params.get("code")
        start = to_date(params.get("start_date"))
        end = to_date(params.get("end_date"))
        if not code or not start or not end:
            logger.error("[ETF任务] 参数不完整: %s", params)
            self.record_error(f"参数不完整: {params}")
            return False

        try:
            rows = _fetch_with_retry(code, start, end)
        except Exception as exc:
            logger.error("[ETF] %s 更新失败: %s", code, exc)
            # 失败原因必须落到任务表：只写日志的话，队列兜底只能记一句
            # 「返回失败但未记录原因」，界面与熔断文案都看不出是 DNS 抖动还是
            # 接口改版（2026-11-18 ETF 158xxx 30 条 DNS 失败即如此）。
            self.record_error(
                f"code={code} range={start}~{end} error={format_fetch_error(exc)}"
            )
            return False
        if not rows:
            logger.info("[ETF] %s 没有新日线", code)
            # 没有新数据 = 不会写 CSV，也就没有可装载的东西。给队列留个标记，
            # 让它把任务记成「无数据」；否则这类任务会被算进「下载完成」，
            # 数据集的「已入库」永远追不上，页面上就显示成「待入库」。
            self.no_new_data = True
            return True

        try:
            saved = write_etf_daily_csv(rows)
        except Exception as exc:
            logger.exception("[ETF] %s 写入 CSV 失败", code)
            self.record_error(
                f"code={code} 写入待装载 CSV 失败: {format_fetch_error(exc)}"
            )
            return False
        logger.info("[ETF] %s 写入待装载 CSV %d 行", code, saved)
        return True

    @classmethod
    def finalize(cls, stats: Optional[Dict] = None, task_ids=None) -> Optional[str]:
        """队列跑空后把 data/etf_daily_append 装载进 ClickHouse。

        装载完成后补一次因子同步：新上市 ETF 的日线会先于因子进库
        （18:30 装日线、19:30 才刷因子），这段窗口里
        ``etf_daily_qfq_v`` / ``etf_daily_hfq_v`` 因为 ASOF JOIN 找不到因子
        而丢掉那几行，于是数据集质量检查报「复权视图缺少 raw 的复权键」
        （2026-11-06 实测 158081 创业板电池ETF永赢新上市即触发）。

        这里同步补因子，把窗口关掉：ETF 日线一装载完，缺因子的代码立刻补上。
        """
        from views.restore_backup import trigger_load_after_download

        ensure_etf_csv_dirs()
        result: Dict = {}
        trigger_load_after_download(
            result, ETF_DAILY_DIR, ETF_DAILY_APPEND_DIR, DAILY_TABLE,
            source_task_ids=task_ids,
        )
        message = result.get('load_message') or f'已触发装载（{DAILY_TABLE}）'
        message = f'{message}；{_sync_missing_factors()}'
        return message
