"""指数日线任务：全量下载 / 增量更新指数日线。

数据源 akshare（stock_zh_index_spot_sina 取指数目录、stock_zh_index_daily 取日线）。
2026-10-23 起与股票/ETF 日线统一为「先落 CSV 再批量导入」：逐只抓取写
``data/index_daily_append/<code>.csv``，队列跑空后由 ``finalize()`` 合并进
``data/index_daily``、打包 all.csv 再走 ClickHouse HTTP 导入，本地因此保留一份
可恢复的数据文件。此前是逐只直写 ClickHouse，本地没有 CSV，恢复页也导不回来。
``insert_index_daily`` 保留为应急/测试用直写入口，正常链路不再调用。
"""
import csv
import json
import logging
import os
import random
import re
import threading
import time
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Sequence

from django.conf import settings

from .base import BaseTask
from stocks.trading_calendar import latest_trading_day

logger = logging.getLogger(__name__)

# IndexUpdateTask.generate() 的「读队列快照 → 比对 → 入队」必须整体串行，否则
# 并发调用各自读到同一份「尚不存在」的快照、各入一份，去重失效（TOCTOU）。
# 本模块的增量生成只服务 INDEX_Update 一种 task_type，故一把进程内锁即等价于
# 按 task_type 加锁。仅对进程内并发有效：跨进程没有唯一约束可依赖（task_id
# 每次生成都不同），多进程部署时仍可能各自入一份。
_GENERATE_LOCK = threading.Lock()

# 指数行情代码形如 sh000001 / sz399001，仅接受沪深两市 6 位数字
_SYMBOL_RE = re.compile(r"^(sh|sz)(\d{6})$")
_INSERT_SQL = """
INSERT INTO index_daily (
  code, name, date, open, close, high, low, volume
) VALUES
"""

# 与股票/ETF 日线同一套落盘约定：完整目录 + 待装载目录，装载后待装载目录清空
INDEX_DAILY_DIR = 'data/index_daily'
INDEX_DAILY_APPEND_DIR = 'data/index_daily_append'
# INSERT 列顺序，必须与 db/sql/index_daily.sql 一致；日期列在第 2 位（index 2）
INDEX_DAILY_COLUMNS = (
    'code', 'name', 'date', 'open', 'close', 'high', 'low', 'volume',
)
_INDEX_DAILY_DATE_IDX = INDEX_DAILY_COLUMNS.index('date')


def _stored_float(value) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return 0.0
    if number != number or number in (float("inf"), float("-inf")):
        return 0.0
    return number


def _stored_int(value) -> int:
    number = _stored_float(value)
    return int(number)


def _as_datetime(value) -> Optional[datetime]:
    """把多种日期表示（datetime/date/字符串/NaT）统一成 naive datetime；无法解析返回 None。"""
    if value is None or (isinstance(value, float) and value != value):
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    if hasattr(value, "year") and hasattr(value, "month") and hasattr(value, "day") and not isinstance(value, str):
        try:
            return datetime(int(value.year), int(value.month), int(value.day))
        except (TypeError, ValueError):
            return None
    text = str(value).strip()
    if not text or text.lower() == "nat":
        return None
    day = text.replace("T", " ")[:10]
    for fmt, sample in (("%Y-%m-%d", day), ("%Y%m%d", day.replace("-", ""))):
        try:
            return datetime.strptime(sample, fmt)
        except ValueError:
            continue
    return None


def index_daily_rows(code: str, name: str, frame) -> list:
    if frame is None or getattr(frame, "empty", True):
        return []
    rows = []
    for _, item in frame.iterrows():
        day = _as_datetime(item.get("date"))
        if day is None:
            continue
        rows.append((
            str(code),
            name or str(code),
            day,
            _stored_float(item.get("open")),
            _stored_float(item.get("close")),
            _stored_float(item.get("high")),
            _stored_float(item.get("low")),
            _stored_int(item.get("volume")),
        ))
    return rows


def parse_index_catalog(frame) -> List[Dict[str, str]]:
    """从 akshare 指数快照里筛出合法沪深指数，返回 [{code, symbol, name}]（按 code 去重）。"""
    if frame is None or getattr(frame, "empty", True):
        return []
    catalog = []
    seen = set()
    for _, item in frame.iterrows():
        raw = str(item.get("代码") or "").strip()
        matched = _SYMBOL_RE.match(raw)
        if not matched:
            continue
        code = matched.group(2)
        if code in seen:
            continue
        seen.add(code)
        name = str(item.get("名称") or "").strip() or code
        catalog.append({"code": code, "symbol": raw, "name": name})
    return catalog


def bars_after(frame, start_date: Optional[str]):
    """只保留 date >= start_date 的行（start_date 为 YYYYMMDD）；start_date 为空则原样返回。"""
    if frame is None or getattr(frame, "empty", True) or not start_date:
        return frame
    start = datetime.strptime(str(start_date), "%Y%m%d")
    dates = frame["date"].map(_as_datetime)
    return frame.loc[dates >= start].copy()


def insert_index_daily(conn, rows) -> int:
    """按日期排序后分批写入 index_daily，返回写入行数。

    每累计约 80 个不同月份就落一批，控制单条 INSERT 的数据量。
    应急/测试用直写入口，正常链路已改为 CSV 装载（见 ``write_index_daily_csv``）。
    """
    if not rows or conn is None:
        return 0
    ordered = sorted(rows, key=lambda row: row[2])
    batch = []
    months = set()
    saved = 0
    for row in ordered:
        month = row[2].year * 100 + row[2].month
        if month not in months and len(months) >= 80:
            conn.execute(_INSERT_SQL, batch)
            saved += len(batch)
            batch = []
            months = set()
        months.add(month)
        batch.append(row)
    if batch:
        conn.execute(_INSERT_SQL, batch)
        saved += len(batch)
    return saved


# 同一只指数的 CSV 由一个线程写；加锁是防「回填 + 队列任务」同时写同一只
_CSV_LOCK = threading.Lock()


def _index_csv_dir(relative_dir: str) -> str:
    base = getattr(settings, 'BASE_DIR', None) or os.getcwd()
    directory = os.path.join(base, *relative_dir.split('/'))
    os.makedirs(directory, exist_ok=True)
    return directory


def ensure_index_csv_dirs() -> None:
    """确保完整目录与待装载目录都存在。

    装载链路要求两个目录都能解析到；首次运行时完整目录可能还不存在，
    只创建待装载目录会让 finalize 的装载直接失败。
    """
    for relative in (INDEX_DAILY_DIR, INDEX_DAILY_APPEND_DIR):
        _index_csv_dir(relative)


def _index_csv_path(relative_dir: str, code: str) -> str:
    return os.path.join(_index_csv_dir(relative_dir), f'{code}.csv')


def _csv_value(value):
    """CSV 里日期写成 YYYY-MM-DD；其余值交给 csv 模块转字符串。"""
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return value


def write_index_daily_csv(rows: Sequence[tuple]) -> int:
    """把指数日线写入待装载 CSV，返回写入行数。

    与股票/ETF 日线共用同一条「合并 → 打包 all.csv → HTTP 导入」链路：
    本地留一份可恢复的数据文件，导入走批量 HTTP，而不是逐只小批量 INSERT。

    按 code 分文件，列序与 ``INDEX_DAILY_COLUMNS`` 一致（即 ``index_daily`` 的
    INSERT 列序）。同一交易日重复写入时以最新值为准，重试/回填不会产生重复行。
    """
    if not rows:
        return 0

    ensure_index_csv_dirs()
    date_idx = _INDEX_DAILY_DATE_IDX
    by_code: Dict[str, List[tuple]] = {}
    for row in rows:
        by_code.setdefault(str(row[0]), []).append(row)

    written = 0
    with _CSV_LOCK:
        for code, items in by_code.items():
            path = _index_csv_path(INDEX_DAILY_APPEND_DIR, code)
            date_idx = _INDEX_DAILY_DATE_IDX
            existing: Dict[str, list] = {}
            if os.path.exists(path):
                with open(path, 'r', encoding='utf-8-sig', newline='') as f:
                    reader = csv.reader(f)
                    header = next(reader, None)
                    if header and 'date' in header:
                        date_idx = header.index('date')
                    for values in reader:
                        if len(values) > date_idx:
                            existing[values[date_idx]] = values

            for row in items:
                values = [_csv_value(value) for value in row]
                existing[str(values[date_idx])] = values
                written += 1

            # 先写临时文件再原子替换：装载线程可能正在读这个文件，
            # 直接覆写会读到半份数据。
            tmp_path = f'{path}.tmp'
            with open(tmp_path, 'w', encoding='utf-8', newline='') as f:
                writer = csv.writer(f)
                writer.writerow(INDEX_DAILY_COLUMNS)
                for day in sorted(existing):
                    writer.writerow(existing[day])
            os.replace(tmp_path, path)

    return written


def incremental_ranges(catalog, last_dates, today) -> List[Dict[str, Any]]:
    """计算每个指数的增量区间：start_date = 库内最新日期+1 天；无历史则为 None（全量）。

    库内最新日期已等于 today 的指数跳过（当天数据已在库里，没有新数据）。
    """
    if isinstance(today, datetime):
        today_text = today.strftime("%Y%m%d")
    elif hasattr(today, "strftime"):
        today_text = today.strftime("%Y%m%d")
    else:
        today_text = str(today)
    ranges = []
    for item in catalog or []:
        last = (last_dates or {}).get(item["code"])
        if last is None:
            ranges.append({**item, "start_date": None})
            continue
        last_day = _as_datetime(last)
        if last_day is None:
            ranges.append({**item, "start_date": None})
            continue
        if last_day.strftime("%Y%m%d") >= today_text:
            # 库里已经有 today（甚至更新）的数据，没有新数据可抓。
            continue
        # 起点就是 today 是正常的：库里最新是前一交易日时，今天的数据
        # 还没抓。旧写法用 ``start_text >= today_text`` 跳过，把「起点当天
        # 正是要抓的那天」也当成无增量，于是指数日线永远停在上一交易日
        # （2026-11-03 实测：11-02 之后再也没有生成过任务）。
        start_text = (last_day + timedelta(days=1)).strftime("%Y%m%d")
        ranges.append({**item, "start_date": start_text})
    return ranges


def load_index_last_dates(conn) -> Dict[str, datetime]:
    """返回 index_daily 中每个指数的最新日期映射 {code: last_date}。"""
    result = {}
    if conn is None:
        return result
    rows = conn.execute("SELECT code, max(date) AS last_date FROM index_daily GROUP BY code")
    for row in rows or []:
        if row and row[0] and row[1]:
            result[str(row[0])] = row[1]
    return result


def fetch_index_catalog(fetch_spot=None) -> List[Dict[str, str]]:
    if fetch_spot is None:
        import akshare as ak
        frame = ak.stock_zh_index_spot_sina()
    else:
        frame = fetch_spot()
    return parse_index_catalog(frame)


def _params_key(params: Dict[str, Any]) -> str:
    return json.dumps(params, ensure_ascii=False, sort_keys=True)


def _pause_before_index_request() -> None:
    """请求前随机停顿，降低被数据源限流的概率。"""
    time.sleep(random.uniform(0.5, 1.5))


def _fetch_index_daily(symbol: str, fetch=None):
    """取单个指数的日线；fetch 可注入以便测试，缺省用 akshare。"""
    if fetch is not None:
        return fetch(symbol)
    _pause_before_index_request()
    import akshare as ak
    return ak.stock_zh_index_daily(symbol=symbol)


def _active_param_keys(orm, task_type: str) -> set:
    """返回队列中（待处理/处理中）同类型任务的参数指纹集合，用于生成前去重。"""
    keys = set()
    if not hasattr(orm, "list_tasks"):
        return keys
    for status in ("待处理", "处理中"):
        try:
            for task in orm.list_tasks(status=status, task_type=task_type, limit=100000):
                raw = task.get("task_params")
                try:
                    parsed = json.loads(raw) if isinstance(raw, str) else (raw or {})
                except Exception:
                    parsed = {}
                if isinstance(parsed, dict):
                    keys.add(_params_key(parsed))
        except Exception as exc:
            logger.warning("查询已有指数任务失败 status=%s error=%s", status, exc)
    return keys


class _IndexTask(BaseTask):
    """指数任务基类：封装入队与「按增量区间取数并写 CSV」的公共逻辑。

    子类的 ``run`` 只把日线写进待装载 CSV，不再直写 ClickHouse；队列跑空后
    由本类的 ``finalize`` 触发合并与装载（与 ETF/股票日线同一条链路）。
    """

    def __init__(self, orm=None):
        super().__init__(orm, task_type="", task_desc="", params=None, priority=0)

    def _enqueue(self, task_type: str, desc: str, params: Dict[str, Any], priority: int) -> str:
        """设置任务字段并生成任务记录，返回 task_id。"""
        self.task_type = task_type
        self.task_desc = desc
        self.params_str = self._ensure_json_str(params)
        self.priority = priority
        self.task_id = None
        return super().generate()

    def _read_params(self, params_str: Optional[str]) -> Dict[str, Any]:
        """读取任务参数；params_str 非空时覆盖实例上的 params_str。"""
        if params_str:
            self.params_str = params_str
        try:
            return json.loads(self.params_str or "{}")
        except Exception:
            return {}

    def _store_frame(self, params: Dict[str, Any], frame) -> bool:
        """按 start_date 截断后写入待装载 CSV；无新数据视为成功（True）。

        不再要求数据库连接：数据先落 CSV，由队列跑空后的 finalize 统一装载。
        """
        code = params.get("code")
        symbol = params.get("symbol")
        if not code or not symbol:
            logger.error("指数任务缺少代码或下载符号: %s", params)
            return False
        kept = bars_after(frame, params.get("start_date"))
        rows = index_daily_rows(code, params.get("name") or code, kept)
        if not rows:
            logger.info("指数 %s 没有新日线", code)
            return True
        try:
            saved = write_index_daily_csv(rows)
        except Exception:
            logger.exception("写入指数日线 CSV 失败 code=%s", code)
            return False
        logger.info("指数 %s 写入待装载 CSV %d 行", code, saved)
        return saved > 0

    @classmethod
    def finalize(cls, stats: Optional[Dict] = None, task_ids=None) -> Optional[str]:
        """队列跑空后把 data/index_daily_append 装载进 ClickHouse。"""
        from views.restore_backup import trigger_load_after_download

        ensure_index_csv_dirs()
        result: Dict = {}
        trigger_load_after_download(
            result, INDEX_DAILY_DIR, INDEX_DAILY_APPEND_DIR, 'index_daily',
            source_task_ids=task_ids,
        )
        return result.get('load_message') or '已触发装载（index_daily）'


class IndexDownloadTask(_IndexTask):
    """全量下载单个指数日线（手动指定 code/symbol/name）。"""

    @classmethod
    def taskID(cls) -> str:
        return "INDEX_Download"

    def enqueue(self, code: str, symbol: str, name: str, priority: int = 0) -> str:
        """手动入队一个指数下载任务，返回 task_id。"""
        return self._enqueue(
            self.taskID(),
            f"下载指数 {code} 日线",
            {"code": code, "symbol": symbol, "name": name},
            priority,
        )

    def run(self, conn=None, params_str: str = None, fetch=None) -> bool:
        """下载指数全量日线并写待装载 CSV；缺 code/symbol 或下载失败返回 False。

        ``conn`` 仅为兼容队列调度签名保留，不再使用。
        """
        params = self._read_params(params_str)
        if not params.get("code") or not params.get("symbol"):
            logger.error("指数任务缺少代码或下载符号: %s", params)
            return False
        try:
            frame = _fetch_index_daily(params.get("symbol"), fetch=fetch)
        except Exception as exc:
            logger.exception("下载指数日线失败 code=%s error=%s", params.get("code"), exc)
            return False
        return self._store_frame(params, frame)


class IndexUpdateTask(_IndexTask):
    """增量更新全部指数：生成阶段扫描目录与库内最新日期，逐个入队。"""

    @classmethod
    def taskID(cls) -> str:
        return "INDEX_Update"

    def generate(self, task_type: str, task_desc: str = "", params: Optional[Dict[str, Any]] = None, priority: int = 1, conn=None, dry_run: bool = False, fast_preview: bool = False) -> Dict[str, int]:
        """扫描指数目录与库内最新日期，为有增量区间的指数入队，返回各计数。

        dry_run=True 只统计不入队。``fast_preview`` 只为与另外两类任务保持
        调用签名一致而接受：指数目录接口实测 ~0.85s，不是预览瓶颈，且新指数
        只有目录里有、库里没有；这里若改用本地代码会让预览漏掉新指数，因此
        刻意保持原口径。
        """
        from global_config.utils import is_all_holiday

        catalog = fetch_index_catalog()
        last_dates = load_index_last_dates(conn)
        # 结束日期取「最近交易日」，与股票增量同口径：避免假期被当成区间终点。
        today = latest_trading_day().strftime("%Y%m%d")
        ranges = incremental_ranges(catalog, last_dates, today)
        with _GENERATE_LOCK:
            active = _active_param_keys(self.orm, task_type or self.taskID())
            generated = 0
            skipped_no_range = len(catalog) - len(ranges)
            skipped_non_trading = 0
            skipped_duplicate = 0
            for item in ranges:
                start_date = item.get("start_date")
                if start_date and is_all_holiday(start_date, today):
                    skipped_non_trading += 1
                    continue
                task_params = {
                    "code": item["code"],
                    "symbol": item["symbol"],
                    "name": item["name"],
                    "start_date": start_date,
                }
                if _params_key(task_params) in active:
                    skipped_duplicate += 1
                    continue
                # dry_run：只统计，不入队
                if not dry_run:
                    self._enqueue(
                        task_type or self.taskID(),
                        f"增量更新指数 {item['code']} 从 {start_date or '全量'} 到 {today}",
                        task_params,
                        priority,
                    )
                active.add(_params_key(task_params))
                generated += 1
            return {
                "generated": generated,
                "skipped_no_range": skipped_no_range,
                "skipped_non_trading": skipped_non_trading,
                "skipped_duplicate": skipped_duplicate,
                "total": len(catalog),
                "dry_run": dry_run,
            }

    def run(self, conn=None, params_str: str = None, fetch=None) -> bool:
        """下载指数增量日线并写待装载 CSV；缺 code/symbol 或下载失败返回 False。

        ``conn`` 仅为兼容队列调度签名保留，不再使用。
        """
        params = self._read_params(params_str)
        if not params.get("code") or not params.get("symbol"):
            logger.error("指数任务缺少代码或下载符号: %s", params)
            return False
        try:
            frame = _fetch_index_daily(params.get("symbol"), fetch=fetch)
        except Exception as exc:
            logger.exception("增量下载指数日线失败 code=%s error=%s", params.get("code"), exc)
            return False
        return self._store_frame(params, frame)
