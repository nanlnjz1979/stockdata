"""ETF 首个交易日（上市日）采集。

用途：区分「ETF 数据缺失」和「ETF 上市本来就晚」。

「数据最新：2026-10-26（滞后 1 天）」只查 max(date)，看不出历史缺了多少；
更早的版本用「min(date) <= 2015-02-01」当「有历史」的判据，于是 1714 只
ETF 报「仅 0 只有历史」——但真实情况是全库最早数据就在 2016-10-10（回填
批次的统一起点），而且 337 只是 2026 年才上市的新 ETF，本来就没有更早的
数据。固定阈值把「上市晚」和「数据缺失」混在一起，结论是错的。

判定基准用新浪日线的第一根 K 线：那是 ETF 的首个交易日，也就是它「应该有
数据」的起点。库里起点不晚于它 → 历史完整；晚于它 → 中间缺了一段。

新浪接口一次只能查一只，1714 只串行要 65 秒，所以用线程池并发，并把结果
缓存起来（上市日不会变，缓存可以放很久）。
"""

from __future__ import annotations

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Iterable, List, Optional

import requests

logger = logging.getLogger(__name__)

SINA_KLINE_URL = (
    "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/"
    "CN_MarketData.getKLineData"
)

REQUEST_TIMEOUT_SECONDS = 15
MAX_WORKERS = 16
# 新浪 datalen 阶梯：从最近 N 根逐级放大，每级都能提前早停。
DATALEN_LADDER = (100, 1000, 2000, 4000, 8000)
# 上市日不会变，缓存 12 小时足够；期间不必重复请求。
CACHE_TTL_SECONDS = 12 * 3600

_cache_lock = threading.Lock()
_cache: Dict[str, Dict] = {'at': 0.0, 'dates': {}}


def _market_prefix(code: str) -> str:
    """按代码前缀推断交易所。5 开头是沪市，其余（15/16/159 等）是深市。"""
    code = str(code or "").strip()
    if code.startswith("5"):
        return "sh"
    if code.startswith("1"):
        return "sz"
    return ""


def fetch_first_trading_day(
    code: str,
    session: Optional[requests.Session] = None,
    known_start: Optional[str] = None,
) -> Optional[str]:
    """查一只 ETF 的首个交易日（YYYY-MM-DD）；查不到返回 None。

    ``known_start`` 是库里已有的最早日期，用来做早停：新浪的 ``datalen``
    返回的是「最近 N 根」，从 1 逐级放大到覆盖起点为止即可，不必每次都拉
    8000 根（320KB）。库起点就是 2016-10-10 这类批次起点时，拉到
    ``datalen`` 能看到比它更早的日期就说明已到上市日，可以停。
    """
    prefix = _market_prefix(code)
    if not prefix:
        return None
    session = session or _session()
    for limit in DATALEN_LADDER:
        rows = None
        # 并发 24 打新浪会被限流，失败的请求要重试，否则一批 ETF 会因为
        # 一次超时就被记成「上市日未知」（实测 1714 只里掉到只查到 1291 只）。
        for attempt in range(3):
            try:
                response = session.get(
                    SINA_KLINE_URL,
                    params={
                        "symbol": f"{prefix}{code}",
                        "scale": "240",
                        "ma": "no",
                        "datalen": str(limit),
                    },
                    headers={
                        "User-Agent": "Mozilla/5.0",
                        "Referer": "https://finance.sina.com.cn/",
                    },
                    timeout=REQUEST_TIMEOUT_SECONDS,
                )
                rows = response.json()
                if rows:
                    break
            except Exception as exc:  # noqa: BLE001
                logger.debug("[ETF上市日] %s 查询失败(第%s次): %s", code, attempt + 1, exc)
                time.sleep(0.4 * (attempt + 1))
        if not rows:
            return None
        first = str(rows[0].get("day") or "").strip()
        if not first:
            return None
        if known_start and first > known_start:
            # 已拉到的最早日期还晚于库起点，说明还没翻到上市日
            if limit == DATALEN_LADDER[-1]:
                return first
            continue
        return first
    return None


def _session() -> requests.Session:
    session = requests.Session()
    session.trust_env = False
    return session


def _fetch_one(code: str, known_start: str = "") -> tuple:
    session = _session()
    try:
        return code, fetch_first_trading_day(
            code, session=session, known_start=known_start or None
        )
    finally:
        session.close()


def cached_listing_dates() -> Dict[str, str]:
    """只取已经采集到的上市日，不发起任何网络请求。"""
    with _cache_lock:
        return dict(_cache['dates'])


def has_cached_listing_dates() -> bool:
    with _cache_lock:
        return bool(_cache['dates'])


def fetch_listing_dates(
    codes: Iterable[str],
    force: bool = False,
    max_workers: int = MAX_WORKERS,
    known_starts: Optional[Dict[str, str]] = None,
) -> Dict[str, str]:
    """批量查 ETF 首个交易日，返回 ``{code: 'YYYY-MM-DD'}``。

    查不到的代码不会出现在结果里（调用方要能区分「没有历史」和「查不到」）。

    这个函数会同步等待网络，耗时可达一分多钟，只应该在后台线程里调用；
    接口路径用 ``cached_listing_dates`` + ``start_collection``。
    """
    wanted = [str(code).strip() for code in codes if str(code or '').strip()]
    wanted = list(dict.fromkeys(wanted))
    if not wanted:
        return {}

    now = time.monotonic()
    with _cache_lock:
        if (
            not force
            and _cache['dates']
            and now - _cache['at'] < CACHE_TTL_SECONDS
        ):
            cached = _cache['dates']
            return {code: cached[code] for code in wanted if code in cached}

    starts = known_starts or {}
    dates: Dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {
            pool.submit(_fetch_one, code, starts.get(code, '')): code
            for code in wanted
        }
        for future in futures:
            code = futures[future]
            try:
                _code, day = future.result()
            except Exception:  # noqa: BLE001
                continue
            if day:
                dates[code] = day

    with _cache_lock:
        _cache['at'] = time.monotonic()
        _cache['dates'] = dict(dates)

    logger.info("[ETF上市日] 查询 %d 只，得到 %d 只的首个交易日", len(wanted), len(dates))
    return dates


def reset_cache() -> None:
    with _cache_lock:
        _cache['at'] = 0.0
        _cache['dates'] = {}


# 后台采集状态：接口不能被 1714 次网络请求卡住，所以采集放到后台线程，
# 接口只读已经拿到的结果。
_state_lock = threading.Lock()
_state: Dict[str, object] = {
    'running': False,
    'total': 0,
    'done': 0,
    'started_at': 0.0,
    'error': '',
}


def collection_status() -> Dict[str, object]:
    """后台采集进度，供界面显示「正在统计上市日」。"""
    with _state_lock:
        return dict(_state)


def _run_collection(codes: List[str], known_starts: Dict[str, str]) -> None:
    total = len(codes)
    with _state_lock:
        _state.update({
            'running': True, 'total': total, 'done': 0,
            'started_at': time.time(), 'error': '',
        })
    try:
        dates = fetch_listing_dates(codes, known_starts=known_starts)
        with _state_lock:
            _state['done'] = len(dates)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[ETF上市日] 后台采集失败: %s", exc)
        with _state_lock:
            _state['error'] = str(exc)
    finally:
        with _state_lock:
            _state['running'] = False


def start_collection(codes: Iterable[str], known_starts: Optional[Dict[str, str]] = None) -> bool:
    """在后台线程里采集上市日。已有采集在跑或已有结果时返回 False。"""
    wanted = [str(code).strip() for code in codes if str(code or '').strip()]
    if not wanted:
        return False
    with _cache_lock:
        fresh = (
            _cache['dates']
            and time.monotonic() - _cache['at'] < CACHE_TTL_SECONDS
        )
    if fresh:
        return False
    with _state_lock:
        if _state['running']:
            return False
    thread = threading.Thread(
        target=_run_collection,
        args=(wanted, known_starts or {}),
        daemon=True,
        name='etf-listing-dates',
    )
    thread.start()
    return True
