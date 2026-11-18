#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据抓取接口模块
提供统一的数据抓取接口，支持调用各种版本的数据源接口

设计要点：对外主要暴露 AkshareFetcher / DataFetchFactory，内部统一做
重试（_retry_wrapper）与多数据源降级（见 fetch_stock_daily）；抓取失败
最终统一抛 DataFetchError。
"""

import logging
import multiprocessing
import random
import re
import threading
import time
from datetime import datetime, date as date_type
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Optional, Tuple, Union
import pandas as pd
from global_config.utils import make_symbol
from sina_fetch_entry import fetch_sina_daily
from stocks.security_codes import is_a_share_code
logger = logging.getLogger(__name__)
# 进程级全局锁：_call_with_requests_timeout 会临时替换 akshare 模块内的
# requests.get，该替换是全局状态，必须串行化，否则并发抓取会互相覆盖补丁。
_REQUESTS_TIMEOUT_PATCH_LOCK = threading.Lock()
# 数据源名称到日志短名的映射，日志里用短名避免刷屏
_SOURCE_LOG_NAMES = {
    "stock_zh_a_daily": "daily",
    "stock_zh_a_hist": "hist",
    "stock_zh_a_hist_tx": "tx",
}
# 随机排序时各数据源被排到首位的相对权重：数值越小越不容易被先尝试，
# 用于把偶发偏慢的接口排到后面（各源含义见 fetch_stock_daily 的 sources）。
_SOURCE_FIRST_WEIGHTS = {
    "stock_zh_a_daily": 8,
    "stock_zh_a_hist": 2,
    "stock_zh_a_hist_tx": 1,
}
# 「可信源」：确认自己能对「区间内确实没有成交」给出正确空结果的源。
#
# 背景：降级链里各源的失败语义不同——东财（stock_zh_a_hist）不可达时是
# 抛异常，新浪/腾讯是返回空表。于是同一只票可能出现「新浪空 + 腾讯空 +
# 东财报错」，既像真停牌，也像数据源集体失灵。仅凭「空表」就判无数据，
# 会重演 2026-10-29 事故：当时新浪对正常在市股票 301176 也返回空表，
# 若东财恰好同时报错，1052 只股票的当日行情就会被静默记成「成功」而漏数。
#
# 腾讯源（stock_zh_a_hist_tx）不走 py_mini_racer/V8，实测能正确区分两种
# 情况：真停牌返回空、正常在市返回数据。因此只有当至少一个可信源明确
# 返回空，才认定「区间内确实没有成交」；否则维持报错，让任务失败重试。
_TRUSTED_EMPTY_SOURCES = frozenset({"stock_zh_a_hist_tx"})
# 进程递归状态异常标记：_retry_wrapper 捕获 RecursionError 快速失败时写入
# 错误文案，QueueUpdateTask 熔断时据此区分「环境异常需重启进程」与「数据源
# 故障」——2026-10-28 故障里进程状态损坏被误报成数据源故障，带偏了排查方向。
ENVIRONMENT_BROKEN_MARKER = "进程递归状态异常"
# 中证/新浪的指数成份接口对「不支持该指数代码」返回的是 HTML/空页，最终表现为
# 确定的解析异常而不是 HTTP 故障。这类指数没有可抓成份，不应累计数据源熔断。
_PERMANENT_INDEX_PARSE_ERRORS = (
    "Excel file format cannot be determined",
    "'NoneType' object has no attribute 'find'",
    "No tables found",
    "404 Client Error",
)
# 网络类瞬时故障：多半是并发/限流触发，多线程按同一节奏重试只会继续压同一台
# 主机。命中时给更高的起步退避与封顶（见 _retry_wrapper）。
_NETWORK_RETRY_MARKERS = (
    "RemoteDisconnected",
    "SSLEOFError",
    "EOF occurred in violation of protocol",
    "Max retries exceeded",
    "Connection reset",
    "Connection aborted",
    "Read timed out",
)
# 新浪日线子进程的墙钟超时（秒）：覆盖子进程内 import/抓取/V8 解密 +
# 结果 pickle 回传全链路（含在池任务队列里的排队等待）。超时后整池
# 重建，本次调用按抓取失败处理（走重试与东财源降级），队列线程不悬挂。
_SINA_SUBPROCESS_TIMEOUT = 30.0
# 新浪抓取池（spawn 子进程）参数。worker 数权衡吞吐与内存：每个 worker
# 是加载了 akshare/pandas 的完整解释器（数百 MB）；队列有 10 个消费线程，
# 池小了任务会在池内排队（超时含排队时间），太大会吃内存。可按机器调。
_SINA_POOL_SIZE = 4
# 单 worker 处理这么多任务后轮换重启：防 V8/ctypes 泄漏在子进程里长期
# 累积（正是 2026-10-28 故障的根源），轮换后状态彻底清零。
_SINA_POOL_MAX_TASKS = 300
# 懒初始化的进程池句柄：首次新浪抓取时才创建，避免 Django 启动期就
# 拉起一串子进程。
_SINA_POOL = None
_SINA_POOL_LOCK = threading.Lock()


def normalize_daily_frame(
    frame: pd.DataFrame,
    source: str,
    code: str = None,
) -> pd.DataFrame:
    """Convert supported AkShare daily providers to stockdata's canonical units.

    Sina reports volume in shares and turnover as a ratio. Eastmoney's historical
    endpoint and Tencent report volume in lots (except STAR Market 688/689,
    where Tencent reports shares), turnover in percentage points, and Tencent
    reports amount in ten-thousand yuan. Normalize every provider before
    fallback can mix rows from different sources.
    """
    if source not in _SOURCE_LOG_NAMES:
        raise ValueError(f"未知日线数据源: {source}")
    if frame is None:
        return pd.DataFrame()

    normalized = frame.copy()
    if source == "stock_zh_a_hist":
        normalized = normalized.rename(columns={
            "日期": "date",
            "开盘": "open",
            "收盘": "close",
            "最高": "high",
            "最低": "low",
            "成交量": "volume",
            "成交额": "amount",
            "换手率": "turnover",
        })
        if "volume" in normalized:
            normalized["volume"] = pd.to_numeric(normalized["volume"], errors="coerce") * 100
        if "turnover" in normalized:
            normalized["turnover"] = pd.to_numeric(normalized["turnover"], errors="coerce") / 100
    elif source == "stock_zh_a_hist_tx":
        if not code:
            raise ValueError("腾讯日线归一化必须提供股票代码")
        if "volume" in normalized:
            volume_factor = 1 if str(code).startswith(("688", "689")) else 100
            normalized["volume"] = (
                pd.to_numeric(normalized["volume"], errors="coerce") * volume_factor
            )
        if "turnover" in normalized:
            normalized["turnover"] = pd.to_numeric(normalized["turnover"], errors="coerce") / 100
        if "amount" in normalized:
            normalized["amount"] = pd.to_numeric(normalized["amount"], errors="coerce") * 10_000
    return normalized


def _parse_tencent_daily_rows(rows: List[List[Any]]) -> pd.DataFrame:
    """Parse Tencent's positional daily rows before unit normalization."""
    columns = [
        "date", "open", "close", "high", "low",
        "volume", "turnover", "amount",
    ]
    if not rows:
        return pd.DataFrame(columns=columns)

    records = []
    for index, row in enumerate(rows):
        if not isinstance(row, (list, tuple)) or len(row) < 9:
            raise ValueError(f"腾讯日线第 {index} 行字段不足")
        try:
            records.append({
                "date": row[0],
                "open": float(row[1]),
                "close": float(row[2]),
                "high": float(row[3]),
                "low": float(row[4]),
                "volume": float(row[5]),
                "turnover": float(row[7]),
                "amount": float(row[8]),
            })
        except (TypeError, ValueError) as exc:
            raise ValueError(f"腾讯日线第 {index} 行包含非数值字段") from exc
    return pd.DataFrame.from_records(records, columns=columns)


def _fetch_tencent_daily(
    symbol: str,
    start_date: str,
    end_date: str,
    adjust: str = "",
    timeout: float = 12,
) -> pd.DataFrame:
    """Fetch Tencent daily rows, preserving volume, turnover and amount fields."""
    import requests
    from akshare.utils import demjson

    url = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
    start_year = int(start_date[:4])
    end_year = int(end_date[:4])
    raw_rows = []
    for year in range(start_year, end_year + 1):
        params = {
            "_var": f"kline_day{adjust}{year}",
            "param": f"{symbol},day,{year}-01-01,{year + 1}-12-31,640,{adjust}",
            "r": "0.8205512681390605",
        }
        response = requests.get(url, params=params, timeout=timeout)
        response.raise_for_status()
        text = response.text
        payload_start = text.find("={")
        if payload_start < 0:
            raise ValueError("腾讯日线接口返回格式异常")
        payload = demjson.decode(text[payload_start + 1:])
        symbol_data = payload.get("data", {}).get(symbol, {})
        if adjust:
            data_key = f"{adjust}day"
        else:
            data_key = "day"
        raw_rows.extend(symbol_data.get(data_key, []))

    parsed = _parse_tencent_daily_rows(raw_rows)
    if parsed.empty:
        return parsed
    parsed["date"] = pd.to_datetime(parsed["date"], errors="raise").dt.date
    parsed = parsed.drop_duplicates(subset=["date"], keep="last")
    start = pd.Timestamp(start_date).date()
    end = pd.Timestamp(end_date).date()
    parsed = parsed[(parsed["date"] >= start) & (parsed["date"] <= end)]
    return parsed.sort_values("date").reset_index(drop=True)


def _tencent_kline_rows(
    symbol: str,
    adjust: str,
    start_date: str,
    end_date: str,
    count: int = 2000,
    timeout: float = 12,
) -> Tuple[List[List[Any]], Optional[str]]:
    """读取腾讯 K 线原始行；返回行情行和该证券的首个可用日期。"""
    import requests
    from akshare.utils import demjson

    url = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
    params = {
        "_var": f"kline_day{adjust}{start_date[:4]}",
        "param": f"{symbol},day,{start_date},{end_date},{count},{adjust}",
        "r": "0.8205512681390605",
    }
    response = requests.get(url, params=params, timeout=timeout)
    response.raise_for_status()
    text = response.text
    payload_start = text.find("={")
    if payload_start < 0:
        raise ValueError("腾讯复权因子接口返回格式异常")
    payload = demjson.decode(text[payload_start + 1:])
    symbol_data = payload.get("data", {}).get(symbol, {})
    key = f"{adjust}day" if adjust else "day"
    rows = symbol_data.get(key, [])
    if not isinstance(rows, list):
        raise ValueError(f"腾讯复权因子接口 {key} 字段格式异常")
    return rows, symbol_data.get("fsStartDate")


def _fetch_tencent_adjust_factor_rows(
    symbol: str,
    start_date: str,
    end_date: str,
    timeout: float = 12,
) -> List[List[Any]]:
    """分页抓取腾讯不复权日线，公司行为附在每行第 7 个字段。"""
    rows: List[List[Any]] = []
    upper = end_date
    for _ in range(20):
        page, fs_start = _tencent_kline_rows(
            symbol, "", start_date, upper, count=2000, timeout=timeout
        )
        if not page:
            break
        rows.extend(page)
        dated = [row[0] for row in page if isinstance(row, (list, tuple)) and row]
        if not dated or len(page) < 2000:
            break
        first_date = min(dated)
        if fs_start and first_date <= fs_start:
            break
        previous_end = (pd.Timestamp(first_date) - pd.Timedelta(days=1)).date().isoformat()
        if previous_end >= upper:
            break
        upper = previous_end
    return rows


def _build_tencent_adjust_factor_frame(
    rows: List[List[Any]],
    adjust: str,
) -> pd.DataFrame:
    """由腾讯公司行为构造与新浪口径一致的乘法分段复权因子。

    腾讯的 qfq/hfq 价格使用加减法，不能直接逐日相除；本函数只读取原始
    收盘价和除权除息元数据。现金分红按
    ``previous_close / (previous_close - cash_per_share)`` 连乘，得到后复权
    因子；前复权因子为 ``latest_hfq / current_hfq``。这与新浪现金分红因子
    的口径一致，并避免复权价按分取整造成的误差。
    """
    if adjust not in ("qfq-factor", "hfq-factor"):
        raise ValueError(f"不支持的复权因子类型: {adjust}")

    by_date = {}
    for index, row in enumerate(rows):
        if not isinstance(row, (list, tuple)) or len(row) < 7:
            raise DataFetchError(f"腾讯复权因子第 {index} 行字段不足")
        day = str(row[0])
        try:
            close = Decimal(str(row[2]))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise DataFetchError(f"腾讯复权因子第 {index} 行收盘价无效") from exc
        event = row[6] if isinstance(row[6], dict) else {}
        previous = by_date.get(day)
        if previous is not None and previous[1] != event:
            raise DataFetchError(f"腾讯复权因子 {day} 的公司行为冲突")
        by_date[day] = (close, event)

    if not by_date:
        raise DataFetchError("腾讯未返回可用于构造复权因子的行情")

    ordered = sorted(by_date.items())
    event_rows = [(day, event) for day, (_close, event) in ordered if event]
    allowed_keys = {"nd", "fh_sh", "djr", "cqr", "FHcontent"}
    cumulative = Decimal("1")
    changes = []
    for day, event in event_rows:
        unsupported = set(event) - allowed_keys
        raw_cash = str(event.get("fh_sh") or "").strip()
        if unsupported or not raw_cash:
            raise DataFetchError(f"腾讯复权因子 {day} 包含不支持的公司行为: {sorted(unsupported)}")
        try:
            cash_per_share = Decimal(raw_cash) / Decimal("10")
        except InvalidOperation as exc:
            raise DataFetchError(f"腾讯复权因子 {day} 的每股现金分红无效") from exc
        if cash_per_share <= 0:
            raise DataFetchError(f"腾讯复权因子 {day} 的每股现金分红必须为正数")

        previous = [item for item in ordered if item[0] < day]
        if not previous:
            raise DataFetchError(f"腾讯复权因子 {day} 缺少除权前收盘价")
        previous_close = previous[-1][1][0]
        if previous_close <= cash_per_share:
            raise DataFetchError(f"腾讯复权因子 {day} 的除权前收盘价无效")
        cumulative *= previous_close / (previous_close - cash_per_share)
        changes.append((day, cumulative))

    if not changes:
        raise DataFetchError("腾讯未返回现金分红公司行为，无法验证复权因子")

    latest = changes[-1][1]
    factor_rows = [("1900-01-01", Decimal("1") if adjust == "hfq-factor" else latest)]
    for day, value in changes:
        factor = value if adjust == "hfq-factor" else latest / value
        factor_rows.append((day, factor))
    return pd.DataFrame({
        "日期": [item[0] for item in factor_rows],
        "复权因子": [float(item[1]) for item in factor_rows],
    })


def _fetch_tencent_adjust_factor(
    code: str,
    adjust: str,
    timeout: float = 12,
) -> pd.DataFrame:
    """新浪因子缺失时，从腾讯公司行为构造可审计的现金分红因子。"""
    end_date = date_type.today().isoformat()
    rows = _fetch_tencent_adjust_factor_rows(
        make_symbol(code), "1990-01-01", end_date, timeout=timeout
    )
    return _build_tencent_adjust_factor_frame(rows, adjust)


class DataFetchError(Exception):
    """数据抓取异常类"""


def format_fetch_error(exc: Exception, max_length: int = 240) -> str:
    """把第三方请求异常压缩成适合业务日志的一行摘要。"""
    text = str(exc or "").strip()
    if " error=" in text:
        text = text.rsplit(" error=", 1)[-1].strip()
    for prefix in ("数据抓取失败: ", "获取股票"):
        if prefix != "获取股票" and text.startswith(prefix):
            text = text[len(prefix):].strip()

    if "ProxyError" in text:
        host_match = re.search(r"host='([^']+)'", text)
        host = host_match.group(1) if host_match else "远端接口"
        reason = "代理连接失败"
        if "Cannot connect to proxy" in text:
            reason += ": Cannot connect to proxy"
        if "Remote end closed connection without response" in text:
            reason += "，远端无响应"
        return f"{host} {reason}"

    if "No value to decode" in text:
        return "接口返回空内容或非JSON: No value to decode"

    # 去掉 URL 上的查询串（可能含 token 等敏感参数），只保留 ?... 占位
    text = re.sub(r"(https?://[^?\s)]+)\?[^\s)]+", r"\1?...", text)
    text = re.sub(r"(url: /[^?\s)]+)\?[^\s)]+", r"\1?...", text)
    text = re.sub(r"\s+", " ", text)
    if len(text) > max_length:
        return text[:max_length - 3] + "..."
    return text


def format_source_name(source_name: str) -> str:
    return _SOURCE_LOG_NAMES.get(source_name, source_name)


def weighted_source_order(sources):
    """Build a weighted random order so slow sources are less likely to be first."""
    # 每轮按剩余数据源的权重无放回抽样：权重只影响排在首位的概率，不改变集合
    remaining = list(sources)
    ordered = []
    while remaining:
        weights = [_SOURCE_FIRST_WEIGHTS.get(source_name, 1) for source_name, _, _ in remaining]
        selected = random.choices(range(len(remaining)), weights=weights, k=1)[0]
        ordered.append(remaining.pop(selected))
    return ordered


def _get_sina_pool():
    """获取（或首次创建）新浪抓取的 spawn 子进程池。"""
    global _SINA_POOL
    with _SINA_POOL_LOCK:
        if _SINA_POOL is None:
            ctx = multiprocessing.get_context("spawn")
            _SINA_POOL = ctx.Pool(
                processes=_SINA_POOL_SIZE,
                maxtasksperchild=_SINA_POOL_MAX_TASKS,
            )
        return _SINA_POOL


def _reset_sina_pool(dead_pool):
    """废弃并终止一个怀疑已不健康的池；期间别的线程若已重建则不动新池。"""
    global _SINA_POOL
    with _SINA_POOL_LOCK:
        if _SINA_POOL is not dead_pool:
            return  # 已被其他线程重建，不要误杀新池
        _SINA_POOL = None
    try:
        dead_pool.terminate()
        dead_pool.join()
    except Exception:  # noqa: BLE001 —— 清理失败不影响后续重建
        pass


def _fetch_sina_daily_isolated(**kwargs) -> pd.DataFrame:
    """在 spawn 子进程池里执行 akshare 新浪日线抓取（stock_zh_a_daily）。

    背景（2026-10-28 故障复盘）：stock_zh_a_daily 每次调用都新建
    py_mini_racer（ctypes 内嵌 V8）实例解密新浪数据，长驻 worker 进程
    跑过上千次后出现解释器递归深度被耗尽、此后所有抓取（含不走 V8 的
    东财源和复权因子链路）瞬间 RecursionError 的进程级故障，重启进程
    才恢复。把该链路隔离进子进程后，V8/ctypes 的任何状态污染都留在
    子进程里，随 worker 轮换/销毁，不会再累积到 Django/队列进程。

    为什么是 spawn 池而不是 fork：实测 fork 出的子进程里初始化 V8 直接
    SIGSEGV（V8 不支持 fork 后初始化），只能用全新解释器；入口函数放在
    零依赖模块 sina_fetch_entry 里，spawn 按 pickle 引用 import 它，
    不会把整条 Django import 链拖进子进程。

    容错语义：
    - worker 崩溃：mp.Pool 自动补充新 worker，但崩溃时正在执行的任务结果
      永远不会回来，由下方墙钟超时兜底；
    - 超时/hang：整池 terminate 重建，本次调用抛 DataFetchError，交由
      _retry_wrapper 重试与 stock_zh_a_hist 降级；
    - 子进程内的抓取异常经 pickle 原样传回，按普通抓取失败处理。
    """
    pool = _get_sina_pool()
    try:
        result = pool.apply_async(fetch_sina_daily, (kwargs,))
        return result.get(timeout=_SINA_SUBPROCESS_TIMEOUT)
    except multiprocessing.TimeoutError:
        _reset_sina_pool(pool)
        raise DataFetchError(
            f"新浪子进程抓取超时(>{_SINA_SUBPROCESS_TIMEOUT:.0f}s)，已重建抓取池"
        )


class DataFetcher:
    """数据抓取器基类"""

    def __init__(self, max_retries: int = 3, retry_delay: float = 1.0):
        """
        初始化数据抓取器

        Args:
            max_retries: 最大重试次数
            retry_delay: 重试间隔（秒）
        """
        self.max_retries = max_retries
        self.retry_delay = retry_delay

    def _retry_wrapper(self, func, *args, _retry_context: str = "", _log_final: bool = True, **kwargs):
        """
        重试包装器，处理接口调用的重试逻辑

        Args:
            func: 要调用的函数
            *args: 位置参数
            _retry_context: 日志前缀，标识本次重试的业务上下文（如 code/日期区间）
            _log_final: 是否在耗尽重试后打 warning；调用方自行汇总日志时可置 False
            **kwargs: 关键字参数

        Returns:
            函数调用结果

        Raises:
            DataFetchError: 达到最大重试次数后仍失败
        """
        retries = 0
        last_exception = None

        # 循环条件为 <=，故最多尝试 max_retries + 1 次；每次失败先 sleep 再重试
        while retries <= self.max_retries:
            try:
                result = func(*args, **kwargs)
                return result
            except RecursionError as recursion_error:
                # 递归爆栈是解释器/线程状态被污染的信号（2026-10-28 故障：
                # 长驻 worker 里所有抓取瞬间 RecursionError，重启进程才恢复）。
                # 这种确定性故障重试必然同样失败，还会让每条任务白等重试
                # sleep；直接快速失败，并带专用标记供熔断文案区分「环境异常
                # 需重启进程」与「数据源故障」。
                raise DataFetchError(
                    f"{ENVIRONMENT_BROKEN_MARKER}(建议重启后端进程): "
                    f"{format_fetch_error(recursion_error)}"
                ) from recursion_error
            except Exception as e:
                last_exception = e
                retries += 1
                if retries <= self.max_retries:
                    logger.debug(
                        "%s调用失败，%d/%d次重试: %s",
                        f"{_retry_context} " if _retry_context else "",
                        retries,
                        self.max_retries,
                        format_fetch_error(e, max_length=180),
                    )
                    # 指数退避 + 抖动：东财/新浪的 RemoteDisconnected、SSLEOFError
                    # 基本都是并发触发的限流，固定 1 秒重试等于继续压同一个目标。
                    # 网络类故障从 2 秒起步、封顶 12 秒；其余保持 8 秒封顶。
                    # 2026-11-07 那 4 条新浪 SSL 断连就是零延迟 10 线程打出来的。
                    network_fault = any(
                        marker in str(e) for marker in _NETWORK_RETRY_MARKERS
                    )
                    base_delay = max(self.retry_delay, 2.0) if network_fault else self.retry_delay
                    cap = 12.0 if network_fault else 8.0
                    backoff = min(base_delay * (2 ** (retries - 1)), cap)
                    time.sleep(backoff + random.uniform(0, 0.4))
                else:
                    if _log_final:
                        logger.warning(
                            "%s达到最大重试次数: %s",
                            f"{_retry_context} " if _retry_context else "",
                            format_fetch_error(e),
                        )

        raise DataFetchError(f"数据抓取失败: {format_fetch_error(last_exception)}")


class AkshareFetcher(DataFetcher):
    """
    Akshare数据源抓取器
    支持调用不同版本的akshare接口
    """

    def __init__(self, max_retries: int = 3, retry_delay: float = 1.0, ak=None):
        """
        初始化Akshare抓取器

        Args:
            max_retries: 最大重试次数
            retry_delay: 重试间隔（秒）
            ak: 已初始化的akshare实例，如果为None则尝试导入
        """
        super().__init__(max_retries, retry_delay)
        self.ak = ak
        # 本次抓取是否由「可信源确认区间内无成交」得出。
        # 调用方据此区分「这只票确实没成交（停牌/退市，正常跳过）」与
        # 「数据源集体失灵（必须失败重试，否则会静默漏数）」。2026-11-02
        # 实测 38 只停牌股在东财整体不可达时会被误判成失败，靠这个标记放行。
        self.no_trade_confirmed = False

        # 如果没有提供ak实例，尝试导入
        if self.ak is None:
            try:
                import akshare as ak
                self.ak = ak
                logger.debug("成功导入akshare库")
            except ImportError:
                logger.error("无法导入akshare库")
                self.ak = None

    def is_available(self) -> bool:
        """
        检查数据源是否可用

        Returns:
            bool: 数据源是否可用
        """
        return self.ak is not None

    def _call_with_requests_timeout(self, func, timeout: float = 12, **kwargs):
        """
        部分 akshare 接口没有暴露 timeout 参数；这里只在本次调用期间
        给该函数模块内的 requests.get 加默认 timeout，避免队列线程长时间卡死。

        注意：这是对 func 所在模块全局 requests.get 的临时改写（进程级副作用），
        必须持有 _REQUESTS_TIMEOUT_PATCH_LOCK 串行执行；仅当调用方未显式传
        timeout 时才注入默认值。若该函数模块没有 requests.get 则直接透传调用。
        """
        requests_module = getattr(func, "__globals__", {}).get("requests")
        if requests_module is None or not hasattr(requests_module, "get"):
            return func(**kwargs)

        original_get = requests_module.get

        def get_with_timeout(*args, **request_kwargs):
            request_kwargs.setdefault("timeout", timeout)
            return original_get(*args, **request_kwargs)

        with _REQUESTS_TIMEOUT_PATCH_LOCK:
            requests_module.get = get_with_timeout
            try:
                return func(**kwargs)
            finally:
                requests_module.get = original_get

    def get_all_indices(self) -> List[Dict[str, Any]]:
        """
        获取所有指数列表

        Returns:
            List[Dict[str, Any]]: 指数列表，包含指数代码和名称等信息
        """
        if not self.is_available():
            logger.error("akshare不可用，无法获取指数列表")
            return []

        # 不同来源返回的列名不一致，这里按候选列名依次兜底解析代码/名称并按代码去重
        def parse_indices(dataframe):
            if dataframe is None or dataframe.empty:
                return []

            indices = []
            seen_codes = set()
            for _, row in dataframe.iterrows():
                code = None
                name = None
                for key in ['代码', '证券代码', '指数代码', 'symbol', 'code', 'index_code']:
                    if key in row and pd.notna(row[key]) and str(row[key]).strip():
                        code = str(row[key]).strip()
                        break
                for key in ['名称', '证券简称', '指数名称', 'name', 'index_name', 'display_name']:
                    if key in row and pd.notna(row[key]) and str(row[key]).strip():
                        name = str(row[key]).strip()
                        break
                if code and code not in seen_codes:
                    seen_codes.add(code)
                    indices.append({'code': code, 'name': name or code})
            return indices

        try:
            logger.info("开始获取所有指数列表")
            try:
                # 聚宽接口目前偶发返回无表格页面，优先保留原始来源。
                df = self._retry_wrapper(self.ak.index_stock_info)
                indices = parse_indices(df)
                if indices:
                    logger.info("成功获取所有指数列表，共%d个指数", len(indices))
                    return indices
            except Exception as primary_error:
                logger.warning("聚宽指数列表接口不可用，准备切换东方财富来源: %s", format_fetch_error(primary_error))

            # 备用来源不依赖 HTML 表格，按指数分类合并并去重。
            fallback_indices = []
            fallback_symbols = ['沪深重要指数', '中证系列指数', '上证系列指数', '深证系列指数']
            for symbol in fallback_symbols:
                try:
                    fallback_df = self._retry_wrapper(
                        lambda **kwargs: self._call_with_requests_timeout(
                            self.ak.stock_zh_index_spot_em,
                            timeout=12,
                            **kwargs,
                        ),
                        symbol=symbol,
                        _retry_context=f"东方财富指数列表 {symbol}",
                    )
                    fallback_indices.extend(parse_indices(fallback_df))
                except Exception as fallback_error:
                    logger.warning("东方财富指数列表分类%s获取失败: %s", symbol, format_fetch_error(fallback_error))

            unique_indices = []
            seen_codes = set()
            for index_info in fallback_indices:
                if index_info['code'] not in seen_codes:
                    seen_codes.add(index_info['code'])
                    unique_indices.append(index_info)

            if unique_indices:
                logger.info("通过东方财富备用来源获取指数列表，共%d个指数", len(unique_indices))
                return unique_indices
            raise DataFetchError("指数列表接口均不可用")
        except Exception as e:
            logger.error(f"获取所有指数列表失败: {format_fetch_error(e)}")
            return []

    def fetch_index_stock_cons(self, symbol: str = "000300") -> List[Dict[str, Any]]:
        """
        获取指数成分股

        Args:
            symbol: 指数代码，默认为"000300"（沪深300指数）

        Returns:
            List[Dict[str, Any]]: 指数成分股列表，包含股票代码和名称等信息
        """
        rows, _failure_kind, _error = self.fetch_index_stock_cons_with_status(symbol)
        return rows

    def fetch_index_stock_cons_with_status(
        self, symbol: str = "000300"
    ) -> Tuple[List[Dict[str, Any]], Optional[str], str]:
        """获取指数成份股，同时区分「无成份」与「数据源故障」。

        中证主源对大量非成份指数返回空表或抛格式异常；新浪备用源对这类代码
        也可能抛解析异常。两个源都没正常返回有效代码时，视为该指数永久无成份，
        不累计数据源故障熔断；至少一个源抛异常且另一源无有效数据时，视为源故障，
        保留可重试语义。所有错误信息都带上真实指数代码，避免队列按全表最近错误
        取到无关任务的原因。
        """
        if not self.is_available():
            message = f"指数 {symbol} 成份数据源不可用: akshare 未安装"
            logger.error(message)
            return [], "SOURCE_ERROR", message

        logger.info("开始获取指数%s的成分股", symbol)
        frames = []
        errors = []

        # 两个来源独立尝试，主源正常空表也必须回退；单个来源明确空表不是故障。
        for source_name, func in (
            ("csindex", self.ak.index_stock_cons_csindex),
            ("sina", self.ak.index_stock_cons),
        ):
            try:
                logger.info("尝试使用%s获取指数%s的成分股", source_name, symbol)
                frame = self._retry_wrapper(
                    func,
                    symbol=symbol,
                    _retry_context=f"指数 {symbol} {source_name}",
                    _log_final=False,
                )
                frames.append(frame)
            except Exception as exc:
                message = f"指数 {symbol} {source_name}: {format_fetch_error(exc)}"
                errors.append(message)
                logger.warning("获取指数%s的成分股失败: %s", symbol, message)

        index_stocks = []
        for frame in frames:
            if frame is None or getattr(frame, "empty", True):
                continue
            for _, row in frame.iterrows():
                code = None
                name = None
                for key in ['代码', '证券代码', 'A股代码', '股票代码', '成分券代码', 'symbol', 'code', '品种代码']:
                    value = row.get(key)
                    if value and str(value).strip() and str(value).strip().lower() != 'nan':
                        code = str(value).strip()
                        break
                for key in ['名称', '证券简称', 'A股简称', '股票简称', '成分券名称', 'name', '品种名称']:
                    value = row.get(key)
                    if value and str(value).strip() and str(value).strip().lower() != 'nan':
                        name = str(value).strip()
                        break
                if code:
                    index_stocks.append({'code': code, 'name': name or code})

        if index_stocks:
            logger.info("成功获取指数%s的成分股，共%d只", symbol, len(index_stocks))
            return index_stocks, None, ""

        transient_errors = [
            message for message in errors
            if not any(marker in message for marker in _PERMANENT_INDEX_PARSE_ERRORS)
        ]
        if transient_errors:
            message = f"指数 {symbol} 成份数据源异常: " + " | ".join(transient_errors)
            return [], "SOURCE_ERROR", message

        if errors:
            message = f"指数 {symbol} 无有效成份股数据: " + " | ".join(errors)
        else:
            message = f"指数 {symbol} 无有效成份股数据"
        logger.warning(message)
        return [], "NO_COMPONENTS", message

    def fetch_all_stock_basic_info(self) -> List[Dict[str, Any]]:
        """
        获取所有市场（SH/SZ/BJ）的股票基础信息

        Returns:
            List[Dict[str, Any]]: 股票基础信息列表
        """
        if not self.is_available():
            logger.error("akshare不可用，无法获取股票基础信息")
            return []

        stock_info_list = []
        dfs = []

        try:
            # 获取上海市场股票信息。akshare 的 stock_info_sh_name_code 默认只
            # 返回“主板A股”，科创板必须显式请求；两个板块独立容错，任一接口
            # 故障不能把另一个板块一起丢掉。
            for board, label in (('主板A股', '上海主板'), ('科创板', '科创板')):
                try:
                    df = self._retry_wrapper(
                        self.ak.stock_info_sh_name_code,
                        symbol=board,
                    )
                    dfs.append(('SH', df))
                    logger.info("成功获取%s股票信息", label)
                except Exception as e:
                    logger.error("获取%s股票信息失败: %s", label, str(e))

            # 获取深圳市场股票信息
            try:
                dfs.append(('SZ', self._retry_wrapper(self.ak.stock_info_sz_name_code)))
                logger.info("成功获取深圳市场股票信息")
            except Exception as e:
                logger.error(f"获取深圳市场股票信息失败: {str(e)}")

            # 获取北京市场股票信息
            try:
                dfs.append(('BJ', self._retry_wrapper(self.ak.stock_info_bj_name_code)))
                logger.info("成功获取北京市场股票信息")
            except Exception as e:
                logger.error(f"获取北京市场股票信息失败: {str(e)}")

            # 处理获取到的数据。上游板块接口可能重叠或重复返回同一证券，按
            # 市场和代码去重，避免基础表出现重复行。
            seen = set()
            for market, df in dfs:
                if df is None or df.empty:
                    continue

                for _, r in df.iterrows():
                    code = None
                    # 尝试从不同的列名中获取股票代码
                    for key in ['代码', '证券代码', 'A股代码', '股票代码']:
                        v = r.get(key)
                        if v:
                            code = str(v).strip()
                            break

                    if not code:
                        continue
                    if not is_a_share_code(code, market):
                        logger.warning("股票基础信息源返回非 A 股代码，已拒绝: %s/%s", market, code)
                        continue
                    key = (market, code)
                    if key in seen:
                        continue
                    seen.add(key)

                    name = None
                    # 尝试从不同的列名中获取股票名称
                    for key in ['证券简称', 'A股简称', '股票简称']:
                        v = r.get(key)
                        if v:
                            name = str(v).strip()
                            break

                    company_name = None
                    # 尝试从不同的列名中获取公司名称
                    for key in ['公司名称', '公司全称', '企业名称', '证券简称', 'A股简称']:
                        v = r.get(key)
                        if v:
                            company_name = str(v).strip()
                            break

                    listing_date = None
                    # 尝试从不同的列名中获取上市日期
                    for key in ['上市日期', '上市时间', 'A股上市日期']:
                        v = r.get(key)
                        if v:
                            try:
                                listing_date = str(v).strip()

                            except Exception as e:
                                logger.warning(f"解析上市日期失败 {v}: {str(e)}")
                                listing_date = None
                            break

                    # 构建股票信息字典
                    stock_info = {
                        'code': code,
                        'name': name or code,
                        'company_name': company_name or name or code,
                        'market': market,
                        'listing_date': str(listing_date)
                    }
                    stock_info_list.append(stock_info)

            logger.info(f"共获取到 {len(stock_info_list)} 条股票基础信息")
            return stock_info_list

        except Exception as e:
            logger.error(f"获取股票基础信息时发生错误: {str(e)}")
            return []

    def fetch_stock_daily(self, code: str, start_date: str, end_date: str,
                          adjust: str = "", source: str = None,
                          prefer_source: str = None) -> pd.DataFrame:
        """
        获取股票日K线数据

        Args:
            code: 股票代码
            start_date: 开始日期，格式如'2023-01-01'
            end_date: 结束日期，格式如'2023-12-31'
            adjust: 复权类型，可选值：'qfq'(前复权), 'hfq'(后复权), None(不复权)
            source: 指定唯一数据源（'stock_zh_a_daily'/'stock_zh_a_hist'），
                None 时按权重随机排序后依次降级尝试
            prefer_source: 把指定数据源排到降级链首位，其余源保留兜底。
                用于巡检生成的补数任务：待补的常常正是新浪源漏采的历史日线
                （如 1993-10-11），必须让东财先取；但东财整体不可达时
                （2026-11-02 曾出现 push2his 故障）仍要有其它源兜底，
                否则补数任务会直接失败重试把队列拖到熔断。
                与 source 互斥：source 是「只用这一个」，prefer_source 是「先用这个」。
        副作用：成功后把实际命中的数据源名写入 self.last_daily_source；
        当「可信源确认区间内无成交、其余源报错」而按无数据返回时，把
        self.no_trade_confirmed 置为 True，供调用方区分停牌与数据源故障。

        Returns:
            pd.DataFrame: 股票日K线数据

        Raises:
            DataFetchError: 数据抓取失败
        """
        if not self.is_available():
            raise DataFetchError("akshare不可用")

        try:
            sources = [
                (
                    "stock_zh_a_daily",
                    # 新浪源放进 spawn 子进程池执行：stock_zh_a_daily 每次调用
                    # 都新建 py_mini_racer（内嵌 V8）实例，长跑曾把 worker
                    # 进程的递归状态搞坏（2026-10-28，重启进程才恢复）；隔离
                    # 后污染随子进程销毁。超时由池的墙钟超时兜底，不再依赖
                    # _call_with_requests_timeout 的单请求补丁。
                    _fetch_sina_daily_isolated,
                    {
                        "symbol": make_symbol(code),
                        "start_date": start_date,
                        "end_date": end_date,
                        "adjust": adjust,
                    },
                ),
                (
                    "stock_zh_a_hist",
                    self.ak.stock_zh_a_hist,
                    {
                        "symbol": code,
                        "period": "daily",
                        "start_date": start_date,
                        "end_date": end_date,
                        "adjust": adjust,
                        "timeout": 12,
                    },
                ),
                (
                    "stock_zh_a_hist_tx",
                    _fetch_tencent_daily,
                    {
                        "symbol": make_symbol(code),
                        "start_date": start_date,
                        "end_date": end_date,
                        "adjust": adjust,
                        "timeout": 12,
                    },
                ),
            ]
            # 指定 source 时只保留该源；否则打乱顺序，逐个降级尝试
            if source:
                sources = [item for item in sources if item[0] == source]
                if not sources:
                    raise DataFetchError(f"未知日线数据源: {source}")
            else:
                sources = weighted_source_order(sources)
                if prefer_source:
                    names = {item[0] for item in sources}
                    if prefer_source not in names:
                        raise DataFetchError(f"未知日线数据源: {prefer_source}")
                    # 稳定重排：指定源置顶，其余源保持加权后的相对顺序不变
                    sources = (
                        [item for item in sources if item[0] == prefer_source]
                        + [item for item in sources if item[0] != prefer_source]
                    )
            source_order = [source_name for source_name, _, _ in sources]
            source_order_log = ",".join(format_source_name(source_name) for source_name in source_order)
            errors = []
            fetch_started_at = datetime.now()
            logger.debug(
                "[日线] start=%s code=%s range=%s~%s adj=%s first=%s order=%s",
                fetch_started_at.strftime("%Y-%m-%d %H:%M:%S"),
                code,
                start_date,
                end_date,
                adjust or "-",
                format_source_name(source_order[0]),
                source_order_log,
            )

            # 记录「所有源都返回空」还是「有源报错」：前者可能是新股/停牌的
            # 正常无数据，后者是抓取故障。两者在任务层要区别对待，否则故障会
            # 被当成「这只股票没新数据」静默吞掉（2026-10-28 实测 1052 只股票
            # 因此在库里缺了当天数据，任务却全部记「成功」）。
            empty_sources = []
            for source_name, source_func, source_kwargs in sources:
                source_started_at = datetime.now()
                try:
                    logger.debug(
                        "尝试使用 %s 获取股票%s数据，时间范围：%s至%s",
                        source_name,
                        code,
                        start_date,
                        end_date,
                    )
                    # _log_final=False：单源失败不在此处告警，交由外层汇总成一条失败日志
                    df = self._retry_wrapper(
                        source_func,
                        **source_kwargs,
                        _retry_context=f"{source_name} code={code} range={start_date}~{end_date} adjust={adjust or '-'}",
                        _log_final=False,
                    )
                    df = normalize_daily_frame(df, source_name, code=code)
                    fetch_ended_at = datetime.now()
                    elapsed = (fetch_ended_at - fetch_started_at).total_seconds()
                    rows = 0 if df is None else len(df)
                    logger.info(
                        "[日线] code=%s range=%s~%s first=%s source=%s rows=%d start=%s end=%s cost=%.2fs status=成功",
                        code,
                        start_date,
                        end_date,
                        format_source_name(source_order[0]),
                        format_source_name(source_name),
                        rows,
                        fetch_started_at.strftime("%H:%M:%S"),
                        fetch_ended_at.strftime("%H:%M:%S"),
                        elapsed,
                    )
                    self.last_daily_source = source_name
                    if df is None or getattr(df, 'empty', True):
                        empty_sources.append(source_name)
                        continue
                    return df
                except Exception as source_error:
                    source_ended_at = datetime.now()
                    errors.append(f"{source_name}: {format_fetch_error(source_error)}")
                    logger.debug(
                        "%s 获取失败，尝试下一个数据源: code=%s range=%s~%s adjust=%s elapsed=%.2fs error=%s",
                        source_name,
                        code,
                        start_date,
                        end_date,
                        adjust or '-',
                        (source_ended_at - source_started_at).total_seconds(),
                        format_fetch_error(source_error),
                    )

            # 所有源都试过了：要么有源报错（errors 非空），要么所有源都
            # 正常返回空（empty_sources）。后者是「确实没数据」——新股未上市、
            # 长期停牌，属正常，返回空 DataFrame 让上层按「无新数据」处理。
            #
            # 关键：报错与空表同时出现时，不能只看「有没有空表」就判无数据。
            # 2026-11-02 实测 38 只停牌股（002827/601326/002717 等）呈现
            # 「新浪空 + 腾讯空 + 东财报错」——东财 push2his 整体不可达，
            # 三个源里两个返回空、一个抛异常，于是任务被记成「失败」。
            # 这些票区间内确实零成交，本就该按「无新数据」跳过。
            #
            # 但 2026-10-29 事故是同一个形态的反例：当时新浪对正常在市
            # 股票 301176 也返回空表，若照此放行，当日 1052 只股票的行情会
            # 被静默记成「成功」而漏数。两者的区别只能靠可信源判定：
            # 腾讯源不走 V8，实测能正确区分「真停牌(空)」与「正常在市(有数据)」。
            # 只有至少一个可信源明确返回空，才认定区间内确实没有成交。
            trusted_empty = [
                name for name in empty_sources if name in _TRUSTED_EMPTY_SOURCES
            ]
            if trusted_empty:
                # 可信源（腾讯）明确返回空 → 区间内确实零成交。
                #
                # 这一判定与「其余源是否报错」无关：2026-11-06 实测 6 只停牌股
                # （000831/002129/002623/002717/688121/688496）在东财 push2his
                # 整体不可达时呈现「新浪空 + 腾讯空 + 东财报错」，判成失败后
                # 每次调度重试、每次重试再派生一条重试任务，失败记录无限增殖；
                # 而这些票当天腾讯行情成交量就是 0（真停牌），本来就该按
                # 「无新数据」跳过。
                #
                # 2026-10-29 事故的反例是「新浪（不可信源）空 + 东财报错」，
                # 那时腾讯源并非明确返空；此时 trusted_empty 为空，走下面的
                # 报错分支，仍会失败重试，不会静默漏数。
                if errors:
                    logger.info(
                        "[日线] 可信源确认无成交，忽略其余源报错 code=%s range=%s~%s "
                        "trusted_empty=%s errors=%s",
                        code, start_date, end_date, ",".join(trusted_empty), "; ".join(errors),
                    )
                else:
                    logger.info(
                        "[日线] 可信源确认无成交 code=%s range=%s~%s trusted_empty=%s",
                        code, start_date, end_date, ",".join(trusted_empty),
                    )
                self.no_trade_confirmed = True
                return pd.DataFrame()
            if errors:
                raise DataFetchError("; ".join(errors))
            if empty_sources:
                logger.debug(
                    "[日线] 所有源均返回空 code=%s range=%s~%s sources=%s",
                    code, start_date, end_date, ",".join(empty_sources),
                )
                return pd.DataFrame()
            raise DataFetchError("数据抓取失败: 所有数据源均无响应")
        except Exception as e:
            fetch_ended_at = datetime.now()
            if 'fetch_started_at' in locals():
                logger.warning(
                    "[日线] code=%s range=%s~%s first=%s start=%s end=%s cost=%.2fs status=失败 error=%s",
                    code,
                    start_date,
                    end_date,
                    format_source_name(source_order[0]) if 'source_order' in locals() and source_order else "-",
                    fetch_started_at.strftime("%H:%M:%S"),
                    fetch_ended_at.strftime("%H:%M:%S"),
                    (fetch_ended_at - fetch_started_at).total_seconds(),
                    format_fetch_error(e),
                )
            raise DataFetchError(
                f"获取日K线失败: code={code} range={start_date}~{end_date} adjust={adjust or '-'} error={format_fetch_error(e)}"
            )

    def fetch_stock_adjust_factor(self, code: str, adjust: str = "qfq-factor") -> pd.DataFrame:
        """
        获取股票复权因子数据

        Args:
            code: 股票代码
            adjust: 复权因子类型，可选值：'qfq-factor'(前复权因子), 'hfq-factor'(后复权因子), 'bfq-factor'(不复权因子)

        Returns:
            pd.DataFrame: 复权因子数据，包含日期、收盘价、复权因子等字段

        Raises:
            DataFetchError: 数据抓取失败
        """
        if not self.is_available():
            raise DataFetchError("akshare不可用")

        try:
            logger.debug(f"尝试获取股票{code}的复权因子数据，复权类型：{adjust}")

            # 复权因子同样来自 stock_zh_a_daily（V8 解密链路），必须与日线
            # 一样走 spawn 子进程池隔离——2026-10-28 故障里 ADJUST_FACTOR
            # 队列正是被主进程里的 V8 状态污染拖垮的受害者之一。
            df = self._retry_wrapper(
                _fetch_sina_daily_isolated,
                symbol=make_symbol(code),
                adjust=adjust
            )

            logger.info(f"成功获取股票{code}的复权因子数据")
            return df
        except Exception as e:
            logger.warning(
                "新浪复权因子不可用，尝试腾讯公司行为降级: code=%s adjust=%s error=%s",
                code, adjust, format_fetch_error(e),
            )
            try:
                df = _fetch_tencent_adjust_factor(code, adjust)
                logger.info("成功从腾讯公司行为构造股票%s的%s", code, adjust)
                return df
            except Exception as fallback_error:
                logger.error(
                    "获取股票%s的复权因子数据失败: sina=%s; tencent=%s",
                    code, format_fetch_error(e), format_fetch_error(fallback_error),
                )
                raise DataFetchError(
                    f"获取复权因子数据失败: sina={format_fetch_error(e)}; "
                    f"tencent={format_fetch_error(fallback_error)}"
                ) from fallback_error

    def fetch_sw_industry_first_info(self) -> pd.DataFrame:
        """
        获取申万一级行业数据

        Returns:
            pd.DataFrame: 申万一级行业数据

        Raises:
            DataFetchError: 数据抓取失败
        """
        if not self.is_available():
            raise DataFetchError("akshare不可用")

        try:
            logger.info("开始抓取申万一级行业数据")
            df = self._retry_wrapper(self.ak.sw_index_first_info)
            logger.info(f"成功抓取申万一级行业数据，共{len(df)}条")
            return df
        except Exception as e:
            raise DataFetchError(f"获取申万一级行业数据失败: {str(e)}")

    def fetch_sw_industry_second_info(self) -> pd.DataFrame:
        """
        获取申万二级行业数据

        Returns:
            pd.DataFrame: 申万二级行业数据

        Raises:
            DataFetchError: 数据抓取失败
        """
        if not self.is_available():
            raise DataFetchError("akshare不可用")

        try:
            logger.info("开始抓取申万二级行业数据")
            df = self._retry_wrapper(self.ak.sw_index_second_info)
            logger.info(f"成功抓取申万二级行业数据，共{len(df)}条")
            return df
        except Exception as e:
            raise DataFetchError(f"获取申万二级行业数据失败: {str(e)}")

    def fetch_sw_industry_third_info(self) -> pd.DataFrame:
        """
        获取申万三级行业数据

        Returns:
            pd.DataFrame: 申万三级行业数据

        Raises:
            DataFetchError: 数据抓取失败
        """
        if not self.is_available():
            raise DataFetchError("akshare不可用")

        try:
            logger.info("开始抓取申万三级行业数据")
            df = self._retry_wrapper(self.ak.sw_index_third_info)
            logger.info(f"成功抓取申万三级行业数据，共{len(df)}条")
            return df
        except Exception as e:
            raise DataFetchError(f"获取申万三级行业数据失败: {str(e)}")

    def fetch_sw_industry_data(self, industry_code: str, start_date: str, end_date: str) -> pd.DataFrame:
        """
        获取申万行业指标数据

        Args:
            industry_code: 申万行业指标代码
            start_date: 开始日期，格式如'2023-01-01'
            end_date: 结束日期，格式如'2023-12-31'

        Returns:
            pd.DataFrame: 申万行业指标数据

        Raises:
            DataFetchError: 数据抓取失败
        """
        if not self.is_available():
            raise DataFetchError("akshare不可用")

        try:
            logger.info(f"开始抓取申万行业指标数据，代码: {industry_code}，时间范围: {start_date}至{end_date}")
            df = self._retry_wrapper(
                self.ak.sw_index_daily,
                symbol=industry_code,
                start_date=start_date,
                end_date=end_date
            )
            logger.info(f"成功抓取申万行业指标数据，共{len(df)}条")
            return df
        except Exception as e:
            raise DataFetchError(f"获取申万行业指标数据失败: {str(e)}")

    def fetch_stock_financial_data(self, code: str) -> pd.DataFrame:
        """
        获取股票财务数据并处理

        Args:
            code: 股票代码

        Returns:
            pd.DataFrame: 处理后的财务数据

        Raises:
            DataFetchError: 数据抓取失败
        """
        if not self.is_available():
            raise DataFetchError("akshare不可用")

        try:
            logger.info(f"开始抓取股票{code}的财务摘要数据")
            # 调用ak.stock_financial_abstract获取财务数据
            df = self._retry_wrapper(
                self.ak.stock_financial_abstract,
                symbol=code
            )
            logger.info(f"成功抓取股票{code}的财务摘要数据")

            # 处理数据
            processed_df = _get_and_process_financial_data(df, code)

            return processed_df
        except Exception as e:
            raise DataFetchError(f"获取股票{code}财务数据失败: {str(e)}")

    def fetch_stock_financial_report(self, code: str, statement_type: str,
                                     num: int = 1000) -> pd.DataFrame:
        """抓取新浪三大报表之一（利润表/资产负债表/现金流量表）。

        与 :meth:`fetch_stock_financial_data` 的区别：本接口返回原始报表科目，
        且带 ``公告日期`` 与 ``更新日期`` —— 后者是计算财务可见时点的唯一依据
        （关键指标摘要接口 gjzb 根本不返回「更新日期」）。

        Args:
            code: 带交易所前缀的代码，如 ``sh600519`` / ``sz000001``。
            statement_type: ``利润表`` / ``资产负债表`` / ``现金流量表``。
            num: 单次返回的报告期数。增量用 30，全量用 1000
                （实测单次响应体积 576KB / 1975KB）。
        """
        if not self.is_available():
            raise DataFetchError("akshare不可用")
        if statement_type not in SINA_STATEMENT_TYPES.values():
            raise DataFetchError(f"不支持的报表类型: {statement_type}")
        try:
            logger.info("抓取股票%s的%s(num=%s)", code, statement_type, num)
            df = self._retry_wrapper(
                self.ak.stock_financial_report_sina,
                stock=code,
                symbol=statement_type,
            )
            logger.info("成功抓取股票%s的%s", code, statement_type)
            return df
        except Exception as e:
            raise DataFetchError(f"获取股票{code}的{statement_type}失败: {str(e)}")

class DataFetchFactory:
    """
    数据抓取工厂类
    用于创建不同类型的数据抓取器
    """

    # 类级实例缓存：按 (类型, 参数) 复用 fetcher，进程内共享且无淘汰，
    # 仅适合参数组合有限的场景
    _fetchers = {}

    @classmethod
    def get_fetcher(cls, fetcher_type: str = "akshare", **kwargs) -> DataFetcher:
        """
        获取数据抓取器实例

        Args:
            fetcher_type: 抓取器类型，目前支持'akshare'
            **kwargs: 传递给抓取器构造函数的参数

        Returns:
            DataFetcher: 数据抓取器实例

        Raises:
            ValueError: 不支持的抓取器类型
        """
        # 使用缓存避免重复创建实例
        key = (fetcher_type, str(sorted(kwargs.items())))

        if key not in cls._fetchers:
            if fetcher_type == "akshare":
                cls._fetchers[key] = AkshareFetcher(**kwargs)
            else:
                raise ValueError(f"不支持的数据抓取器类型: {fetcher_type}")

        return cls._fetchers[key]



def get_stock_daily(code: str, start_date: str, end_date: str, adjust: str = "", **kwargs) -> pd.DataFrame:
    """
    获取股票日K线数据的便捷方法
    """
    fetcher = DataFetchFactory.get_fetcher(**kwargs)
    return fetcher.fetch_stock_daily(code, start_date, end_date, adjust)

# 中文指标到英文缩写的硬编码映射字典
# 格式："大分类_中文指标" -> "大分类缩写_英文指标缩写"（下划线替换连字符）
# 新浪三大报表 source 取值与中文表名映射。
# 三表与关键指标摘要（gjzb）共用同一个新浪接口，但 gjzb 不返回「更新日期」，
# 无法定位财务可见时点，因此 PIT 抓取走三大报表。
SINA_STATEMENT_TYPES = {
    "lrb": "利润表",
    "fzb": "资产负债表",
    "llb": "现金流量表",
}

# 新浪三大报表科目 -> stock_fin 列。
#
# 口径对齐依据（实测 gjzb「常用指标」共 17 项，与本表逐一对应）：
#   CM_TOR=营业总收入  CM_OC=营业成本  CM_NP=净利润  CM_NPAS=归母净利润
#   CM_NRNP=扣非净利润  CM_TSE_NA=股东权益合计(净资产)  CM_GW=商誉
#   CM_NOCF=经营现金流量净额  CM_BEPS=基本每股收益  CM_NAPS=每股净资产
#   CM_CFPS=每股现金流  CM_ROE=净资产收益率(ROE)  CM_ROA=总资产报酬率(ROA)
#   CM_GM=毛利率  CM_NPM=销售净利率  CM_PER=期间费用率  CM_ALR=资产负债率
#
# 资产负债表科目**不映射到 CM_ 系列**：CM_NPAS 是「归母净利润」、CM_GW 是「商誉」，
# 与「资产总计」「所有者权益合计」同名不同义，复用会静默写错数值。
# 资产负债表科目另立 raw_* 列。
SINA_ITEM_TO_COLUMN = {
    # 利润表
    "营业总收入": "CM_TOR",
    "营业收入": "CM_OC_REVENUE",
    "营业成本": "CM_OC",
    "净利润": "CM_NP",
    "归属于母公司所有者的净利润": "CM_NPAS",
    "基本每股收益": "CM_BEPS",
    # 现金流量表
    "经营活动产生的现金流量净额": "CM_NOCF",
    # 商誉：gjzb 口径里 CM_GW 就是「商誉」，与三大报表同名同义，可直接映射
    "商誉": "CM_GW",
    # 资产负债表（另立列，避免与 CM_ 同名不同义）
    "资产总计": "raw_total_assets",
    "负债合计": "raw_total_liabilities",
    "所有者权益(或股东权益)合计": "raw_equity_total",
    "归属于母公司股东权益合计": "raw_equity_parent",
    # 股本：新浪资产负债表「实收资本(或股本)」即总股本（单位：股）。
    # 这是 point_in_time 的期末股本，按报告期一行，可直接做 as-of 合并。
    "实收资本(或股本)": "total_shares",
    # 金融行业（银行/保险/券商）资产负债表科目别名：这些行业用「股本」
    # 「股东权益」「归属于母公司股东的权益」等，而非工商企业口径的
    # 「实收资本(或股本)」「所有者权益(或股东权益)合计」。
    "股本": "total_shares",
    "归属于母公司股东的权益": "raw_equity_parent",
    "归属于母公司的股东权益合计": "raw_equity_parent",
    "归属于母公司所有者权益合计": "raw_equity_parent",
    "归属于母公司股东权益合计": "raw_equity_parent",
    "股东权益": "raw_equity_total",
    "股东权益合计": "raw_equity_total",
    "所有者权益": "raw_equity_total",
    "所有者权益合计": "raw_equity_total",
    "所有者权益（或股东权益）合计": "raw_equity_total",
    "实收资本（或股本）": "total_shares",
}

CHINESE_TO_ENGLISH_MAPPING = {
    # 常用指标 (Common Metrics - CM)
    "常用指标_归母净利润": "CM_NPAS",
    "常用指标_营业总收入": "CM_TOR",
    "常用指标_营业成本": "CM_OC",
    "常用指标_净利润": "CM_NP",
    "常用指标_扣非净利润": "CM_NRNP",
    "常用指标_股东权益合计(净资产)": "CM_TSE_NA",
    "常用指标_商誉": "CM_GW",
    "常用指标_经营现金流量净额": "CM_NOCF",
    "常用指标_基本每股收益": "CM_BEPS",
    "常用指标_每股净资产": "CM_NAPS",
    "常用指标_每股现金流": "CM_CFPS",
    "常用指标_净资产收益率(ROE)": "CM_ROE",
    "常用指标_总资产报酬率(ROA)": "CM_ROA",
    "常用指标_毛利率": "CM_GM",
    "常用指标_销售净利率": "CM_NPM",
    "常用指标_期间费用率": "CM_PER",
    "常用指标_资产负债率": "CM_ALR",

    # 每股指标 (Per Share Indicators - PSI)
    "每股指标_基本每股收益": "PSI_BEPS",
    "每股指标_稀释每股收益": "PSI_DEPS",
    "每股指标_摊薄每股收益_最新股数": "PSI_DEPS_LSC",
    "每股指标_摊薄每股净资产_期末股数": "PSI_DNAPS_PSC",
    "每股指标_调整每股净资产_期末股数": "PSI_ANAPS_PSC",
    "每股指标_每股净资产_最新股数": "PSI_NAPS_LSC",
    "每股指标_每股经营现金流": "PSI_OCFPS",
    "每股指标_每股现金流量净额": "PSI_NCFPS",
    "每股指标_每股企业自由现金流量": "PSI_FCFFPS",
    "每股指标_每股股东自由现金流量": "PSI_FCFEPS",
    "每股指标_每股未分配利润": "PSI_UPPS",
    "每股指标_每股资本公积金": "PSI_CRPS",
    "每股指标_每股盈余公积金": "PSI_SRPS",
    "每股指标_每股留存收益": "PSI_REPS",
    "每股指标_每股营业收入": "PSI_ORPS",
    "每股指标_每股营业总收入": "PSI_TORPS",
    "每股指标_每股息税前利润": "PSI_EBITPS",

    # 盈利能力 (Profitability - PCP)
    "盈利能力_净资产收益率(ROE)": "PCP_ROE",
    "盈利能力_摊薄净资产收益率": "PCP_DROE",
    "盈利能力_净资产收益率_平均": "PCP_AROE",
    "盈利能力_净资产收益率_平均_扣除非经常损益": "PCP_AROE_ENR",
    "盈利能力_摊薄净资产收益率_扣除非经常损益": "PCP_DROE_ENR",
    "盈利能力_息税前利润率": "PCP_EBITM",
    "盈利能力_总资产报酬率": "PCP_ROA",
    "盈利能力_总资本回报率": "PCP_ROTC",
    "盈利能力_投入资本回报率": "PCP_ROIC",
    "盈利能力_息前税后总资产报酬率_平均": "PCP_AROAAt_EI",
    "盈利能力_毛利率": "PCP_GM",
    "盈利能力_销售净利率": "PCP_NPM",
    "盈利能力_成本费用利润率": "PCP_CEPR",
    "盈利能力_营业利润率": "PCP_OPM",
    "盈利能力_总资产净利率_平均": "PCP_ANPMTA",
    "盈利能力_总资产净利率_平均(含少数股东损益)": "PCP_ANPMTA_IMI",

    # 成长能力 (Growth Capability - GCP)
    "成长能力_归母净利润": "GCP_NPAS",
    "成长能力_营业总收入": "GCP_TOR",
    "成长能力_净利润": "GCP_NP",
    "成长能力_扣非净利润": "GCP_NRNP",
    "成长能力_营业总收入增长率": "GCP_TORGR",
    "成长能力_归属母公司净利润增长率": "GCP_GRNPAPC",

    # 收益质量 (Earnings Quality - EQL)
    "收益质量_经营活动净现金/销售收入": "EQL_NOCF_SR",
    "收益质量_经营性现金净流量/营业总收入": "EQL_NOCF_TOR",
    "收益质量_成本费用率": "EQL_CER",
    "收益质量_期间费用率": "EQL_PER",
    "收益质量_销售成本率": "EQL_CSR",
    "收益质量_经营活动净现金/归属母公司的净利润": "EQL_NOCF_NPAPC",
    "收益质量_所得税/利润总额": "EQL_IT_TP",

    # 财务风险 (Financial Risk - FR)
    "财务风险_流动比率": "FR_CR",
    "财务风险_速动比率": "FR_QR",
    "财务风险_保守速动比率": "FR_CQR",
    "财务风险_资产负债率": "FR_ALR",
    "财务风险_权益乘数": "FR_EM",
    "财务风险_权益乘数(含少数股权的净资产)": "FR_EM_IMINA",
    "财务风险_产权比率": "FR_DER",
    "财务风险_现金比率": "FR_CashR",

    # 营运能力 (Operating Capability - OCP)
    "营运能力_应收账款周转率": "OCP_ART",
    "营运能力_应收账款周转天数": "OCP_ARTD",
    "营运能力_存货周转率": "OCP_IT",
    "营运能力_存货周转天数": "OCP_ITD",
    "营运能力_总资产周转率": "OCP_TAT",
    "营运能力_总资产周转天数": "OCP_TATD",
    "营运能力_流动资产周转率": "OCP_CAT",
    "营运能力_流动资产周转天数": "OCP_CATD",
    "营运能力_应付账款周转率": "OCP_APT"
}

def _get_and_process_financial_data(stock_financial_abstract_df,
                                   stock_symbol):
    """
    处理股票财务数据

    参数:
    stock_financial_abstract_df: pd.DataFrame, 股票财务摘要数据
    stock_symbol: str, 股票代码

    返回:
    pd.DataFrame, 处理后的财务数据，格式为：股票代码在前，日期在后，指标最后
    """
    # 打印获取的数据
    logger.debug("%s", stock_financial_abstract_df)

    # 打印映射字典示例
    logger.debug("中文到英文指标映射示例")
    for chinese_key, english_abbr in list(CHINESE_TO_ENGLISH_MAPPING.items())[:5]:
        logger.debug("%s -> %s", chinese_key, english_abbr)

    # 1. 提取指标信息（大分类、指标名称、英文缩写）
    indicator_info = stock_financial_abstract_df[['选项', '指标']].copy()
    indicator_info['英文缩写'] = indicator_info.apply(lambda row: CHINESE_TO_ENGLISH_MAPPING.get(f"{row['选项']}_{row['指标']}", "UNKNOWN"), axis=1)

    # 2. 提取日期列（从第三列开始都是日期）
    date_columns = stock_financial_abstract_df.columns[2:].tolist()

    # 3. 创建按日期组织的新DataFrame
    # 第一列：股票代码
    # 第二列：日期（格式为YYYY-MM-DD）
    # 后续列：每个指标的数值，列名为指标的英文缩写
    new_data = []
    for date in date_columns:
        # 将日期从YYYYMMDD格式转换为YYYY-MM-DD格式
        formatted_date = f"{date[:4]}-{date[4:6]}-{date[6:8]}"
        # 为每个日期创建一行数据，股票代码作为第一列
        row_data = {'code': stock_symbol, 'date': formatted_date}
        for idx, row in indicator_info.iterrows():
            # 获取该日期下对应指标的数值
            row_data[row['英文缩写']] = stock_financial_abstract_df.loc[idx, date]
        new_data.append(row_data)

    # 4. 创建最终DataFrame
    final_df = pd.DataFrame(new_data)

    return final_df


def is_trading_day(date: Union[str, datetime, date_type]) -> bool:
    """
    检查指定日期是否为交易日

    Args:
        date: 待检查的日期，格式为'YYYY-MM-DD'或datetime对象

    Returns:
        bool: 是否为交易日

    Raises:
        DataFetchError: 交易日历不可用或日期超出已发布日历的覆盖范围
    """
    if isinstance(date, datetime):
        date_str = date.strftime("%Y-%m-%d")
        date_obj = date.date()
    elif isinstance(date, date_type):
        date_str = date.strftime("%Y-%m-%d")
        date_obj = date
    else:
        date_str = date
        try:
            date_obj = datetime.strptime(date_str, "%Y-%m-%d").date()
        except ValueError:
            raise DataFetchError(f"无效的日期格式: {date_str}")

    try:
        from stocks.trading_calendar import is_trading_day as calendar_is_trading_day
        return calendar_is_trading_day(date_obj)
    except Exception as exc:
        raise DataFetchError(f"读取ClickHouse交易日历失败: {exc}") from exc

def get_sw_industry_first_info(**kwargs) -> pd.DataFrame:
    """
    获取申万一级行业数据的便捷方法
    """
    fetcher = DataFetchFactory.get_fetcher(**kwargs)
    return fetcher.fetch_sw_industry_first_info()

def get_sw_industry_second_info(**kwargs) -> pd.DataFrame:
    """
    获取申万二级行业数据的便捷方法
    """
    fetcher = DataFetchFactory.get_fetcher(**kwargs)
    return fetcher.fetch_sw_industry_second_info()

def get_sw_industry_third_info(**kwargs) -> pd.DataFrame:
    """
    获取申万三级行业数据的便捷方法
    """
    fetcher = DataFetchFactory.get_fetcher(**kwargs)
    return fetcher.fetch_sw_industry_third_info()

def get_sw_industry_data(industry_code: str, start_date: str, end_date: str, **kwargs) -> pd.DataFrame:
    """
    获取申万行业指标数据的便捷方法

    Args:
        industry_code: 申万行业指标代码
        start_date: 开始日期，格式如'2023-01-01'
        end_date: 结束日期，格式如'2023-12-31'
        **kwargs: 传递给抓取器的参数

    Returns:
        pd.DataFrame: 申万行业指标数据
    """
    fetcher = DataFetchFactory.get_fetcher(**kwargs)
    return fetcher.fetch_sw_industry_data(industry_code, start_date, end_date)




# 模块初始化时的设置
__all__ = [
    'DataFetcher',
    'AkshareFetcher', 
    'DataFetchFactory',
    'DataFetchError',
    'get_stock_daily',
    'get_sw_industry_first_info',
    'get_sw_industry_second_info',
    'get_sw_industry_third_info',
    'get_sw_industry_data',
    'is_trading_day'
]
