"""停牌（暂停交易）判定与采集。

## 为什么要有这个模块

停牌股永远抓不到行情：新浪、腾讯、东财三个源对它们要么返回空表，要么直接
报错。2026-11-06 实测，``*ST卓然(688121)``、``*ST岭南(002717)``、
``*ST清越(688496)``、``中国稀土(000831)``、``TCL中环(002129)``、
``亚玛顿(002623)`` 六只全部如此。它们在任务表里反复失败、反复重试，
把队列拖到熔断，也让「今日增量闭环」永远显示有缺口。

判定停牌有三条互相独立的证据，强度递减：

1. **停牌名单**（``StockSuspension`` 表）：采集到的事实，最强；
2. **新浪实时行情**：成交量与成交额同时为 0、且买一卖一全为 0——实测
   停牌股在新浪快照里就是「最新价 0 / 成交量 0 / 成交额 0」，而正常在市
   股票成交量必然非零；
3. **区间内无成交**：所有数据源都返回空、且区间内确实没有任何交易日有
   成交。

## 为什么不直接用「所有源都返回空」判定停牌

2026-10-29 事故：新浪对正常在市股票 301176 也返回过空表。若把空表直接
当成停牌，当天 1052 只股票的行情会被静默记成「成功」而漏数。所以空表只能
作为**辅助**证据，必须配合「有历史成交 + 当天开市 + 不在无成交名单」才
能升级为「可疑」，此时才去查停牌名单。

## 与无成交名单（``StockNoTradeDaily``）的分工

``StockNoTradeDaily`` 记的是「交易日早盘 09:05 前报价全零」的快照事实，
采集自腾讯，且只在收盘后跑。停牌判定需要的是「当天全天零成交」并且能在
**抓取当下**（盘中、任意时刻）回答「这只票今天是不是停牌」，因此单独用
新浪实时行情实现，不复用腾讯那份早盘快照。
"""

from __future__ import annotations

import logging
import threading
from datetime import date, datetime
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Set

logger = logging.getLogger(__name__)

# 停牌事实的缓存有效期（秒）。新浪实时行情在盘中一直变，但「今天是否停牌」
# 这个结论当天不变；缓存 10 分钟足够覆盖一轮队列消费，又不会让「昨天停牌、
# 今天复牌」被误判。
_CACHE_TTL_SECONDS = 600

# 采集状态
STATUS_SUCCESS = 'success'
STATUS_PARTIAL = 'partial'
STATUS_FAILED = 'failed'
STATUS_SKIPPED = 'skipped'

# 判定停牌时接受的「零成交」容差。成交量单位是股，正常在市股票单日成交量
# 至少 1 股；但数据源偶发返回 0.0 的极少数样本不该算停牌，故要求严格为 0。
_ZERO_TOLERANCE = 0.0

_lock = threading.Lock()
_cache: Dict[str, object] = {
    'at': None,          # datetime.monotonic 基准的时间戳
    'trade_date': None,  # 缓存对应的交易日
    'suspended': set(),  # 停牌代码集合
    'source': None,      # 数据来源说明
}


def _sina_symbol(code: str) -> str:
    """把 6 位代码转成新浪带市场前缀的 symbol（``sh600000`` / ``sz000001``）。"""
    from stocks.security_codes import infer_a_share_market

    code = str(code or '').strip()
    market = infer_a_share_market(code)
    if not market:
        return ''
    return f"{market.lower()}{code}"


def is_suspended_quote(quote: Mapping) -> bool:
    """判断一条新浪实时行情是否代表「当日零成交的停牌」。

    判定条件（全部满足）：

    - 成交量为 0（或空）；
    - 成交额为 0（或空）；
    - 买一、卖一均为 0（或空）——停牌时盘口无挂单；
    - 有行情时间戳，且不晚于今天。

    只看成交量是不够的：集合竞价尚未成交的极早盘、或数据源把成交额留空的
    样本，成交量也可能为 0。叠加盘口与时间戳后才可靠。
    """
    if not quote:
        return False

    def _num(value) -> Optional[float]:
        try:
            if value is None or value == '':
                return None
            return float(value)
        except (TypeError, ValueError):
            return None

    volume = _num(quote.get('volume'))
    amount = _num(quote.get('amount'))
    bid = _num(quote.get('bid'))
    ask = _num(quote.get('ask'))

    if volume is None or volume > _ZERO_TOLERANCE:
        return False
    if amount is None or amount > _ZERO_TOLERANCE:
        return False
    if bid is None or ask is None:
        return False
    if bid > _ZERO_TOLERANCE or ask > _ZERO_TOLERANCE:
        return False

    stamp = str(quote.get('quote_time') or '').strip()
    if not stamp:
        # 没有行情时间戳是坏数据，不能据此把股票从下载队列中排除。
        return False
    # 新浪时间戳形如 2026-11-06 15:35:39 或 15:35:39
    head = stamp.split(' ')[0]
    try:
        if len(head) == 10 and head[4] == '-':
            if datetime.strptime(head, '%Y-%m-%d').date() > date.today():
                return False
    except ValueError:
        pass
    return True


def parse_sina_spot(frame) -> Dict[str, dict]:
    """把 ``akshare.stock_zh_a_spot()`` 的返回表解析成 ``{6 位代码: 行情}``。

    新浪快照的「代码」列带市场前缀（``sh600000``），这里剥掉前缀只留
    6 位代码，与库内代码口径一致。
    """
    if frame is None or getattr(frame, 'empty', True):
        return {}

    out: Dict[str, dict] = {}
    try:
        records = frame.to_dict('records')
    except Exception as exc:  # noqa: BLE001
        logger.warning("[停牌] 新浪快照解析失败: %s", exc)
        return {}

    for record in records:
        raw_code = str(record.get('代码') or '').strip()
        code = raw_code[-6:] if len(raw_code) >= 6 else ''
        if not code.isdigit():
            continue
        out[code] = {
            'code': code,
            'name': str(record.get('名称') or '').strip(),
            'price': record.get('最新价'),
            'prev_close': record.get('昨收'),
            'open': record.get('今开'),
            'volume': record.get('成交量'),
            'amount': record.get('成交额'),
            'bid': record.get('买入'),
            'ask': record.get('卖出'),
            'quote_time': str(record.get('时间戳') or '').strip(),
        }
    return out


def fetch_sina_spot_quotes(fetch=None) -> Dict[str, dict]:
    """取新浪全市场实时行情，返回 ``{6 位代码: 行情}``。

    ``fetch`` 可注入，返回 akshare 的 DataFrame；默认调用
    ``akshare.stock_zh_a_spot()``。该接口一次拉全市场（约 5500 只），
    比逐只请求便宜得多，但新浪对高频重复调用会封 IP——因此结果带缓存，
    默认 10 分钟内复用。
    """
    if fetch is not None:
        return parse_sina_spot(fetch())

    import akshare as ak

    return parse_sina_spot(ak.stock_zh_a_spot())


def detect_suspended_codes(quotes: Mapping[str, Mapping]) -> Set[str]:
    """从新浪行情快照里挑出当日停牌的代码。"""
    suspended: Set[str] = set()
    for code, quote in (quotes or {}).items():
        if is_suspended_quote(quote):
            suspended.add(code)
    return suspended


def _cache_is_fresh_unlocked(trade_date: Optional[date] = None) -> bool:
    import time

    at = _cache.get('at')
    if not at:
        return False
    if time.monotonic() - at > _CACHE_TTL_SECONDS:
        return False
    if trade_date is not None and _cache.get('trade_date') != trade_date:
        return False
    return True


def _cache_is_fresh(trade_date: Optional[date] = None) -> bool:
    with _lock:
        return _cache_is_fresh_unlocked(trade_date)


def _cache_get(trade_date: Optional[date] = None) -> Optional[Set[str]]:
    with _lock:
        if not _cache_is_fresh_unlocked(trade_date):
            return None
        return set(_cache.get('suspended') or set())


def _cache_set(trade_date: Optional[date], codes: Iterable[str], source: str) -> None:
    import time

    with _lock:
        _cache['at'] = time.monotonic()
        _cache['trade_date'] = trade_date
        _cache['suspended'] = set(codes or ())
        _cache['source'] = source


def prime_cache(trade_date: Optional[date], codes: Iterable[str], source: str = 'registry') -> None:
    """用已登记的停牌事实预热进程内缓存。

    采集任务刚把事实写进 ``StockSuspension`` 表后调用它，避免同一轮队列
    里出现「名单表说有停牌、缓存说没有」的两套判断。
    """
    _cache_set(trade_date, codes, source)


def clear_cache() -> None:
    """清空停牌缓存（测试与手工刷新用）。"""
    with _lock:
        _cache['at'] = None
        _cache['trade_date'] = None
        _cache['suspended'] = set()
        _cache['source'] = None


def get_suspended_codes(
    codes: Optional[Sequence[str]] = None,
    *,
    trade_date: Optional[date] = None,
    fetch=None,
    use_cache: bool = True,
) -> Set[str]:
    """返回指定代码集合中「当日停牌」的子集。

    - ``codes`` 为空时返回全市场停牌代码；
    - 采集失败（新浪不可达）时返回**空集合**：不能因为拿不到证据就把
      正常在市股票当成停牌，那会造成静默漏数。调用方据此走原有失败路径。
    """
    if use_cache:
        cached = _cache_get(trade_date)
        if cached is not None:
            if codes is None:
                return cached
            return {code for code in codes if code in cached}

    try:
        quotes = fetch_sina_spot_quotes(fetch=fetch)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[停牌] 新浪实时行情采集失败，按「无停牌证据」处理: %s", exc)
        return set()

    suspended = detect_suspended_codes(quotes)
    _cache_set(trade_date, suspended, 'sina_spot')

    if codes is None:
        return set(suspended)
    return {code for code in codes if code in suspended}


def suspended_code_set(trade_date: Optional[date] = None) -> Set[str]:
    """返回指定交易日登记在册的停牌代码全集。

    **只读本地名单表，不发网络请求**。这条路径在任务热路径上（生成阶段要
    对 5600 多只股票逐一判断、执行阶段每条任务都要判一次），任何网络调用
    都会把队列拖慢，也让单元测试无法离线运行。

    名单由 ``stocks.tasks.stock_suspension.collect_suspensions`` 每天 15:20
    从新浪实时行情采集写入。名单缺失（采集失败）时返回空集合，调用方据此
    走原有路径——宁可多抓一次，也不能因证据缺失而静默漏数。
    """
    return registry_codes(trade_date or date.today())


def is_suspended(code: str, *, trade_date: Optional[date] = None) -> bool:
    """判断单只股票当日是否停牌（只查本地名单表）。

    名单查不到时返回 False（不跳过）——证据缺失时宁可多抓一次，也不能漏数。
    """
    code = str(code or '').strip()
    if not code:
        return False
    return code in suspended_code_set(trade_date)


def registry_codes(trade_date: Optional[date] = None) -> Set[str]:
    """返回停牌事实表里指定交易日的全部确认停牌代码。

    只认 ``CONFIRMED_SOURCES``：2026-11-08 起表内只放权威事实，48 万行
    「行情缺口推断」已迁到 ``StockDailyGap``。显式过滤是为了防止将来有人
    绕过 DB CHECK 写入弱证据，把正常在市股票从下载队列里剔除。
    """
    try:
        from stocks.models import StockSuspension

        day = trade_date or date.today()
        return set(
            StockSuspension.objects
            .filter(trade_date=day,
                    source__in=StockSuspension.CONFIRMED_SOURCES)
            .values_list('code', flat=True)
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("[停牌] 读取停牌名单失败: %s", exc)
        return set()
