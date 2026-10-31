"""腾讯行情无成交名单采集与市场级覆盖护栏。

退市状态由人工登记，本模块只记录「某交易日某市场哪些代码没有成交」这一事实。
每次运行按市场校验返回代码集合必须与股票池完全一致；任何缺失、重复、字段不足、
旧报价或网络异常都不会覆盖上一次成功名单。
"""

from __future__ import annotations

import json
import logging
import re
import time
from datetime import date, datetime, time as dtime
from typing import Callable, Dict, Iterable, Mapping, Optional

import requests
from django.db import transaction
from django.utils import timezone

from stocks.models import StockNoTradeDaily, StockNoTradeSyncRun
from stocks.notifications import send_alert
from stocks.trading_calendar import is_trading_day

logger = logging.getLogger(__name__)

TENCENT_QUOTE_URL = "https://qt.gtimg.cn/q="
BATCH_SIZE = 800
BATCH_INTERVAL_SECONDS = 0.5
REQUEST_TIMEOUT_SECONDS = 15
NO_TRADE_CUTOFF = dtime(9, 5)
MIN_QUOTE_FIELDS = 35

_ASSIGNMENT_RE = re.compile(
    r'v_(?P<market>sh|sz|bj)(?P<symbol>\d{6})="(?P<body>[^"]*)";?',
    re.IGNORECASE,
)


def _today() -> date:
    """返回项目时区中的当天日期，同时兼容 USE_TZ 的两种配置。"""
    now = timezone.now()
    if timezone.is_naive(now):
        return now.date()
    return timezone.localdate(now)


def infer_market(code: str) -> str:
    """按 A 股代码规则推断市场，返回 ``sh/sz/bj`` 或空字符串。"""
    code = str(code or "").strip()
    if not re.fullmatch(r"\d{6}", code):
        return ""
    if code.startswith("6"):
        return "sh"
    if code.startswith(("0", "3")):
        return "sz"
    if code.startswith(("4", "8", "9")):
        return "bj"
    return ""


def _number(value):
    try:
        return float(str(value).strip())
    except (TypeError, ValueError):
        return None


def _integer(value):
    number = _number(value)
    return int(number) if number is not None else None


def parse_tencent_quotes(text: str) -> Dict[str, dict]:
    """解析腾讯批量行情响应，返回以 6 位代码为键的字典。

    字段位置来自腾讯 ``v_sh600200="..."`` 的稳定格式：
    1 名称、2 代码、3 现价、5 今开、6 成交量、30 报价时间、33 最高、34 最低。
    格式不完整时保留可识别字段，完整性由同步护栏统一判定。
    """
    parsed: Dict[str, dict] = {}
    for match in _ASSIGNMENT_RE.finditer(text or ""):
        market = match.group("market").lower()
        symbol = match.group("symbol")
        fields = match.group("body").split("~")
        code = fields[2].strip() if len(fields) > 2 and fields[2].strip() else symbol
        parsed[code] = {
            "code": code,
            "market": market,
            "name": fields[1].strip() if len(fields) > 1 else "",
            "price": _number(fields[3]) if len(fields) > 3 else None,
            "volume": _integer(fields[6]) if len(fields) > 6 else None,
            "open": _number(fields[5]) if len(fields) > 5 else None,
            "quote_time": fields[30].strip() if len(fields) > 30 else "",
            "high": _number(fields[33]) if len(fields) > 33 else None,
            "low": _number(fields[34]) if len(fields) > 34 else None,
            "_field_count": len(fields),
        }
    return parsed


def _parse_quote_datetime(value) -> Optional[datetime]:
    text = str(value or "").strip()
    digits = re.sub(r"\D", "", text)
    if len(digits) < 14:
        return None
    try:
        return datetime.strptime(digits[:14], "%Y%m%d%H%M%S")
    except ValueError:
        return None


def is_no_trade(quote: Mapping, trade_date: date) -> bool:
    """判断报价是否为交易日早盘 09:05 前的全零无成交快照。"""
    if not quote:
        return False
    moment = _parse_quote_datetime(quote.get("quote_time"))
    if moment is None or moment.date() != trade_date or moment.time() > NO_TRADE_CUTOFF:
        return False
    volume = _number(quote.get("volume"))
    open_price = _number(quote.get("open"))
    high = _number(quote.get("high"))
    low = _number(quote.get("low"))
    return (
        volume is not None
        and volume == 0
        and open_price is not None
        and open_price == 0
        and high is not None
        and high == 0
        and low is not None
        and low == 0
    )


def _fetch_tencent_quotes(
    codes: Iterable[str], sleep: Optional[Callable[[float], None]] = None
) -> dict:
    """分批拉取腾讯行情，返回 quotes/missing/duplicates。"""
    sleep = sleep or time.sleep
    expected = list(dict.fromkeys(str(code).strip() for code in codes if code))
    quotes: Dict[str, dict] = {}
    duplicates = []

    batches = [expected[index:index + BATCH_SIZE] for index in range(0, len(expected), BATCH_SIZE)]
    for batch_index, batch in enumerate(batches):
        if batch_index:
            sleep(BATCH_INTERVAL_SECONDS)
        symbols = [f"{infer_market(code)}{code}" for code in batch]
        url = TENCENT_QUOTE_URL + ",".join(symbols)
        response = requests.get(
            url,
            timeout=REQUEST_TIMEOUT_SECONDS,
            proxies={"http": None, "https": None},
        )
        if response.status_code >= 400:
            raise RuntimeError(f"腾讯行情返回 HTTP {response.status_code}")
        text = response.content.decode("gb18030", errors="replace")
        batch_quotes = parse_tencent_quotes(text)
        seen_in_response = set()
        for match in _ASSIGNMENT_RE.finditer(text):
            symbol = match.group("symbol")
            fields = match.group("body").split("~")
            code = fields[2].strip() if len(fields) > 2 and fields[2].strip() else symbol
            if code in seen_in_response:
                duplicates.append(code)
            seen_in_response.add(code)
        for code, item in batch_quotes.items():
            if code in quotes:
                duplicates.append(code)
            quotes[code] = item

    missing = [code for code in expected if code not in quotes]
    return {
        "quotes": quotes,
        "missing": missing,
        "duplicates": sorted(set(duplicates)),
    }


def _quote_is_complete(quote: Mapping, expected_code: str, market: str, trade_date: date) -> bool:
    if not isinstance(quote, Mapping):
        return False
    if quote.get("code") != expected_code:
        return False
    if quote.get("market") != market or infer_market(expected_code) != market:
        return False
    field_count = quote.get("_field_count")
    if not isinstance(field_count, int) or field_count < MIN_QUOTE_FIELDS:
        return False
    if any(_number(quote.get(field)) is None for field in ("volume", "open", "high", "low")):
        return False
    moment = _parse_quote_datetime(quote.get("quote_time"))
    return moment is not None and moment.date() == trade_date


def _next_attempt_no(trade_date: date, market: str) -> int:
    latest = (
        StockNoTradeSyncRun.objects.filter(trade_date=trade_date, market=market)
        .order_by("-attempt_no")
        .values_list("attempt_no", flat=True)
        .first()
    )
    return (latest or 0) + 1


def _market_status(expected_codes, fetch_result, market, trade_date):
    if not isinstance(fetch_result, Mapping):
        return "failed", [], expected_codes, "采集函数返回格式无效"
    quotes = fetch_result.get("quotes")
    if not isinstance(quotes, Mapping):
        return "failed", [], expected_codes, "采集结果缺少 quotes"

    expected = set(expected_codes)
    returned = set(quotes)
    reported_missing = [str(code) for code in (fetch_result.get("missing") or [])]
    duplicates = [str(code) for code in (fetch_result.get("duplicates") or [])]
    missing = sorted(expected - returned)
    missing = sorted(set(missing) | (expected & set(reported_missing)))
    extras = sorted(returned - expected)

    problems = []
    if duplicates:
        problems.append(f"重复代码 {len(set(duplicates))} 个")
    if missing:
        problems.append(f"缺失代码 {len(missing)} 个")
    if extras:
        problems.append(f"多出代码 {len(extras)} 个")

    incomplete = []
    old_date = []
    for code in sorted(expected & returned):
        item = quotes[code]
        if not _quote_is_complete(item, code, market, trade_date):
            incomplete.append(code)
            moment = _parse_quote_datetime(item.get("quote_time")) if isinstance(item, Mapping) else None
            if moment is not None and moment.date() != trade_date:
                old_date.append(code)
    if incomplete:
        problems.append(f"字段不完整 {len(incomplete)} 个")
    if old_date:
        problems.append(f"报价日期不符 {len(old_date)} 个")

    if problems:
        status = "failed" if not quotes or len(missing) == len(expected) else "partial"
        return status, missing, sorted(set(missing) | set(incomplete) | set(extras)), "；".join(problems)
    return "success", [], [], ""


def _record_run(
    *,
    trade_date: date,
    market: str,
    expected_codes,
    returned_unique_count: int,
    status: str,
    no_trade_rows,
    missing_codes,
    error_message: str,
    started_at,
):
    attempt_no = _next_attempt_no(trade_date, market)
    finished_at = timezone.now()
    with transaction.atomic():
        if status == StockNoTradeSyncRun.STATUS_SUCCESS:
            StockNoTradeDaily.objects.filter(trade_date=trade_date, market=market).delete()
            if no_trade_rows:
                StockNoTradeDaily.objects.bulk_create(no_trade_rows)
        StockNoTradeSyncRun.objects.create(
            trade_date=trade_date,
            market=market,
            attempt_no=attempt_no,
            status=status,
            expected_count=len(expected_codes),
            returned_unique_count=returned_unique_count,
            no_trade_count=len(no_trade_rows) if status == StockNoTradeSyncRun.STATUS_SUCCESS else 0,
            expected_codes=json.dumps(expected_codes, ensure_ascii=False),
            missing_codes=json.dumps(missing_codes, ensure_ascii=False),
            started_at=started_at,
            finished_at=finished_at,
            error_message=error_message[:2000],
        )


def _alert_failure(trade_date: date, market: str, status: str, message: str, expected_count: int):
    title = f"无成交名单采集{status}"
    text = f"{trade_date.isoformat()} {market} 市场：{message}（预期 {expected_count} 只）"
    logger.warning("%s；未覆盖旧成功名单", text)
    send_alert(
        title,
        text,
        level="error" if status == StockNoTradeSyncRun.STATUS_FAILED else "warning",
        extra={
            "trade_date": trade_date.isoformat(),
            "market": market,
            "status": status,
            "expected_count": expected_count,
        },
    )


def sync_stock_no_trade(
    trade_date: Optional[date] = None,
    fetch: Optional[Callable[[list], dict]] = None,
    sleep: Optional[Callable[[float], None]] = None,
) -> dict:
    """采集沪深无成交名单；任一市场不完整时保留该市场旧成功结果。"""
    trade_date = trade_date or _today()
    sleep_fn = sleep or time.sleep
    fetch_fn = fetch or (lambda codes: _fetch_tencent_quotes(codes, sleep=sleep_fn))

    from global_config.stock_info import StockInfo

    try:
        stocks = StockInfo.get_all_stocks(raise_on_error=True)
    except Exception as exc:
        logger.exception("获取股票池失败，无法采集无成交名单")
        send_alert(
            "无成交名单采集失败",
            f"{trade_date.isoformat()} 获取股票池失败：{exc}",
            level="error",
        )
        return {
            "status": "failed",
            "trade_date": trade_date.isoformat(),
            "markets": {},
            "error": str(exc),
        }

    grouped = {"sh": [], "sz": []}
    for item in stocks or []:
        code = str(item.get("code") or "").strip()
        market = infer_market(code)
        if market in grouped and code not in grouped[market]:
            grouped[market].append(code)
    for codes in grouped.values():
        codes.sort()

    market_results = {}
    overall = "success"
    total_no_trade = 0
    for market in ("sh", "sz"):
        expected_codes = grouped[market]
        if not expected_codes:
            market_results[market] = {
                "status": "failed",
                "expected_count": 0,
                "returned_count": 0,
                "no_trade_count": 0,
                "missing_count": 0,
                "error": "股票池为空",
            }
            overall = "failed"
            continue

        started_at = timezone.now()
        try:
            result = fetch_fn(expected_codes)
            status, missing, invalid_codes, error_message = _market_status(
                expected_codes, result, market, trade_date
            )
            quotes = result.get("quotes", {}) if isinstance(result, Mapping) else {}
        except Exception as exc:
            logger.exception("腾讯无成交名单采集失败 market=%s", market)
            status, missing, invalid_codes, error_message = "failed", expected_codes, expected_codes, str(exc)
            quotes = {}

        rows = []
        if status == StockNoTradeSyncRun.STATUS_SUCCESS:
            for code in expected_codes:
                item = quotes[code]
                if is_no_trade(item, trade_date):
                    rows.append(StockNoTradeDaily(
                        trade_date=trade_date,
                        market=market,
                        code=code,
                        volume=int(_number(item.get("volume")) or 0),
                        quote_time=str(item.get("quote_time") or ""),
                    ))

        _record_run(
            trade_date=trade_date,
            market=market,
            expected_codes=expected_codes,
            returned_unique_count=len(quotes),
            status=status,
            no_trade_rows=rows,
            missing_codes=missing,
            error_message=error_message,
            started_at=started_at,
        )

        if status != StockNoTradeSyncRun.STATUS_SUCCESS:
            _alert_failure(trade_date, market, status, error_message, len(expected_codes))
            if status == "failed" or overall == "failed":
                overall = "failed"
            else:
                overall = "partial"

        market_results[market] = {
            "status": status,
            "expected_count": len(expected_codes),
            "returned_count": len(quotes),
            "no_trade_count": len(rows) if status == "success" else 0,
            "missing_count": len(missing),
            "invalid_codes": invalid_codes[:20],
            "error": error_message,
        }
        total_no_trade += len(rows) if status == "success" else 0

    return {
        "status": overall,
        "trade_date": trade_date.isoformat(),
        "markets": market_results,
        "no_trade_count": total_no_trade,
    }


def sync_stock_no_trade_job(
    trade_date: Optional[date] = None,
    fetch: Optional[Callable[[list], dict]] = None,
    sleep: Optional[Callable[[float], None]] = None,
) -> dict:
    """轻量调度入口：仅交易日执行，日历不可判定时保守跳过。"""
    trade_date = trade_date or _today()
    try:
        trading = is_trading_day(trade_date)
    except Exception as exc:
        logger.warning("无成交名单任务跳过：交易日历不可用 date=%s error=%s", trade_date, exc)
        return {
            "status": "skipped",
            "trade_date": trade_date.isoformat(),
            "reason": "calendar_unavailable",
            "error": str(exc),
        }
    if not trading:
        return {
            "status": "skipped",
            "trade_date": trade_date.isoformat(),
            "reason": "non_trading_day",
        }
    return sync_stock_no_trade(trade_date=trade_date, fetch=fetch, sleep=sleep)
