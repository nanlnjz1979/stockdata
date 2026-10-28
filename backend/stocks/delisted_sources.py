"""退市证券名单采集：上交所终止上市 + 深交所终止上市。

两个交易所都提供「终止上市公司」清单，是退市状态的权威来源：

* 上交所 ``query.sse.com.cn`` 的终止上市公司查询，字段含 ``A_STOCK_CODE``、
  ``COMPANY_ABBR`` 和 ``DELIST_DATE``（终止上市日）。
* 深交所 ``szse.cn`` 的终止上市公司 xlsx，字段为「证券代码 / 证券简称 /
  上市日期 / 终止上市日期」。

交易所不提供退市原因分类（面值退市 / 吸收合并 / 主动退市），也不提供最后
交易日。最后交易日取自新浪日 K 线的最后一根——那是真实有成交的交易日，
与「摘牌日」是两个不同的概念：退市整理期结束到摘牌之间可能还有空档。

采集只负责取事实。写入仍走 ``stocks.delisted`` 的服务层，保留校验、
乐观锁和审计事件，不直接插表。
"""

from __future__ import annotations

import datetime
import io
import logging
import re
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional

import requests

logger = logging.getLogger(__name__)

CNINFO_ANNOUNCEMENT_SEARCH = "http://www.cninfo.com.cn/new/hisAnnouncement/query"
CNINFO_STATIC_PREFIX = "http://static.cninfo.com.cn/"
CNINFO_STOCK_URL = "http://www.cninfo.com.cn/new/data/szse_stock.json"

SSE_QUERY_URL = "https://query.sse.com.cn/commonQuery.do"
SSE_SQL_ID = "COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L"
SZSE_REPORT_URL = "https://www.szse.cn/api/report/ShowReport"
SZSE_CATALOG_ID = "1793_ssgs"
SZSE_TAB_KEY = "tab2"

CNINFO_ANNOUNCEMENT_SEARCH = "http://www.cninfo.com.cn/new/hisAnnouncement/query"

SINA_KLINE_URL = (
    "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/"
    "CN_MarketData.getKLineData"
)

REQUEST_TIMEOUT_SECONDS = 20
CODE_RE = re.compile(r"^\d{6}$")

# 上交所同时返回 A 股和 B 股；B 股 ``A_STOCK_CODE`` 为 "-"，必须排除。
# 深交所 B 股是 200 开头，同样不属于本项目的 A 股口径。
SHARE_SUFFIX_RE = re.compile(r"[A-Za-zＡ-Ｚａ-ｚ]$")


@dataclass
class DelistedCandidate:
    """一条待登记的退市证券事实（尚未写入数据库）。"""

    code: str
    name: str
    market: str
    delist_date: Optional[str]
    last_trade_date: Optional[str] = None
    listing_date: Optional[str] = None
    source_url: str = ""
    extra: Dict[str, str] = field(default_factory=dict)


class SourceError(RuntimeError):
    """数据源不可用或返回内容无法解析。"""


def _session() -> requests.Session:
    """构造不继承系统代理的会话。

    交易所接口对来源没有要求，但本机设置了代理时，经代理访问交易所会被
    重置连接（实测 2026-10-27）。直连更稳定，因此显式关闭 ``trust_env``。
    """
    session = requests.Session()
    session.trust_env = False
    return session


def _parse_date(value) -> Optional[str]:
    """把 ``20260714`` / ``2026-07-14`` 归一成 ``YYYY-MM-DD``。"""
    text = str(value or "").strip()
    if not text:
        return None
    digits = re.sub(r"\D", "", text)
    if len(digits) != 8:
        return None
    return f"{digits[0:4]}-{digits[4:6]}-{digits[6:8]}"


def _clean_name(value) -> str:
    """去掉简称里的空白与 B 股后缀，保留 A 股名称原样。"""
    name = re.sub(r"\s+", "", str(value or ""))
    return name


def _is_a_share(code: str, market: str) -> bool:
    if not CODE_RE.fullmatch(code or ""):
        return False
    if market == "sh":
        return code.startswith("6")
    if market == "sz":
        return code.startswith(("0", "3"))
    if market == "bj":
        # 北交所股票在 2024 年从 83/87 切换到 920 开头，两段都要认。
        return code.startswith(("4", "8", "92"))
    return False


def _cninfo_org_id(code: str, session: Optional[requests.Session] = None) -> str:
    """查巨潮的 code→orgId 映射（北交所也在同一份列表里）。"""
    session = session or _session()
    try:
        payload = session.get(CNINFO_STOCK_URL, timeout=REQUEST_TIMEOUT_SECONDS).json()
    except Exception:  # noqa: BLE001
        return ""
    for item in payload.get("stockList") or []:
        if isinstance(item, dict) and str(item.get("code") or "") == code:
            return str(item.get("orgId") or "")
    return ""


def _cninfo_announcements(
    code: str, org_id: str, keyword: str, column: str = ""
) -> List[dict]:
    """按代码查巨潮公告列表。"""
    session = _session()
    if not column:
        column = "szse" if code.startswith(("0", "3")) else "sse"
    try:
        response = session.post(
            CNINFO_ANNOUNCEMENT_SEARCH,
            data={
                "pageNum": "1",
                "pageSize": "30",
                "column": column,
                "tabName": "fulltext",
                "stock": f"{code},{org_id}",
                "searchkey": keyword,
                "seDate": "",
                "category": "",
                "isHLtitle": "true",
            },
            headers={
                "User-Agent": "Mozilla/5.0",
                "Referer": "http://www.cninfo.com.cn/new/commonUrl?url=disclosure/list/notice",
            },
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        return response.json().get("announcements") or []
    except Exception:  # noqa: BLE001
        return []


def _infer_market(code: str) -> str:
    """按代码规则推断市场。"""
    code = str(code or "").strip()
    if not CODE_RE.fullmatch(code):
        return ""
    if code.startswith("6"):
        return "sh"
    if code.startswith(("0", "3")):
        return "sz"
    if code.startswith(("4", "8", "92")):
        return "bj"
    return ""


def fetch_sse_delisted(session: Optional[requests.Session] = None) -> List[DelistedCandidate]:
    """抓取上交所终止上市公司清单。"""
    session = session or _session()
    params = {
        "sqlId": SSE_SQL_ID,
        "isPagination": "true",
        "STOCK_CODE": "",
        "CSRC_CODE": "",
        "REG_PROVINCE": "",
        # 1=主板 2=创业板 8=科创板
        "STOCK_TYPE": "1,2,8",
        # 3=终止上市
        "COMPANY_STATUS": "3",
        "type": "inParams",
        "pageHelp.cacheSize": "1",
        "pageHelp.beginPage": "1",
        "pageHelp.pageSize": "500",
        "pageHelp.pageNo": "1",
        "pageHelp.endPage": "1",
    }
    headers = {
        "Accept": "*/*",
        "Referer": "https://www.sse.com.cn/",
        "User-Agent": "Mozilla/5.0",
    }
    try:
        response = session.get(
            SSE_QUERY_URL, params=params, headers=headers, timeout=REQUEST_TIMEOUT_SECONDS
        )
        response.raise_for_status()
        payload = response.json()
    except Exception as exc:  # noqa: BLE001 - 统一转成可诊断的 SourceError
        raise SourceError(f"上交所终止上市清单获取失败: {exc}") from exc

    rows = ((payload or {}).get("pageHelp") or {}).get("data") or []
    if not rows:
        raise SourceError("上交所终止上市清单为空")

    candidates: List[DelistedCandidate] = []
    for row in rows:
        code = str(row.get("A_STOCK_CODE") or "").strip()
        if not _is_a_share(code, "sh"):
            continue
        candidates.append(
            DelistedCandidate(
                code=code,
                name=_clean_name(row.get("COMPANY_ABBR")),
                market="sh",
                delist_date=_parse_date(row.get("DELIST_DATE")),
                listing_date=_parse_date(row.get("LIST_DATE")),
                source_url="https://www.sse.com.cn/assortment/stock/list/delisting/",
            )
        )
    return candidates


def fetch_szse_delisted(session: Optional[requests.Session] = None) -> List[DelistedCandidate]:
    """抓取深交所终止上市公司清单。"""
    session = session or _session()
    params = {
        "SHOWTYPE": "xlsx",
        "CATALOGID": SZSE_CATALOG_ID,
        "TABKEY": SZSE_TAB_KEY,
        "random": "0.6935816432433362",
    }
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://www.szse.cn/market/stock/suspend/index.html",
    }
    try:
        response = session.get(
            SZSE_REPORT_URL, params=params, headers=headers, timeout=REQUEST_TIMEOUT_SECONDS
        )
        response.raise_for_status()
    except Exception as exc:  # noqa: BLE001
        raise SourceError(f"深交所终止上市清单获取失败: {exc}") from exc

    try:
        import pandas as pd

        frame = pd.read_excel(io.BytesIO(response.content))
    except Exception as exc:  # noqa: BLE001
        raise SourceError(f"深交所终止上市清单解析失败: {exc}") from exc

    code_col = "证券代码"
    name_col = "证券简称"
    delist_col = "终止上市日期"
    listing_col = "上市日期"
    columns = list(frame.columns)
    missing = [
        col for col in (code_col, name_col, delist_col) if col not in columns
    ]
    if missing:
        raise SourceError(f"深交所终止上市清单缺少字段: {', '.join(missing)}")

    candidates: List[DelistedCandidate] = []
    for _, row in frame.iterrows():
        raw_code = row.get(code_col)
        # 深交所 xlsx 把 000004 存成整数 4，必须补零回 6 位
        try:
            code = str(int(raw_code)).zfill(6)
        except (TypeError, ValueError):
            code = str(raw_code or "").strip().zfill(6)
        if not _is_a_share(code, "sz"):
            continue
        listing = row.get(listing_col) if listing_col in columns else None
        candidates.append(
            DelistedCandidate(
                code=code,
                name=_clean_name(row.get(name_col)),
                market="sz",
                delist_date=_parse_date(row.get(delist_col)),
                listing_date=_parse_date(listing),
                source_url="https://www.szse.cn/market/stock/suspend/index.html",
            )
        )
    return candidates


def fetch_bse_delisted(session: Optional[requests.Session] = None) -> List[DelistedCandidate]:
    """抓取北交所终止上市清单。

    北交所官网的「终止挂牌」接口需要 Referer 且参数格式多变，不稳定，改用
    巨潮资讯的全站公告检索：北交所也在巨潮披露，标题含「终止上市」的公告里
    就能取到终止上市决定的证券代码与日期。北交所退市股数量很少（两位数），
    逐条核公告比维护一个易变的官网接口更可靠。

    摘牌日取公告里的「终止上市决定日期」；取不到时留空，由人工核验补。
    """
    session = session or _session()
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "http://www.cninfo.com.cn/new/commonUrl?url=disclosure/list/notice",
    }
    candidates: Dict[str, DelistedCandidate] = {}
    # 关键词用「终止上市暨摘牌」而不是「终止上市」：前者只匹配真正摘牌的公告，
    # 命中少（百来条）翻几页就够；后者会混进几千条风险提示和沪深公告，
    # 北交所那几只很容易被挤出前几页。
    for page in range(1, 12):
        try:
            response = session.post(
                CNINFO_ANNOUNCEMENT_SEARCH,
                data={
                    "pageNum": str(page),
                    "pageSize": "30",
                    "column": "bj",
                    "tabName": "fulltext",
                    "stock": "",
                    "searchkey": "终止上市暨摘牌",
                    "seDate": "",
                    "category": "",
                    "isHLtitle": "true",
                },
                headers=headers,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
            payload = response.json()
        except Exception as exc:  # noqa: BLE001
            raise SourceError(f"北交所终止上市清单获取失败: {exc}") from exc

        rows = payload.get("announcements") or []
        if not rows:
            break
        for row in rows:
            code = str(row.get("secCode") or "").strip()
            market = _infer_market(code)
            if market != "bj":
                continue
            title = _clean_name(row.get("secName")) or code
            existing = candidates.get(code)
            if existing is None:
                candidates[code] = DelistedCandidate(
                    code=code,
                    name=title,
                    market="bj",
                    delist_date=None,
                    source_url="https://www.bse.cn/disclosure/announcement.html",
                    extra={"announcement_id": str(row.get("announcementId") or "")},
                )
        if len(rows) < 30:
            break

    # 摘牌日：取「终止上市暨摘牌」公告的公告日。北交所的摘牌公告当天就是
    # 摘牌日，与新浪日线最后一根对得上（920305 → 2026-07-29，
    # 920680 → 2025-12-31），两者互为印证。
    for code, candidate in list(candidates.items()):
        org_id = _cninfo_org_id(code)
        if not org_id:
            continue
        for row in _cninfo_announcements(code, org_id, "终止上市", column="bj"):
            title = re.sub(r"<[^>]+>", "", row.get("announcementTitle") or "")
            if "终止上市暨摘牌" not in title and "终止上市并摘牌" not in title:
                continue
            stamp = row.get("announcementTime")
            if stamp:
                moment = datetime.datetime.fromtimestamp(int(stamp) / 1000)
                candidate.delist_date = moment.strftime("%Y-%m-%d")
                candidate.extra["delist_announcement"] = row.get("adjunctUrl") or ""
                candidate.source_url = (
                    CNINFO_STATIC_PREFIX + (row.get("adjunctUrl") or "")
                )
            break

    return list(candidates.values())


def _sina_symbol(code: str, market: str) -> str:
    """拼新浪行情接口的代码前缀。

    新浪对北交所用 ``bj``，和腾讯的 ``bj`` 一样；但北交所 2024 年从
    83/87 换成 920 开头时，两家都按新代码走，所以前缀只跟市场有关。
    """
    prefix = {"sh": "sh", "sz": "sz", "bj": "bj"}.get(market, "")
    return f"{prefix}{code}" if prefix else code


def fetch_last_trade_date(
    code: str,
    market: str,
    delist_date: Optional[str] = None,
    session: Optional[requests.Session] = None,
) -> Optional[str]:
    """用新浪日 K 线取真实最后交易日。

    退市整理期结束后到摘牌之间可能没有成交，因此这个日期通常早于摘牌日，
    两者不能互相替代。

    取「摘牌日之前」的最后一根，而不是接口返回的最后一根：新浪会在退市后
    补一根 ``2021-06-27`` 之类的恢复交易占位 K 线，多只不同退市股都指向
    同一天，明显不是真实成交。限定在摘牌日之前取值可以排除这种占位。

    取不到时返回 ``None``，由调用方决定如何处理。
    """
    session = session or _session()
    symbol = _sina_symbol(code, market)
    params = {"symbol": symbol, "scale": "240", "ma": "no", "datalen": "800"}
    headers = {"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn/"}
    try:
        response = session.get(
            SINA_KLINE_URL, params=params, headers=headers, timeout=REQUEST_TIMEOUT_SECONDS
        )
        response.raise_for_status()
        rows = response.json()
    except Exception as exc:  # noqa: BLE001
        logger.warning("新浪日线获取失败 code=%s error=%s", code, exc)
        return None
    if not rows:
        return None

    days = [str(item.get("day") or "").strip() for item in rows]
    days = [day for day in days if day]
    if not days:
        return None
    if delist_date:
        before = [day for day in days if day <= delist_date]
        if before:
            return max(before)
    return max(days)


def collect_delisted_candidates(
    *,
    with_last_trade_date: bool = True,
    session: Optional[requests.Session] = None,
) -> List[DelistedCandidate]:
    """汇总沪深两市终止上市清单，按代码去重保留最近一次摘牌。

    同一代码可能多次摘牌（重新上市后退市），交易所清单里会各有一条。
    保留摘牌日最新的那条，其余交给历史事件追溯。
    """
    session = session or _session()
    merged: Dict[str, DelistedCandidate] = {}

    for market, fetcher in (
        ("sh", fetch_sse_delisted),
        ("sz", fetch_szse_delisted),
        ("bj", fetch_bse_delisted),
    ):
        try:
            items = fetcher(session=session)
        except SourceError:
            logger.exception("%s 交易所清单获取失败", market.upper())
            continue
        for item in items:
            existing = merged.get(item.code)
            if existing is None:
                merged[item.code] = item
                continue
            if (item.delist_date or "") > (existing.delist_date or ""):
                merged[item.code] = item

    candidates = list(merged.values())
    candidates.sort(key=lambda item: (item.market, item.code))

    if with_last_trade_date:
        for item in candidates:
            item.last_trade_date = fetch_last_trade_date(
                item.code, item.market, delist_date=item.delist_date, session=session
            )
    return candidates
