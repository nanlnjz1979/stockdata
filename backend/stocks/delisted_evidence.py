"""退市公告证据抓取与原因判定。

交易所清单能证明「已终止上市」和摘牌日，但不给退市原因分类。退市原因的
权威依据在终止上市决定书正文里：

* 巨潮资讯按代码列出该公司全部公告，能定位到「关于收到股票终止上市决定的
  公告」这类文件；
* 决定书正文会写明触发的上市规则条款与情形，例如「连续二十个交易日收盘价
  均低于 1 元」「最近一个会计年度经审计的净利润为负值且营业收入低于 1 亿元」
  「因信息披露违法违规被中国证监会行政处罚」。

正文里的情形描述是判断依据，条款号只是旁证——不同板块、不同年份的条款号
会变，按条款号归类容易错配，所以以情形描述为主。
"""

from __future__ import annotations

import io
import logging
import re
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

import requests

logger = logging.getLogger(__name__)

CNINFO_SEARCH_URL = "http://www.cninfo.com.cn/new/hisAnnouncement/query"
CNINFO_STOCK_URL = "http://www.cninfo.com.cn/new/data/szse_stock.json"
CNINFO_STATIC_PREFIX = "http://static.cninfo.com.cn/"

REQUEST_TIMEOUT_SECONDS = 25

# 终止上市决定类公告的标题特征：按优先级从高到低。
DECISION_TITLE_PATTERNS = (
    "收到股票终止上市决定的公告",
    "收到股票终止上市决定的",
    "股票终止上市暨摘牌的公告",
    "股票终止上市并摘牌的公告",
    "关于股票终止上市的公告",
    "公司股票终止上市暨摘牌",
    "股票终止上市暨摘牌",
    "终止上市决定书",
    "关于公司股票终止上市",
)

# 只关心「决定」本身；风险提示公告讲的是「可能被终止上市」，不能作为依据。
def is_decision_announcement(title: str) -> bool:
    """判断标题是否是「终止上市决定」本身，而不是风险提示。

    老公司的标题形式很杂，既有《关于收到股票终止上市决定的公告》，也有
    《股票终止上市公告》《深圳中浩（集团）股份有限公司股票终止上市公告》
    这种带公司名前缀的写法，所以不能只匹配固定开头。

    需要排除的是「风险提示」和「事先告知」这类只讲「可能被终止上市」的公告，
    它们不能作为退市事实的依据。
    """
    text = re.sub(r"<[^>]+>", "", title or "")
    # 老公告用「终止股票上市公告书」，与「终止上市」字序不同
    if not any(
        keyword in text
        for keyword in ("终止上市", "终止股票上市", "股票终止上市", "退市摘牌")
    ):
        return False
    if "风险提示" in text or "事先告知" in text or "可能" in text:
        return False
    if "终止上市决定" in text:
        return True
    if "终止上市暨摘牌" in text or "终止上市并摘牌" in text:
        return True
    if "摘牌公告" in text:
        return True
    if "终止上市" in text and ("公告" in text or "决定书" in text):
        return True
    if "终止股票上市" in text and ("公告" in text or "公告书" in text):
        return True
    # 「股票终止上市」「关于终止上市风险提示性公告」这类不带「公告」二字的
    # 简短标题，同样是有效的退市证据来源
    if "股票终止上市" in text and len(text) <= 24:
        return True
    if "终止上市" in text and "提示" in text and len(text) <= 24:
        return True
    return False


# 含「摘牌」但不含「决定」的通知类公告，优先级最低（rank 6）。


def is_reason_bearing_announcement(title: str) -> bool:
    """判断标题是否可能写明退市情形。

    风险提示类公告（"可能被终止上市""终止上市风险提示"）本身不证明退市事实，
    但它们会写清触发条件，是判断退市原因的关键线索，所以单独作为
    「情形来源」使用。
    """
    text = re.sub(r"<[^>]+>", "", title or "")
    return any(
        keyword in text
        for keyword in ("终止上市", "终止股票上市", "股票终止上市", "退市", "摘牌")
    )



# 退市原因 → 上市规则情形描述。顺序敏感：先匹配更具体的描述。
REASON_RULES: Tuple[Tuple[str, str, Tuple[str, ...]], ...] = (
    (
        "par_value",
        "面值退市",
        (
            r"连续二十个交易日(?:的)?股票收盘价均低于1?元",
            r"收盘价均低于\s*1\s*元",
            r"股票收盘价均低于人民币1元",
            r"股票交易面值低于1元",
            # 「低于股票面值」「低于面值」也是面值退市的表述
            r"收盘价均低于股票面值",
            r"收盘价均低于面值",
            r"连续(?:二十|20)个交易日.{0,40}低于股票面值",
            r"低于面值",
            r"连续20个交易日.*低于1元",
        ),
    ),
    (
        "major_violation",
        "重大违法强制退市",
        (
            r"重大违法强制退市",
            r"重大信息披露违法",
            r"信息披露违法违规.*终止上市",
            r"因信息披露.*违法违规被.*行政处罚",
            r"欺诈发行",
            r"重大违法",
            # 财务造假类：年报存在虚假记载且金额触及门槛
            r"年度报告信息披露存在虚假记载",
            r"虚假记载.*营业收入.{0,12}达到.{0,6}亿元以上",
            r"连续两年虚假记载的营业收入金额合计",
            r"财务造假",
        ),
    ),
    (
        "trading",
        "交易类强制退市",
        (
            r"交易类强制退市",
            r"股票交易量不足",
            r"连续[二十\d]+个交易日.*(成交量|日均成交量).*不足",
            r"未按期披露定期报告",
            r"股票被实施.*退市风险警示.*后.*未按期披露",
        ),
    ),
    (
        "financial",
        "财务类强制退市",
        (
            r"财务类强制退市",
            r"净利润为负值.{0,20}营业收入低于",
            r"净资产为负",
            r"营业收入低于[人民币]?1亿元",
            r"经审计的净利润.{0,30}为负",
            r"扣除非经常性损益后.*净利润.*为负",
            # 主板营收门槛近年从 1 亿元调整为 3 亿元
            r"净利润为负且营业收入低于[人民币]?\d+亿元",
            r"净利润.{0,10}为负.{0,20}营业收入.{0,10}低于.{0,6}亿元",
            r"期末净资产为负值",
            r"经审计的净资产为负值",
            r"净资产为负值",
            # 早期「连续亏损即终止上市」的规则：2001、2002和2003年度已经连续三年亏损
            r"连续[一二三四五六七八九十两\d]+年(?:度)?(?:已经)?(?:连续)?亏损",
            r"连续\d+年(?:度)?(?:已经)?(?:连续)?亏损",
            r"已经连续[一二三四五六七八九十两\d]+年亏损",
            # 中期/年度报告显示亏损即触及终止上市（早期规则）
            r"(?:中期|年度|半年)报告.{0,12}(?:大额亏损|为亏损|亏损)",
            r"存在大额亏损",
            r"经审计的.{0,10}(?:年度|半年度|中期)财务报告显示为亏损",
            r"财务报告显示为亏损",
            r"(?:年度|半年度|中期|上半年|下半年)?报告.{0,8}仍然亏损",
            r"仍然亏损",
            r"恢复上市申请未被核准",
            r"净利润为负值",
            r"两个会计年度.{0,20}净利润为负",
            r"连续三年出现亏损",
            r"中期业绩继续出现亏损",
            r"上半年亏损",
            r"股票上市规则.{0,30}作出股票终止上市的决定",
            # PT 类：长期亏损后恢复上市申请被驳回，等同终止上市
            r"不受理.{0,16}恢复上市申请",
            r"作出不受理.{0,16}恢复上市申请",
        ),
    ),
    (
        "normative",
        "规范类强制退市",
        (
            r"规范类强制退市",
            r"未按期披露.{0,10}年度报告",
            r"未按规定披露.{0,10}年度报告",
            r"未能在规定期限内完成编制和公布",
            r"不能.{0,16}披露经审计的.{0,8}半年度报告",
            r"未能按规定披露经审计的.{0,8}半年度报告",
            r"按规定披露经审计的",
            r"未依法披露.{0,10}半年度报告",
            r"仍未披露.{0,10}半年度报告",
            r"财务会计报告.*无法表示意见|无法表示意见.*否定意见",
            r"审计报告.*否定意见|无法表示意见",
            r"被注册会计师出具了拒绝表示意见的审计报告",
            r"拒绝表示意见",
            r"会计师事务所.*未出具.*审计报告",
            r"资金占用.*未在.*期限内.*归还",
        ),
    ),
    (
        "merger",
        "吸收合并",
        (
            r"换股吸收合并",
            r"吸收合并",
            r"被合并",
            r"以换股合并方式",
            r"公司股票.*将.*终止上市.*合并",
            r"新增A股股份换股吸收合并",
            r"换股合并",
            r"换股股权登记日",
            r"本次合并",
        ),
    ),
    (
        "shareholding",
        "股权分布不再符合上市条件",
        (
            r"股权分布(?:已)?不再符合上市条件",
            r"公众持有的股份已低于公司股份总数的10",
            r"全面要约收购",
            r"要约收购报告书",
            r"余股收购",
        ),
    ),
    (
        "voluntary",
        "主动退市",
        (
            r"主动终止上市",
            r"自愿终止上市",
            r"股东大会.{0,24}审议通过",
            r"主动退市",
            r"公司主动申请.{0,20}终止上市",
            r"根据本公司.{0,20}股东大会的授权",
        ),
    ),
    (
        "other",
        "其他",
        (),
    ),
)

# 原因码 → 登记表用的枚举。登记表只有四种，重大违法与交易/财务/规范类
# 强制退市都属于「强制退市」，但登记表没有这一项，只能归到 other 并在
# 说明里写清细则。
MODEL_REASON = {
    "par_value": "par_value",
    "merger": "merger",
    "voluntary": "voluntary",
    "major_violation": "other",
    "trading": "other",
    "financial": "other",
    "normative": "other",
    "shareholding": "other",
    "other": "other",
}

REASON_LABEL = {
    "par_value": "面值退市",
    "merger": "吸收合并",
    "voluntary": "主动退市",
    "major_violation": "重大违法强制退市",
    "trading": "交易类强制退市",
    "financial": "财务类强制退市",
    "normative": "规范类强制退市",
    "shareholding": "股权分布不再符合上市条件",
    "other": "其他",
}


@dataclass
class DelistEvidence:
    """一条退市公告证据。"""

    code: str
    title: str = ""
    announcement_url: str = ""
    announcement_time: str = ""
    text: str = ""
    reason_key: str = "other"
    reason_label: str = "其他"
    model_reason: str = "other"
    matched_rule: str = ""
    error: str = ""

    @property
    def ok(self) -> bool:
        return not self.error and bool(self.announcement_url)


def _session() -> requests.Session:
    session = requests.Session()
    session.trust_env = False
    return session


def load_org_id_map(session: Optional[requests.Session] = None) -> Dict[str, str]:
    """加载巨潮的 code→orgId 映射。"""
    session = session or _session()
    try:
        payload = session.get(
            CNINFO_STOCK_URL, timeout=REQUEST_TIMEOUT_SECONDS
        ).json()
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(f"巨潮证券列表获取失败: {exc}") from exc
    items = payload.get("stockList") or []
    mapping = {}
    for item in items:
        if isinstance(item, dict) and item.get("code"):
            mapping[str(item["code"]).strip()] = item.get("orgId")
    return mapping


def _query_announcements(
    code: str,
    org_id: str,
    page_num: int,
    session: requests.Session,
    search_key: str = "",
) -> List[dict]:
    column = "szse" if code.startswith(("0", "3")) else "sse"
    try:
        response = session.post(
            CNINFO_SEARCH_URL,
            data={
                "pageNum": str(page_num),
                # 巨潮把 pageSize 固定在 30，传更大的值也会被截断，所以只能翻页
                "pageSize": "30",
                "column": column,
                "tabName": "fulltext",
                "stock": f"{code},{org_id}",
                "searchkey": search_key,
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
        payload = response.json()
    except Exception as exc:  # noqa: BLE001
        logger.warning("巨潮公告列表获取失败 code=%s error=%s", code, exc)
        return []
    return payload.get("announcements") or []


def fetch_announcements(
    code: str,
    org_id: str,
    session: Optional[requests.Session] = None,
    max_pages: int = 12,
    search_key: str = "",
) -> List[dict]:
    """按代码列出该公司公告，按时间倒序。

    传 ``search_key`` 时只返回标题命中关键词的公告。退市相关公告用「终止上市」
    检索一次就能拿全（华信退这类公司总公告有上千条，但退市相关的只有十来
    条），比逐页翻找快得多，也更不容易漏。
    """
    session = session or _session()
    collected: List[dict] = []
    for page_num in range(1, max_pages + 1):
        batch = _query_announcements(code, org_id, page_num, session, search_key=search_key)
        if not batch:
            break
        collected.extend(batch)
        if not search_key:
            # 不带关键词时逐页翻，直到翻到决定书或达到页数上限
            if any(
                _decision_rank(re.sub(r"<[^>]+>", "", item.get("announcementTitle") or ""))
                is not None
                for item in batch
            ):
                break
    return collected


# 决定书优先级：含「终止上市决定」的公告最权威，里面会写明触发的情形描述；
# 「终止上市暨摘牌」类公告往往只引条款号，没有情形描述，只能作退而求其次。
# 「关于公司股票终止上市的公告」才是决定书本身；带「暨摘牌」「并摘牌」的
# 是退市整理期结束后的摘牌通知，只引条款号，没有触发的情形描述。
DECISION_PRIORITY = (
    ("终止上市决定", 0),
    ("终止股票上市公告书", 1),
    ("终止上市并摘牌", 6),
    ("终止上市暨摘牌", 6),
    ("终止上市公告", 2),
    ("终止上市", 3),
)


def _decision_rank(title: str) -> Optional[int]:
    text = re.sub(r"<[^>]+>", "", title or "")
    if not is_decision_announcement(text):
        return None
    for keyword, rank in DECISION_PRIORITY:
        if keyword in text:
            return rank
    return 5


def pick_decision_announcement(announcements: List[dict]) -> Optional[dict]:
    """从公告列表里挑出终止上市决定书。

    同一家公司可能同时有「关于收到股票终止上市决定的公告」和「关于公司股票
    终止上市暨摘牌的公告」。前者会写明触发的上市规则情形，是判断退市原因
    的依据；后者只引条款号，没有情形描述，所以优先选前者。
    """
    best = None
    best_rank = None
    for item in announcements:
        title = re.sub(r"<[^>]+>", "", item.get("announcementTitle") or "")
        rank = _decision_rank(title)
        if rank is None:
            continue
        if best_rank is None or rank < best_rank:
            best, best_rank = item, rank
    return best


def _html_text(content: bytes) -> str:
    """提取老公告的 HTML 正文。

    2000 年前后巨潮的公告以 HTML 存放在 ``finalpage/`` 目录下，不是 PDF。
    """
    try:
        raw = content.decode("gb18030", errors="replace")
    except Exception:  # noqa: BLE001
        raw = content.decode("utf-8", errors="replace")
    raw = re.sub(r"(?is)<(script|style).*?</\1>", " ", raw)
    text = re.sub(r"(?s)<[^>]+>", " ", raw)
    # 老公告大量使用 &nbsp; 排版，先还原实体再剥标签，否则会粘成不可断句的长串
    text = re.sub(r"&nbsp;?", " ", text)
    text = re.sub(r"&#(\d+);", lambda m: chr(int(m.group(1))), text)
    text = re.sub(r"&amp;", "&", text)
    text = re.sub(r"&lt;", "<", text)
    text = re.sub(r"&gt;", ">", text)
    text = re.sub(r"&quot;", '"', text)
    return re.sub(r"\s+", " ", text)


def _pdf_text(content: bytes) -> str:
    try:
        from pypdf import PdfReader
    except ImportError:  # pragma: no cover - 依赖缺失时退化为空文本
        logger.warning("未安装 pypdf，无法解析公告正文")
        return ""
    try:
        reader = PdfReader(io.BytesIO(content))
        pages = [(page.extract_text() or "") for page in reader.pages]
    except Exception as exc:  # noqa: BLE001
        logger.warning("公告 PDF 解析失败: %s", exc)
        return ""
    return "\n".join(pages)


def _extract_text(content: bytes, content_type: str = "") -> str:
    """按响应类型选择 HTML 或 PDF 解析。"""
    head = content[:200].lstrip()[:20].lower()
    if "html" in (content_type or "").lower() or head.startswith(b"<"):
        return _html_text(content)
    return _pdf_text(content)


def classify_reason(text: str) -> Tuple[str, str]:
    """按情形描述判定退市原因，返回 ``(reason_key, matched_rule)``。"""
    if not text:
        return "other", ""
    normalized = re.sub(r"\s+", "", text)
    for key, _label, patterns in REASON_RULES:
        if key == "other":
            continue
        for pattern in patterns:
            if re.search(pattern.replace(r"\s+", ""), normalized):
                return key, pattern
    return "other", ""


def _evidence_from_pdf(
    code: str, title: str, url: str, content: bytes, content_type: str = ""
) -> DelistEvidence:
    text = _extract_text(content, content_type)
    reason_key, matched = classify_reason(text)
    return DelistEvidence(
        code=code,
        title=title,
        announcement_url=url,
        text=text,
        reason_key=reason_key,
        reason_label=REASON_LABEL[reason_key],
        model_reason=MODEL_REASON[reason_key],
        matched_rule=matched,
    )


# 除决定书外，这些公告也常写明触发的情形描述，作为补充证据来源。
# 「风险提示」类公告讲的是「可能被终止上市」，本身不构成退市事实，但它们
# 往往写清了触发条件（例如「因 2019 年度经审计净利润为负值且营业收入低于
# 1 亿元而触及退市风险警示」），是判断退市原因的关键线索。
SUPPLEMENTARY_TITLE_KEYWORDS = (
    "事先告知书",
    "终止上市决定",
    "终止上市暨摘牌",
    "终止上市并摘牌",
    "退市风险警示",
    "可能被终止上市",
    "将被终止上市",
    "终止上市",
)


def _supplementary_rank(title: str) -> int:
    """给候选公告排序，越小越优先。

    退市整理期期间的「第十次风险提示公告」只讲交易安排，不讲触发原因，
    排最后；「可能被终止上市」类公告写明触发条件，优先于终止上市决定书
    （决定书有时只引条款号，没有情形描述）。
    """
    text = re.sub(r"<[^>]+>", "", title or "")
    # 退市整理期期间的「第 N 次风险提示公告」只讲交易安排，不讲触发原因
    if "退市整理期" in text:
        return 7
    # 终止上市决定书 / 事先告知书 写明触发的上市规则情形，质量最高
    if "终止上市决定" in text:
        return 0
    if "事先告知书" in text:
        return 1
    # 「可能被终止上市」类公告写明触发条件（如因股价低于面值）
    if "可能被终止上市" in text or "将被终止上市" in text:
        return 2
    if "终止股票上市" in text:
        return 3
    if "终止上市" in text and "摘牌" not in text:
        return 3
    if "退市风险" in text or "风险提示" in text or "提示性公告" in text:
        return 4
    if "终止上市" in text:
        return 5
    for keyword in SUPPLEMENTARY_TITLE_KEYWORDS:
        if keyword in text:
            return 5
    return 9


def _candidate_announcements(announcements: List[dict], limit: int = 8) -> List[dict]:
    """挑出可能含退市情形描述的公告，按优先级排序。

    决定书最权威；「关于收到深圳证券交易所事先告知书的公告」次之，它会完整
    复述触发的情形；「退市风险警示」类公告再次，它写明触发条件；最后才是
    摘牌类通知。
    """
    scored = []
    for item in announcements:
        title = re.sub(r"<[^>]+>", "", item.get("announcementTitle") or "")
        rank = _supplementary_rank(title)
        if rank >= 9:
            continue
        scored.append((rank, item))
    scored.sort(key=lambda pair: pair[0])
    return [item for _rank, item in scored[:limit]]


def _download_text(url: str, session: requests.Session) -> Tuple[str, str]:
    """下载公告并提取正文，返回 ``(text, error)``。"""
    try:
        response = session.get(
            url, headers={"User-Agent": "Mozilla/5.0"}, timeout=REQUEST_TIMEOUT_SECONDS
        )
        response.raise_for_status()
    except Exception as exc:  # noqa: BLE001
        return "", f"download_failed: {exc}"
    text = _extract_text(
        response.content, content_type=str(response.headers.get("Content-Type") or "")
    )
    if not text.strip():
        return "", "empty_text"
    return text, ""


# 交易所终止上市清单里的简称带 PT 前缀，是 1990s-2001 年「特别处理」的
# 标记：连续亏损被特别处理后仍未恢复，最终终止上市。巨潮对这几家老公司
# 往往没有留存退市公告，只能靠简称判定。
PT_PREFIX_PATTERN = re.compile(r"^PT")


def is_pt_name(name: str) -> bool:
    """简称是否带 PT（特别处理）前缀。"""
    return bool(PT_PREFIX_PATTERN.match(re.sub(r"\s+", "", str(name or ""))))


def fetch_delist_evidence(
    code: str,
    org_id: str,
    session: Optional[requests.Session] = None,
    with_text: bool = True,
    name: str = "",
) -> DelistEvidence:
    """抓取一只股票的退市公告证据并判定原因。

    一只股票的退市原因可能只出现在「事先告知书」或「退市风险警示」公告里，
    决定书本身有时只引条款号（不同板块、不同年份的条款号会变，按条款号归类
    容易错配）。所以这里按优先级抓取多份公告，只要有一份写明情形描述就用它
    判定原因。
    """
    session = session or _session()
    # 不同公司的公告用词差别很大：「终止上市」「退市」「终止上市风险警示」
    # 「可能被终止上市」各占一部分，任何一个关键词单独用都会漏。逐个检索后
    # 按 announcementId 去重合并，才能把写明触发情形的公告都收齐。
    announcements = []
    seen_ids = set()
    for keyword in ("终止上市", "退市", "可能被终止上市", "终止上市风险"):
        for item in fetch_announcements(
            code, org_id, session=session, search_key=keyword
        ):
            key = item.get("announcementId") or item.get("adjunctUrl")
            if key in seen_ids:
                continue
            seen_ids.add(key)
            announcements.append(item)
    if not announcements:
        announcements = fetch_announcements(code, org_id, session=session)
    if not announcements:
        if is_pt_name(name):
            return DelistEvidence(
                code=code,
                title="",
                reason_key="financial",
                reason_label=REASON_LABEL["financial"],
                model_reason=MODEL_REASON["financial"],
                matched_rule="PT 特别处理（连续亏损）",
            )
        return DelistEvidence(code=code, error="no_announcements")

    decision = pick_decision_announcement(announcements)
    if decision is None:
        # 极老的公司连一份「终止上市公告」都没披露，只留下风险提示类公告。
        # 退市事实由交易所清单保证，这里只需要从风险提示里读出退市原因。
        evidence = _evidence_from_reason_sources(code, announcements, session)
        if evidence.error and is_pt_name(name):
            return DelistEvidence(
                code=code,
                title="",
                reason_key="financial",
                reason_label=REASON_LABEL["financial"],
                model_reason=MODEL_REASON["financial"],
                matched_rule="PT 特别处理（连续亏损）",
            )
        return evidence

    title = re.sub(r"<[^>]+>", "", decision.get("announcementTitle") or "")
    url = CNINFO_STATIC_PREFIX + (decision.get("adjunctUrl") or "")
    evidence = DelistEvidence(
        code=code,
        title=title,
        announcement_url=url,
        announcement_time=str(decision.get("announcementTime") or ""),
    )
    if not with_text:
        return evidence

    candidates = _candidate_announcements(announcements)
    best: Optional[DelistEvidence] = None
    first_error = ""
    for item in candidates:
        item_title = re.sub(r"<[^>]+>", "", item.get("announcementTitle") or "")
        item_url = CNINFO_STATIC_PREFIX + (item.get("adjunctUrl") or "")
        text, error = _download_text(item_url, session)
        if error:
            if not first_error:
                first_error = error
            continue
        reason_key, matched = classify_reason(text)
        if reason_key == "other":
            if best is None:
                best = DelistEvidence(
                    code=code,
                    title=item_title,
                    announcement_url=item_url,
                    announcement_time=str(item.get("announcementTime") or ""),
                    text=text,
                )
            continue
        best = DelistEvidence(
            code=code,
            title=item_title,
            announcement_url=item_url,
            announcement_time=str(item.get("announcementTime") or ""),
            text=text,
            reason_key=reason_key,
            reason_label=REASON_LABEL[reason_key],
            model_reason=MODEL_REASON[reason_key],
            matched_rule=matched,
        )
        break

    if best is None:
        evidence.error = first_error or "no_usable_text"
        return evidence
    if best.reason_key == "other":
        best.error = ""
    return best


def _evidence_from_reason_sources(
    code: str,
    announcements: List[dict],
    session: requests.Session,
    limit: int = 8,
) -> DelistEvidence:
    """没有终止上市公告时，从风险提示类公告里读退市原因。"""
    candidates = [
        item
        for item in announcements
        if is_reason_bearing_announcement(
            re.sub(r"<[^>]+>", "", item.get("announcementTitle") or "")
        )
    ][:limit]
    if not candidates:
        return DelistEvidence(code=code, error="no_decision_announcement")

    first_error = ""
    fallback: Optional[DelistEvidence] = None
    for item in candidates:
        item_title = re.sub(r"<[^>]+>", "", item.get("announcementTitle") or "")
        item_url = CNINFO_STATIC_PREFIX + (item.get("adjunctUrl") or "")
        text, error = _download_text(item_url, session)
        if error:
            if not first_error:
                first_error = error
            continue
        reason_key, matched = classify_reason(text)
        if reason_key == "other":
            if fallback is None:
                fallback = DelistEvidence(
                    code=code,
                    title=item_title,
                    announcement_url=item_url,
                    announcement_time=str(item.get("announcementTime") or ""),
                    text=text,
                )
            continue
        return DelistEvidence(
            code=code,
            title=item_title,
            announcement_url=item_url,
            announcement_time=str(item.get("announcementTime") or ""),
            text=text,
            reason_key=reason_key,
            reason_label=REASON_LABEL[reason_key],
            model_reason=MODEL_REASON[reason_key],
            matched_rule=matched,
        )

    if fallback is not None:
        return fallback
    return DelistEvidence(code=code, error=first_error or "no_usable_text")
