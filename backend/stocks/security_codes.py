"""A 股证券代码边界。

股票主目录、补数任务和 CSV 装载都依赖同一套代码规则。历史上这些入口分别用
``code.isdigit()`` 或 ``stock_info`` 是否包含代码来判断，债券代码一旦进入主目录
就会一路穿透到行情下载和 ClickHouse。本模块把“什么代码能进入股票链路”收口为
一个纯函数，调用方仍可按市场做更严格的判断。
"""

import re
from typing import Optional


_SIX_DIGITS = re.compile(r"^\d{6}$")

_PREFIXES_BY_MARKET = {
    "SH": frozenset({
        "600", "601", "603", "605", "688", "689",
    }),
    "SZ": frozenset({
        "000", "001", "002", "003", "004", "300", "301", "302",
    }),
    # 北交所现用 920；430/83x/87x 是迁移前仍需兼容的历史 A 股代码。
    "BJ": frozenset({
        "430",
        "830", "831", "832", "833", "834", "835", "836", "837", "838", "839",
        "870", "871", "872", "873", "874", "875", "876", "877", "878", "879",
        "920",
    }),
}


def normalize_market(market: Optional[str]) -> str:
    """把市场标识规范为 ``SH``/``SZ``/``BJ``；未知值返回空串。"""
    value = str(market or "").strip().upper()
    return value if value in _PREFIXES_BY_MARKET else ""


def infer_a_share_market(code: object) -> Optional[str]:
    """返回 A 股代码所属市场；非六位数字或非 A 股前缀返回 ``None``。"""
    value = str(code or "").strip()
    if not _SIX_DIGITS.fullmatch(value):
        return None
    prefix = value[:3]
    for market, prefixes in _PREFIXES_BY_MARKET.items():
        if prefix in prefixes:
            return market
    return None


def is_a_share_code(code: object, market: Optional[str] = None) -> bool:
    """判断代码是否为 A 股。

    传入市场时，代码前缀还必须与该市场一致；市场为空或未知时只按全市场 A 股
    前缀判断。这样既能挡住 110/111/113/115/019 等债券，也能挡住 200/900 B 股。
    """
    inferred = infer_a_share_market(code)
    if inferred is None:
        return False
    normalized = normalize_market(market)
    return not normalized or inferred == normalized
