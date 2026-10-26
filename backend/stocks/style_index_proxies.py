"""申万风格指数 → 可交易 ETF 代理。

风格指数本身不可交易：它们是申万编制的价格指数，没有对应的 ETF/期货，券商
下单接口也不认 801xxx 代码。要把风格轮动落到回测/实盘，必须给每个风格腿指定
一个可交易的代理。

这里维护的是**人工映射**，ETF 代码是唯一真值，`label` 只用于展示（正式名称
以 `etf_info` 表为准）。原则：

- 只给「有合理代理」的指数配 ETF；配不出的显式置 ``None`` 并写明原因，不硬凑。
- ``alternatives`` 是备选，主代理停牌或流动性不足时替换。
- 代理只是**近似暴露**，不等于指数本身：跟踪误差、行业集中度、规模都不同。
  回测里拿 ETF 当执行标的时，信号仍应来自风格指数。

维护方式：新增/调整映射直接改本文件；接口
``GET /api/stocks/analysis/style-indices/proxies`` 会带上每只 ETF 的
最新行情可用性，便于发现「映射了但没数据」的情况。
"""

from typing import Dict, List, Optional

# 风格指数代码 -> 代理配置。
# etf: 主代理代码；None 表示暂无合适代理。
# alternatives: 备选 ETF 代码（按优先级）。
# note: 为什么这样选 / 为什么没有代理。
STYLE_INDEX_PROXIES: Dict[str, dict] = {
    # ---- 规模：宽基 ETF 是最直接的代理 ----
    "801811": {
        "etf": "510300", "label": "沪深300ETF",
        "alternatives": ["510050"],
        "note": "大盘市值暴露；510050 上证50 更偏超大盘",
    },
    "801812": {
        "etf": "510500", "label": "中证500ETF",
        "alternatives": [],
        "note": "中盘市值暴露",
    },
    "801813": {
        "etf": "512100", "label": "中证1000ETF",
        "alternatives": ["159845"],
        "note": "小盘市值暴露；中证1000 比创业板更接近小盘口径",
    },

    # ---- 估值：成长用创业板，价值用红利低波 ----
    "801821": {
        "etf": "159915", "label": "创业板ETF",
        "alternatives": ["588000"],
        "note": "高市盈率≈成长；创业板/科创50 是高估值成长的代表",
    },
    "801822": {
        "etf": "510300", "label": "沪深300ETF",
        "alternatives": [],
        "note": "中市盈率没有专门 ETF，用市场平均（沪深300）近似",
    },
    "801823": {
        "etf": "512890", "label": "红利低波ETF",
        "alternatives": ["510880"],
        "note": "低市盈率≈价值；红利低波是低估值高股息的代表",
    },
    "801831": {
        "etf": "159915", "label": "创业板ETF",
        "alternatives": ["588000"],
        "note": "高市净率≈成长",
    },
    "801832": {
        "etf": "510300", "label": "沪深300ETF",
        "alternatives": [],
        "note": "中市净率没有专门 ETF，用市场平均近似",
    },
    "801833": {
        "etf": "512890", "label": "红利低波ETF",
        "alternatives": ["510880"],
        "note": "低市净率≈价值",
    },

    # ---- 股价：没有按股价分档的 ETF，只能按风格近似 ----
    "801841": {
        "etf": "510050", "label": "上证50ETF",
        "alternatives": ["510300"],
        "note": "高价股偏大盘龙头，用上证50 近似",
    },
    "801842": {
        "etf": "510300", "label": "沪深300ETF",
        "alternatives": [],
        "note": "中价股没有专门 ETF，用市场平均近似",
    },
    "801843": {
        "etf": "512100", "label": "中证1000ETF",
        "alternatives": ["159845"],
        "note": "低价股偏中小盘，用中证1000 近似",
    },

    # ---- 业绩：只有绩优股有合理代理 ----
    "801851": {
        "etf": None, "label": "",
        "alternatives": [],
        "note": "没有跟踪亏损股的 ETF，建议用代表股或放弃该腿",
    },
    "801852": {
        "etf": None, "label": "",
        "alternatives": [],
        "note": "没有跟踪微利股的 ETF，建议用代表股或放弃该腿",
    },
    "801853": {
        "etf": "510880", "label": "红利ETF",
        "alternatives": ["512890"],
        "note": "绩优股≈高盈利质量，红利 ETF 的选股偏绩优高分红",
    },

    # ---- 其他 ----
    "801863": {
        "etf": None, "label": "",
        "alternatives": [],
        "note": "没有跟踪新股/次新股的 ETF，建议放弃该腿",
    },
}


def proxy_config(code: str) -> Optional[dict]:
    """返回某个风格指数的代理配置；未登记返回 None。"""
    return STYLE_INDEX_PROXIES.get(str(code or ""))


def proxy_code(code: str) -> Optional[str]:
    """返回主代理 ETF 代码；没有代理返回 None。"""
    config = proxy_config(code)
    return (config or {}).get("etf")


def all_proxy_codes() -> List[str]:
    """所有映射到的 ETF 代码（主代理 + 备选），去重排序。"""
    codes = set()
    for config in STYLE_INDEX_PROXIES.values():
        if config.get("etf"):
            codes.add(config["etf"])
        codes.update(config.get("alternatives") or [])
    return sorted(codes)
