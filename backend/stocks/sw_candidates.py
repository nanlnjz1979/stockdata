"""板块机会筛选：在「潜力/顺势」板块里按个股规则筛出候选。

背景（2026-11-22 事件研究结论，169 万样本）：
  - 「板块内最强」（个股 20 日涨幅 - 板块 20 日涨幅 ≥ 15pct）是**负向**因子：
    开启后 20 日胜率从 45.6% 掉到 37.0%、均值 +0.91% → -1.64%。所以它默认关闭，
    只作「已过热」的风险提示。
  - 「个股自身换手分位低」是唯一被证实的正向层（20 日胜率 48.5%、均值 +0.97%）。
  - 「涨幅质量」「基本面为正」基本中性，主要用于剔除噪音。

口径（与 ``research/divergence_stock_pick_study.py`` 对齐，改这里之前先看那份脚本）：
  - 板块相位复用 ``stocks/sw_cycle.py`` 的口径（拥挤度档 × 20 日方向）。
    注意 ``sw_congestion`` 表里存的历史分位是**全样本秩、含前视**，因此这里
    不用表里的分位值，而是按 as-of 扩张窗口重算：参照系是 2010-01-01 起
    至当日的序列。
  - 个股自身换手分位：expanding window as-of，参考窗自 2020-11-01 起
    （与研究脚本的 ``--history-start`` 默认值一致），当前值不参与自己的秩，
    使用平均秩定义，最少 60 个交易日历史。
  - 相对强度：个股 20 日涨幅 - 所属行业指数 20 日涨幅（百分点）。
  - 涨幅质量：最近 20 日内最大单日贡献占总涨幅的比例（对数收益近似），
    20 日总涨幅非正时返回 null。null 表示「这段时间根本没涨」，此时该规则判为
    不通过——研究脚本在统计分桶时把 null 算作通过（避免漏样本），但展示层
    必须诚实，不能给下跌的票打上「涨幅温和」的标签。
  - 基本面：按 ``visible_date`` as-of 取当时已披露的最新报告期，
    要求 ROE > 0 且经营现金流 > 0。

**不新建表**：个股换手分位在 ClickHouse 端用
``arrayCount(x -> x < today_t, hist)`` 算（实测全市场 5669 只约 1.3 秒）。
落表会把「今天的成分股回看历史」的偏差和可能算错的历史分位固化下来，
口径调整时只能整表重算。计算全部在请求时完成。

**已知偏差**：行业成分取 ``sw_industry_stocks`` 当前快照，没有历史版本，
所以回溯历史时存在幸存者偏差；本模块只用于当日筛选，不把结果当收益预测。
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from typing import Dict, List, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

# 与 sw_cycle.py 保持一致的拥挤度分档
CONGESTION_HOT = 75.0
CONGESTION_MID = 40.0

# 方向窗口：20 个交易日
RETURN_WINDOW = 20

# 计算分位所需的最短历史（交易日）
MIN_HISTORY = 60

# 行业拥挤度的 as-of 参考窗起点（与 sw_congestion 的 2010 起点一致）
INDUSTRY_HISTORY_START = "2010-01-01"

# 个股换手分位的 as-of 参考窗起点（与事件研究脚本默认值一致）
STOCK_HISTORY_START = "2020-11-01"

# 「已过热」判定：自身换手分位超过此值，仅作风险提示
OVERHEAT_QUANTILE = 90.0

# 规则默认阈值
DEFAULT_SELF_QUANTILE_MAX = 70.0
DEFAULT_REL_STRENGTH_MIN = 15.0
DEFAULT_SINGLE_DAY_SHARE_MAX = 0.40

# 规则默认开关：不拥挤与涨幅温和参与分组；基本面默认不硬筛；
# 「板块内强势」已被研究证伪为负向，默认关闭。
DEFAULT_ENABLE_NOT_CROWDED = True
DEFAULT_ENABLE_MODERATE_GAIN = True
DEFAULT_ENABLE_FUNDAMENTAL = False
DEFAULT_ENABLE_REL_STRONG = False

# 参与研究的板块相位：潜力（预热）与顺势（启动）
STUDY_PHASES = ("预热", "启动")

# 单次请求返回的最大候选数
MAX_CANDIDATES = 300

# 单个板块最多返回的候选数（避免巨型板块垄断）
MAX_PER_INDUSTRY = 5
MAX_OVERHEATED_PER_INDUSTRY = 2

# 分组排序：正向候选在前，警示在后。
GROUP_ORDER = {"notCrowded": 0, "moderate": 1, "other": 2, "overheated": 3}


class CandidateError(RuntimeError):
    """候选筛选计算或读取失败。"""


def _to_date(value) -> Optional[date]:
    """把 ClickHouse 返回的 Date/DateTime/字符串统一成 ``date``。"""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if value is None:
        return None
    text = str(value).strip()[:10]
    for fmt in ("%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def _sql_code_list(codes: Sequence[str]) -> str:
    """把股票/指数代码拼成 SQL IN 列表。

    只接受由调用方从库内取出的代码，仍然转义单引号，避免拼接出坏语句。
    """
    return ",".join("'%s'" % str(code).replace("'", "") for code in codes)


# ---------------------------------------------------------------------------
# 数据读取
# ---------------------------------------------------------------------------

def _resolve_as_of(conn, level: str, end: Optional[date]) -> date:
    """把请求日期落到「最近一个有拥挤度数据的交易日」。

    页面上用户点的是数据日期，但周末/节假日或数据晚到时，请求日期可能
    不是交易日。直接按自然日精确匹配会让接口在周末返回 404，体验上像
    「功能坏了」。这里只向前回退到最近一个已产出的交易日，不向未来取值。
    """
    params: Dict[str, object] = {"level": level}
    condition = "IndustryLevel = %(level)s"
    if end is not None:
        condition += " AND date <= %(end)s"
        params["end"] = end.isoformat()
    rows = conn.execute(
        f"SELECT max(toDate(date)) FROM sw_congestion WHERE {condition}",
        params,
    )
    value = rows[0][0] if rows else None
    resolved = _to_date(value)
    if resolved is None:
        raise CandidateError("所选日期没有可用的申万行业拥挤度数据")
    return resolved


def _industry_members(conn, level: str) -> Dict[str, List[str]]:
    """行业名 -> 成分股代码。成分取当前快照（表里没有历史版本）。"""
    column = "sw_first_level" if level == "1" else "sw_second_level"
    rows = conn.execute(
        f"SELECT {column} AS name, code FROM sw_industry_stocks "
        f"WHERE {column} != '' AND {column} != 'n/a'"
    )
    members: Dict[str, List[str]] = {}
    for name, code in rows:
        members.setdefault(str(name), []).append(str(code))
    return members


def _industry_index_codes(conn, level: str) -> Dict[str, str]:
    """行业名 -> 申万指数代码（去掉 .SI 后缀）。

    一级行业在 ``sw_congestion`` 里用名称编码，而 ``sw_index`` 用指数代码，
    所以需要一张名称到代码的映射。一级与二级的区分方式与 ``sw_cycle.py``
    一致：``parent_industry`` 为空是一级，否则是二级。
    """
    if level == "1":
        condition = "parent_industry = ''"
    else:
        condition = "parent_industry != '' AND industry_code LIKE '801%'"
    rows = conn.execute(
        "SELECT argMax(industry_name, timestamp) AS name, "
        "argMax(industry_code, timestamp) AS code "
        f"FROM sw_industry_data WHERE {condition} GROUP BY industry_code"
    )
    mapping: Dict[str, str] = {}
    for name, code in rows:
        if name and code:
            mapping[str(name)] = str(code).split(".")[0]
    return mapping


def _load_congestion_asof(conn, level: str, end: date) -> Dict[str, float]:
    """按 as-of 扩张窗口重算指定交易日的拥挤度分位。

    ``sw_congestion`` 表里存的分位是全样本秩（含前视），不能直接用。
    这里读原始的换手率与成交额占比，按 2010 起至当日的历史重算平均秩分位。
    当前值不参与自己的秩，与事件研究脚本保持一致。
    """
    rows = conn.execute(
        "SELECT toDate(date) AS day, IndustryName, "
        "argMax(turnoverRate, _version), argMax(amountRatio, _version) "
        "FROM sw_congestion WHERE IndustryLevel = %(level)s "
        "AND date >= %(history)s AND date <= %(end)s "
        "GROUP BY toDate(date), IndustryName",
        {"level": level, "history": INDUSTRY_HISTORY_START, "end": end.isoformat()},
    )
    raw: Dict[str, List[Tuple[date, float, float]]] = {}
    for day, name, turnover, ratio in rows:
        if turnover is None or ratio is None:
            continue
        raw.setdefault(str(name), []).append((day, float(turnover), float(ratio)))

    result: Dict[str, float] = {}
    for name, series in raw.items():
        series.sort()
        turn_sorted: List[float] = []
        ratio_sorted: List[float] = []
        for day, turnover, ratio in series:
            if day == end and len(turn_sorted) >= MIN_HISTORY:
                turn_q = _average_rank(turn_sorted, turnover)
                ratio_q = _average_rank(ratio_sorted, ratio)
                if turn_q is not None and ratio_q is not None:
                    result[name] = (turn_q + ratio_q) / 2.0
            turn_sorted.append(turnover)
            ratio_sorted.append(ratio)
    return result


def _average_rank(sorted_values: Sequence[float], value: float) -> Optional[float]:
    """平均秩百分位（0-100），与 sw_congestion.percentile 口径一致。"""
    if not sorted_values:
        return None
    import bisect
    total = len(sorted_values)
    less = bisect.bisect_left(sorted_values, value)
    equal = bisect.bisect_right(sorted_values, value) - less
    return 100.0 * (2 * less + equal + 1) / 2.0 / total


def _load_index_closes(
    conn, codes: Sequence[str], start: date, end: date
) -> Dict[str, Dict[date, float]]:
    """行业指数收盘价：代码 -> {日期: 收盘}。"""
    if not codes:
        return {}
    code_list = _sql_code_list(codes)
    rows = conn.execute(
        f"SELECT IndustryCode, toDate(date), argMax(indexClose, _version) "
        f"FROM sw_index WHERE IndustryCode IN ({code_list}) "
        f"AND date >= '{start.isoformat()}' AND date <= '{end.isoformat()}' "
        f"GROUP BY IndustryCode, toDate(date)"
    )
    closes: Dict[str, Dict[date, float]] = {}
    for code, day, close in rows:
        if close:
            closes.setdefault(str(code), {})[day] = float(close)
    return closes


def _load_stock_names(conn, codes: Sequence[str]) -> Dict[str, str]:
    """股票代码 -> 简称，用于前端列表与抽屉标题。"""
    if not codes:
        return {}
    code_list = _sql_code_list(codes)
    rows = conn.execute(
        f"SELECT code, argMax(name, _version) FROM stock_info "
        f"WHERE code IN ({code_list}) GROUP BY code"
    )
    return {str(code): str(name) for code, name in rows if name}


def _load_stock_metrics_via_ch(
    conn, codes: Sequence[str], end: date
) -> Dict[str, Dict]:
    """个股指标：20 日涨幅、自身换手分位、最大单日贡献占比、20 日日均成交额。

    全部在 ClickHouse 端算完再返回，避免历史行进入 Python 进程
    （实测直接拉全历史会把进程 OOM kill）。

    ``self_q`` 的口径必须与事件研究脚本一致：参考窗自 2020-11-01 起，
    当前值不参与自己的秩，平均秩定义，至少 60 个交易日历史。
    """
    if not codes:
        return {}
    code_list = _sql_code_list(codes)
    rows = conn.execute(
        f"""
        WITH
          base AS (
            SELECT code, toDate(date) AS day,
                   argMax(close, _version) AS close,
                   argMax(turnover, _version) AS turnover,
                   argMax(amount, _version) AS amount
            FROM stock_daily
            WHERE code IN ({code_list})
              AND date >= %(history)s AND date <= %(end)s
            GROUP BY code, day
          ),
          ordered AS (
            SELECT code, day, close, turnover, amount,
                   row_number() OVER (PARTITION BY code ORDER BY day) AS rn,
                   row_number() OVER (PARTITION BY code ORDER BY day DESC) AS rn_end,
                   lagInFrame(close) OVER (PARTITION BY code ORDER BY day
                       ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS prev_close
            FROM base
          ),
          enriched AS (
            SELECT code, day, close, turnover, amount, rn_end,
                   if(prev_close > 0 AND close > 0,
                      log(close / prev_close), NULL) AS log_ratio
            FROM ordered
          ),
          agg AS (
            SELECT code,
                   anyIf(close, rn_end = 1) AS close_last,
                   anyIf(close, rn_end = 21) AS close_20,
                   anyIf(turnover, rn_end = 1) AS today_turnover,
                   avgIf(amount, rn_end <= 20) AS amt20,
                   -- 换手历史排除当日：当前值不参与自己的秩。
                   arraySort(groupArrayIf(turnover,
                       rn_end > 1 AND turnover IS NOT NULL)) AS hist,
                   maxIf(log_ratio, rn_end <= 20) AS max_log,
                   if(anyIf(close, rn_end = 21) > 0 AND anyIf(close, rn_end = 1) > 0,
                      log(anyIf(close, rn_end = 1) / anyIf(close, rn_end = 21)),
                      NULL) AS total_log
            FROM enriched
            GROUP BY code
          )
        SELECT code,
               if(close_20 > 0, close_last / close_20 - 1, NULL) AS r20,
               if(length(hist) >= {MIN_HISTORY} AND today_turnover IS NOT NULL,
                  (arrayCount(x -> x < ifNull(today_turnover, 0), hist)
                   + (arrayCount(x -> x = ifNull(today_turnover, 0), hist) + 1) / 2.0)
                  * 100.0 / length(hist), NULL) AS self_q,
               if(total_log > 0 AND max_log IS NOT NULL,
                  least(1.0, greatest(0.0, max_log / total_log)), NULL) AS single_share,
               amt20,
               close_last
        FROM agg
        """,
        {"end": end.isoformat(), "history": STOCK_HISTORY_START},
    )
    metrics: Dict[str, Dict] = {}
    for code, r20, self_q, share, amt20, close_last in rows:
        metrics[str(code)] = {
            "r20": float(r20) if r20 is not None else None,
            "self_q": float(self_q) if self_q is not None else None,
            "single_share": float(share) if share is not None else None,
            "amt20": float(amt20) if amt20 is not None else None,
            "close": float(close_last) if close_last is not None else None,
        }
    return metrics


def _load_financials(
    conn, codes: Sequence[str], end: date
) -> Dict[str, Tuple[Optional[float], Optional[float]]]:
    """按 visible_date as-of 取每只股票当时已披露的最新报告期 ROE 与经营现金流。"""
    if not codes:
        return {}
    code_list = _sql_code_list(codes)
    rows = conn.execute(
        f"""
        SELECT code, visible_date,
               argMax(CM_ROE, _version) AS roe,
               argMax(CM_NOCF, _version) AS cash
        FROM stock_fin
        WHERE code IN ({code_list}) AND visible_date <= %(end)s
        GROUP BY code, visible_date
        """,
        {"end": end.isoformat()},
    )
    series: Dict[str, List[Tuple[date, Optional[float], Optional[float]]]] = {}
    for code, visible, roe, cash in rows:
        series.setdefault(str(code), []).append(
            (visible, float(roe) if roe is not None else None,
             float(cash) if cash is not None else None))
    result: Dict[str, Tuple[Optional[float], Optional[float]]] = {}
    for code, entries in series.items():
        entries.sort(key=lambda item: item[0])
        result[code] = (entries[-1][1], entries[-1][2])
    return result


# ---------------------------------------------------------------------------
# 计算
# ---------------------------------------------------------------------------

def compute_candidates(
    conn,
    level: str = "2",
    end: Optional[date] = None,
    self_quantile_max: float = DEFAULT_SELF_QUANTILE_MAX,
    rel_strength_min: float = DEFAULT_REL_STRENGTH_MIN,
    single_day_share_max: float = DEFAULT_SINGLE_DAY_SHARE_MAX,
    enable_not_crowded: bool = DEFAULT_ENABLE_NOT_CROWDED,
    enable_moderate_gain: bool = DEFAULT_ENABLE_MODERATE_GAIN,
    enable_fundamental: bool = DEFAULT_ENABLE_FUNDAMENTAL,
    enable_rel_strong: bool = DEFAULT_ENABLE_REL_STRONG,
) -> Dict:
    """算出候选个股与规则标记。

    返回 ``{"asOf", "industries", "stocks", "summary"}``：

    - ``industries``：当日处于「价格向上」的板块及其相位；
    - ``stocks``：这些板块里的个股，按「通过哪些规则」分组标记；
    - ``summary``：分组前的真实计数（列表会按板块与总量截断）。

    ``enableFundamental`` / ``enableRelStrong`` 是硬筛条件；不拥挤与
    涨幅温和是分组条件（默认开启），关闭后不会把个股归入该组。
    """
    level = str(level)
    if level not in ("1", "2"):
        raise CandidateError("level 只能是 1 或 2")

    as_of = _resolve_as_of(conn, level, end)
    members = _industry_members(conn, level)
    index_codes = _industry_index_codes(conn, level)
    if not members or not index_codes:
        raise CandidateError("没有可用的行业成分或指数映射")

    congestion = _load_congestion_asof(conn, level, as_of)
    if not congestion:
        raise CandidateError("所选日期没有可用的申万行业拥挤度数据")

    # 行业指数收盘：取足够长的历史以算 20 日动量（约 30 个自然日即可，
    # 多取到 160 天是为了容忍申万指数偶发缺日）。
    history_start = as_of - timedelta(days=160)
    closes = _load_index_closes(
        conn, sorted({c for c in index_codes.values() if c}), history_start, as_of)

    industry_momentum: Dict[str, float] = {}
    for name, code in index_codes.items():
        series = closes.get(code) or {}
        days = sorted(d for d in series if d <= as_of)
        if len(days) < RETURN_WINDOW + 1:
            continue
        base = series[days[-RETURN_WINDOW - 1]]
        last = series[days[-1]]
        if not base:
            continue
        industry_momentum[name] = last / base - 1.0

    # 只保留「价格向上」的板块；主升也返回，供前端说明它不参与候选。
    industries: List[Dict] = []
    for name in sorted(members):
        if name not in congestion or name not in industry_momentum:
            continue
        momentum = industry_momentum[name]
        if momentum <= 0:
            continue
        congestion_value = congestion[name]
        if congestion_value >= CONGESTION_HOT:
            phase = "主升"
        elif congestion_value >= CONGESTION_MID:
            phase = "启动"
        else:
            phase = "预热"
        industries.append({
            "name": name,
            "indexCode": index_codes.get(name),
            "phase": phase,
            "congestion": round(congestion_value, 2),
            "momentum20": round(momentum * 100, 2),
        })

    # 预热在前、启动在后、主升最后；同相位按拥挤度从低到高。
    phase_order = {"预热": 0, "启动": 1, "主升": 2}
    industries.sort(key=lambda item: (
        phase_order.get(item["phase"], 9), item["congestion"]))

    study_industries = [item for item in industries if item["phase"] in STUDY_PHASES]
    summary = {
        "industryCount": len(industries),
        "studyIndustryCount": len(study_industries),
        "candidateCount": 0,
        "overheatedCount": 0,
        "returnedCount": 0,
    }
    if not study_industries:
        return {"asOf": as_of.isoformat(), "industries": industries,
                "stocks": [], "summary": summary}

    codes = sorted({code for item in study_industries for code in members[item["name"]]})
    if not codes:
        return {"asOf": as_of.isoformat(), "industries": industries,
                "stocks": [], "summary": summary}

    metrics = _load_stock_metrics_via_ch(conn, codes, as_of)
    financials = _load_financials(conn, codes, as_of)
    names = _load_stock_names(conn, codes)

    all_rows: List[Dict] = []
    for item in study_industries:
        name = item["name"]
        industry_momentum_ratio = item["momentum20"] / 100.0
        for code in members[name]:
            row = metrics.get(code)
            if not row:
                continue
            r20 = row.get("r20")
            if r20 is None:
                continue
            rel = (r20 - industry_momentum_ratio) * 100.0
            self_q = row.get("self_q")
            share = row.get("single_share")
            roe, cash = financials.get(code, (None, None))

            rules = {
                "notCrowded": self_q is not None and self_q <= self_quantile_max,
                # 研究脚本里「单日贡献占比无定义」（20 日总涨幅 <= 0）记作通过，
                # 那是为了统计分桶不漏样本；页面上不能把 20 日跌了两成的票标成
                # 「涨幅温和」，因此总涨幅不为正时一律判不通过。
                "moderateGain": share is not None and share <= single_day_share_max,
                "fundamental": (roe is not None and roe > 0
                                and cash is not None and cash > 0),
                "relStrong": rel >= rel_strength_min,
            }
            overheated = self_q is not None and self_q >= OVERHEAT_QUANTILE

            # 硬筛：开启了基本面/相对强度时，不通过就不出现在结果里。
            if enable_fundamental and not rules["fundamental"]:
                continue
            if enable_rel_strong and not rules["relStrong"]:
                continue

            all_rows.append({
                "code": code,
                "name": names.get(code, ""),
                "industry": name,
                "industryCode": item["indexCode"],
                "industryPhase": item["phase"],
                "industryCongestion": item["congestion"],
                "return20": round(r20 * 100, 2),
                "relStrength": round(rel, 2),
                "selfTurnoverQuantile": round(self_q, 1) if self_q is not None else None,
                "singleDayShare": round(share, 3) if share is not None else None,
                "amount20": round(row.get("amt20") or 0.0, 2),
                "roe": roe,
                "operatingCashFlow": cash,
                "rules": rules,
                "overheated": overheated,
                "group": _group_of(
                    rules, overheated,
                    enable_not_crowded=enable_not_crowded,
                    enable_moderate_gain=enable_moderate_gain),
            })

    summary["candidateCount"] = sum(
        1 for row in all_rows
        if not row["overheated"] and row["group"] in ("notCrowded", "moderate"))
    summary["overheatedCount"] = sum(1 for row in all_rows if row["overheated"])

    # 每个板块内部先选正向候选（不拥挤优先、自身分位低优先），
    # 再单独保留少量过热警示，避免巨型板块把 300 条额度吃光。
    by_industry: Dict[str, List[Dict]] = {}
    for row in all_rows:
        by_industry.setdefault(row["industry"], []).append(row)

    selected: List[Dict] = []
    for name, rows in by_industry.items():
        positive = [row for row in rows
                    if not row["overheated"] and row["group"] != "overheated"]
        positive.sort(key=lambda row: _positive_sort_key(row))
        selected.extend(positive[:MAX_PER_INDUSTRY])
        hot = [row for row in rows if row["overheated"]]
        hot.sort(key=lambda row: (-(row["selfTurnoverQuantile"] or 0.0),
                                  -row["return20"]))
        selected.extend(hot[:MAX_OVERHEATED_PER_INDUSTRY])

    selected.sort(key=_result_sort_key)
    selected = selected[:MAX_CANDIDATES]
    summary["returnedCount"] = len(selected)

    return {
        "asOf": as_of.isoformat(),
        "industries": industries,
        "stocks": selected,
        "summary": summary,
    }


def _group_of(
    rules: Dict[str, bool],
    overheated: bool,
    enable_not_crowded: bool = True,
    enable_moderate_gain: bool = True,
) -> str:
    """候选分组：不拥挤 / 涨幅温和 / 已过热 / 其余。

    过热优先于一切：它只作风险提示，不能因为同时满足正向规则就伪装成候选。
    「板块内强势」不参与分组（研究证伪），只作为每条记录上的证据字段。
    """
    if overheated:
        return "overheated"
    if enable_not_crowded and rules["notCrowded"]:
        return "notCrowded"
    if enable_moderate_gain and rules["moderateGain"]:
        return "moderate"
    return "other"


def _positive_sort_key(row: Dict) -> Tuple:
    """正向候选排序：组优先级 → 自身换手分位低 → 相对强度低。

    相对强度按**从低到高**排，是因为研究结论与直觉相反：板块内最强
    是负向因子。这里不把「低」说成买入理由，只是让默认顺序不指向
    已经跑得最猛的票。
    """
    return (
        GROUP_ORDER.get(row["group"], 9),
        row["selfTurnoverQuantile"] if row["selfTurnoverQuantile"] is not None else 999.0,
        row["relStrength"],
    )


def _result_sort_key(row: Dict) -> Tuple:
    """整表排序：正向组在前，过热警示最后；组内按自身换手分位。"""
    if row["group"] == "overheated":
        return (GROUP_ORDER["overheated"],
                -(row["selfTurnoverQuantile"] or 0.0),
                row["code"])
    return (
        GROUP_ORDER.get(row["group"], 9),
        row["selfTurnoverQuantile"] if row["selfTurnoverQuantile"] is not None else 999.0,
        row["relStrength"],
        row["code"],
    )
