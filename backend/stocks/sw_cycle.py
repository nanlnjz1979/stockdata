"""申万行业周期状态计算（请求时计算，不落库）。

用途：回答「这个板块现在处于涨跌的哪个阶段」。拥挤度只描述资金热度，
看不出方向；本模块把**拥挤度水平**与**价格方向**组合成六种状态。

口径（与 ``research/congestion_cycle_study.py`` 的相位规则一致，
但方向轴换成真实价格收益）：

- 拥挤度 ``C``：``(turnoverRateFQuantile + amountCongestionQuantile) / 2``，
  即等权换手率分位与成交额占比分位的均值，0-100。
- 方向 ``R``：行业指数 20 个交易日涨跌幅（``sw_index.indexClose`` 复合）。
- 拥挤度档：``C >= 75`` 热、``40 <= C < 75`` 中、``C < 40`` 冷。

状态（方向 × 拥挤度档）：

=========  ==========  ====================================
状态       方向         含义
=========  ==========  ====================================
主升       上涨且拥挤   强势上行且资金已热，风险最高
启动       上涨且中等   价格转强、拥挤度尚未过热
预热       上涨且拥挤低 刚从底部启动，资金还没跟
退潮       下跌且拥挤   资金未撤、价格先行回落
降温       下跌且中等   高温回落
冰点       下跌且拥挤低 资金与价格双低
=========  ==========  ====================================

**只用截至当日的数据**：方向用 t 日及以前的收盘价，拥挤度用 t 日分位，
不含任何未来信息。

**数据源**：``sw_congestion_v``（拥挤度分位）与 ``sw_index_v``（申万指数收盘）。
两者都是已落库的既有表，本模块不新建表、不写库。

**限制**：申万指数行情自 2021-01 起，一级行业中部分（如煤炭、石油石化等
后设一级行业）自 2021-12 起，因此状态序列的起点比拥挤度晚；无法计算
方向的历史区间返回 ``None``，不臆造。
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

# 状态取值。中文标签直接对外，Helix 只透传不翻译。
PHASE_MAIN = "主升"
PHASE_START = "启动"
PHASE_WARM = "预热"
PHASE_COOL = "降温"
PHASE_EXIT = "退潮"
PHASE_COLD = "冰点"
PHASE_UNKNOWN = "未知"

PHASES = (PHASE_MAIN, PHASE_START, PHASE_WARM, PHASE_COOL, PHASE_EXIT, PHASE_COLD)

# 拥挤度分档阈值
CONGESTION_HOT = 75.0
CONGESTION_MID = 40.0

# 方向窗口：20 个交易日
RETURN_WINDOW = 20

# 计算方向所需的历史长度（含窗口与停牌缓冲）。申万指数偶尔缺日，
# 多取 40 个自然日避免刚好不够。
LOOKBACK_CALENDAR_DAYS = 40

# 单次请求返回的最大交易日数，与拥挤度接口保持一致
MAX_DAYS = 250
DEFAULT_DAYS = 30

# 申万指数代码：拥挤度一级行业用名称编码，这里映射到 sw_index 的代码。
# 来源：sw_industry_data 中 parent_industry 为空的一级行业。


class CycleError(RuntimeError):
    """周期状态计算或读取失败。"""


def _to_date(value) -> Optional[date]:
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


def classify(congestion: Optional[float], momentum: Optional[float]) -> str:
    """按「拥挤度档 × 价格方向」给出周期状态。

    任一输入缺失时返回 ``未知``——不拿缺数据硬凑一个状态，避免前端
    把「算不出来」显示成真实信号。

    :param congestion: 拥挤度分位（0-100），两个拥挤度分位的均值
    :param momentum: 20 日涨跌幅（小数比，0.01 表示 1%）
    """
    if congestion is None or momentum is None:
        return PHASE_UNKNOWN
    rising = momentum > 0
    if congestion >= CONGESTION_HOT:
        return PHASE_MAIN if rising else PHASE_EXIT
    if congestion >= CONGESTION_MID:
        return PHASE_START if rising else PHASE_COOL
    return PHASE_WARM if rising else PHASE_COLD


def _level_one_index_codes(conn) -> Dict[str, str]:
    """一级行业名 → 申万指数代码（去掉 ``.SI`` 后缀）。

    一级行业在 ``sw_congestion`` 里用名称编码（``L1:<名称>``），
    而 ``sw_index`` 用指数代码，所以需要一张名称→代码的映射。
    映射源是 ``sw_industry_data`` 中 ``parent_industry`` 为空的一级行业，
    与拥挤度计算模块取二级代码的方式一致。
    """
    rows = conn.execute(
        """
        SELECT argMax(industry_name, timestamp) AS name,
               argMax(industry_code, timestamp) AS code
        FROM sw_industry_data
        WHERE parent_industry = ''
        GROUP BY industry_code
        """
    )
    mapping: Dict[str, str] = {}
    for name, code in rows:
        if not name or not code:
            continue
        mapping[str(name)] = str(code).split(".")[0]
    return mapping


def _second_level_index_codes(conn) -> Dict[str, str]:
    """二级行业名 → 申万指数代码（去掉 ``.SI`` 后缀）。"""
    rows = conn.execute(
        """
        SELECT argMax(industry_name, timestamp) AS name,
               argMax(industry_code, timestamp) AS code
        FROM sw_industry_data
        WHERE parent_industry != '' AND industry_code LIKE '801%'
        GROUP BY industry_code
        """
    )
    mapping: Dict[str, str] = {}
    for name, code in rows:
        if not name or not code:
            continue
        mapping[str(name)] = str(code).split(".")[0]
    return mapping


def _load_congestion(conn, level: str, start: date, end: date) -> Dict[str, Dict[str, float]]:
    """读取区间内每个行业的每日拥挤度分位（两个分位的均值）。

    返回 ``{行业名: {日期: 拥挤度}}``。直接读基表 ``sw_congestion`` 并按
    ``(IndustryCode, date)`` 取 ``argMax(_version)``，避免 ReplacingMergeTree
    异步合并期间读到同一 key 的多个版本。
    """
    rows = conn.execute(
        """
        SELECT toDate(date) AS day,
               IndustryName,
               (argMax(turnoverRateFQuantile, _version)
                + argMax(amountCongestionQuantile, _version)) / 2 AS congestion
        FROM sw_congestion
        WHERE IndustryLevel = %(level)s
          AND date >= %(start)s AND date <= %(end)s
        GROUP BY IndustryName, date
        """,
        {"level": level, "start": start.isoformat(), "end": end.isoformat()},
    )
    series: Dict[str, Dict[str, float]] = {}
    for day, name, value in rows:
        if value is None:
            continue
        series.setdefault(str(name), {})[str(day)[:10]] = float(value)
    return series


def _load_closes(conn, codes: Sequence[str], start: date, end: date) -> Dict[str, Dict[str, float]]:
    """读取区间内每个申万指数的每日收盘价。

    返回 ``{指数代码: {日期: 收盘价}}``。
    """
    if not codes:
        return {}
    code_list = ",".join("'%s'" % code.replace("'", "") for code in codes)
    rows = conn.execute(
        f"""
        SELECT toDate(date) AS day,
               IndustryCode,
               argMax(indexClose, _version) AS close
        FROM sw_index
        WHERE IndustryCode IN ({code_list})
          AND date >= %(start)s AND date <= %(end)s
        GROUP BY IndustryCode, date
        """,
        {"start": start.isoformat(), "end": end.isoformat()},
    )
    closes: Dict[str, Dict[str, float]] = {}
    for day, code, close in rows:
        if close is None:
            continue
        closes.setdefault(str(code), {})[str(day)[:10]] = float(close)
    return closes


def _momentum(closes: Dict[str, float], dates: Sequence[str]) -> Dict[str, Optional[float]]:
    """按交易日序列算 20 日涨跌幅。

    用**交易日下标**而不是自然日：申万指数偶尔缺日，按自然日回看会少算
    实际交易日。序列不足窗口长度时返回 ``None``。
    """
    result: Dict[str, Optional[float]] = {}
    window = RETURN_WINDOW
    for index in range(len(dates)):
        if index < window:
            result[dates[index]] = None
            continue
        base = closes.get(dates[index - window])
        last = closes.get(dates[index])
        if not base or not last:
            result[dates[index]] = None
            continue
        result[dates[index]] = last / base - 1.0
    return result


def compute_cycles(
    conn,
    level: str = "2",
    days: int = DEFAULT_DAYS,
    end: Optional[date] = None,
) -> Dict:
    """计算行业周期状态快照。

    返回 ``{"dates": [...], "levels": {"1": [...], "2": [...]}}``，
    每个行业含状态、拥挤度、20 日涨跌幅与 5/20 日涨跌幅。

    计算全部在请求时完成：状态是「当前」的判断，落库反而会让口径调整
    时的历史值与新值不一致。原始数据全部来自既有表，不新增任何表。
    """
    level = str(level)
    if level not in ("1", "2"):
        raise CycleError("level 只能是 1 或 2")
    days = max(1, min(int(days), MAX_DAYS))
    end = end or date.today()
    # 多取一段历史用于计算 20 日方向；区间上界仍按 end 截断。
    history_start = end - timedelta(days=LOOKBACK_CALENDAR_DAYS * 3 + days * 2)

    congestion = _load_congestion(conn, level, history_start, end)
    if not congestion:
        raise CycleError("所选区间没有申万行业拥挤度数据")

    code_map = _level_one_index_codes(conn) if level == "1" else _second_level_index_codes(conn)
    closes = _load_closes(conn, sorted(set(code_map.values())), history_start, end)

    industries: List[Dict] = []
    for name, by_day in congestion.items():
        index_code = code_map.get(name)
        close_by_day = closes.get(index_code, {}) if index_code else {}
        days_sorted = sorted(by_day)
        momentum = _momentum(close_by_day, days_sorted)
        # 只保留窗口内的日期，输出窗口由调用方按 days 截断
        industries.append({
            "name": name,
            "indexCode": index_code,
            "byDay": by_day,
            "momentum": momentum,
            "closeByDay": close_by_day,
        })
    return {"industries": industries, "end": end}


def build_payload(
    conn,
    level: str = "2",
    days: int = DEFAULT_DAYS,
    end: Optional[date] = None,
) -> Dict:
    """生成契约响应体。

    与拥挤度接口一致的结构：``dates`` 是日期轴，``levels`` 按层级分组，
    每个行业给出最新状态与两条收益序列。
    """
    computed = compute_cycles(conn, level=level, days=days, end=end)
    days = max(1, min(int(days), MAX_DAYS))
    end = computed["end"]

    # 日期轴取拥挤度与指数收盘的交集：状态需要两者都有数据。
    all_dates = sorted({
        day
        for item in computed["industries"]
        for day in item["byDay"]
        if day <= end.isoformat()
    })
    dates = all_dates[-days:]
    if not dates:
        raise CycleError("所选区间没有可用的交易日")

    industries: List[Dict] = []
    for item in computed["industries"]:
        by_day = item["byDay"]
        momentum = item["momentum"]
        close_by_day = item["closeByDay"]
        close_dates = sorted(close_by_day)

        latest_day = None
        latest_congestion = None
        latest_momentum = None
        # 热力图需要逐日状态：按输出日期轴给每个点位标下标，
        # 形状与拥挤度契约的 series 点位一致（[下标, 值]）。
        phase_points: List[List] = []
        congestion_points: List[List] = []
        for index, day in enumerate(dates):
            congestion_value = by_day.get(day)
            if congestion_value is None:
                continue
            phase_points.append([index, classify(congestion_value, momentum.get(day))])
            congestion_points.append([index, round(congestion_value, 2)])
        for day in reversed(dates):
            if day in by_day:
                latest_day = day
                latest_congestion = by_day[day]
                latest_momentum = momentum.get(day)
                break
        if latest_day is None:
            continue

        industries.append({
            "name": item["name"],
            "indexCode": item["indexCode"],
            "date": latest_day,
            "phase": classify(latest_congestion, latest_momentum),
            "congestion": round(latest_congestion, 2),
            "momentum20": round(latest_momentum * 100, 2) if latest_momentum is not None else None,
            "return5": _percent_return(close_by_day, close_dates, latest_day, 5),
            "return20": _percent_return(close_by_day, close_dates, latest_day, 20),
            # 逐日序列：状态序列给热力图上色，拥挤度序列给悬浮提示。
            "phaseSeries": phase_points,
            "congestionSeries": congestion_points,
        })

    # 按状态强弱排序：先退潮（风险最高）、再主升（强势但拥挤），
    # 启动/预热居中，冰点最后（资金与价格双低）。
    order = {PHASE_EXIT: 0, PHASE_MAIN: 1, PHASE_COOL: 2, PHASE_START: 3,
             PHASE_WARM: 4, PHASE_COLD: 5, PHASE_UNKNOWN: 6}
    industries.sort(key=lambda item: (order.get(item["phase"], 9), -item["congestion"]))

    return {
        "contractVersion": "1.1.0",
        "success": True,
        "market": "CN_A",
        "coverageEnd": dates[-1],
        "dates": dates,
        "levels": {level: industries},
    }


def _percent_return(
    close_by_day: Dict[str, float],
    close_dates: Sequence[str],
    day: str,
    window: int,
) -> Optional[float]:
    """截至 ``day`` 的 N 个交易日涨跌幅（百分数）。

    用交易日下标回看，保证「N 日」是 N 个交易日而非 N 个自然日。
    单位统一为百分数（1.5 表示 1.5%），与 ``momentum20`` 一致。
    """
    if day not in close_by_day:
        return None
    try:
        index = list(close_dates).index(day)
    except ValueError:
        return None
    if index < window:
        return None
    base = close_by_day.get(close_dates[index - window])
    last = close_by_day.get(day)
    if not base or not last:
        return None
    return round((last / base - 1.0) * 100, 2)

