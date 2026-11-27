"""申万行业拥挤度计算。

口径（与乐咕乐股「行业拥挤度」一致，已用官方数值逐日校验，秩相关 0.91/0.85）：

- 指标1 等权换手率分位：行业成分股换手率的**算术平均**（等权），在历史序列中的分位。
  注意：不能用 akshare ``sw_index.turnoverRate``（那是市值加权的行业指数换手率），
  用它复算与乐咕的误差是一到四倍。
- 指标2 成交额占比分位：行业成分股成交额之和 ÷ 全市场成交额，在历史序列中的分位。
  同样不能用 akshare ``sw_index.amountRatio``。

分位数定义：每个交易日只使用「截至该日」的历史序列计算 mid-rank 百分位
（扩张窗口），历史起点 2010-01-01。这样历史分位不会随未来数据变化，回测
读取的历史序列才是 point-in-time；最新交易日的值与全样本秩相同。
历史起点固定为 2010-01-01。新交易日的分位只追加、不会因后续行情回改；
只有行业成分快照变化时，受影响行业的历史值才会重算。

**前视偏差**：成分股取 ``sw_industry_stocks`` 当前快照（该表无历史版本），
所以用本模块回溯历史隐含「用今天的成分股回溯」。截面比较受影响小，
时序择时需谨慎。这一点在数据集目录的 limitations 里显式声明。
"""

from __future__ import annotations

import bisect
import logging
from datetime import date, datetime
from typing import Dict, Iterable, Iterator, List, Optional, Sequence, Tuple

from stocks.trading_calendar import (
    CalendarSyncError,
    get_projected_days,
    get_published_calendar,
    resolve_reference_date,
)

logger = logging.getLogger(__name__)

# 分位数的回看起点。乐咕用全历史，本地用 2010 起算与乐咕最接近（实测中位误差最小）。
HISTORY_START = "2010-01-01"

TABLE = "sw_congestion"
LEVEL_FIRST = "1"
LEVEL_SECOND = "2"

# 极端拥挤阈值：分位 >= 80 视为拥挤。前端与目录说明共用这一口径。
CONGESTION_THRESHOLD = 80.0

# 行业归属是当前快照，股票日线里允许存在极少数尚未映射的新股/退市股。
# 低于该比例时不重算，避免用残缺行业口径覆盖已有结果。
MIN_MAPPING_RATE = 95.0
MARKET = "CN_A"


class CongestionError(RuntimeError):
    """拥挤度计算或写入失败。"""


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


def percentile(sorted_values: Sequence[float], value: float) -> Optional[float]:
    """返回 ``value`` 在 ``sorted_values`` 中的百分位（0-100）。

    ``sorted_values`` 必须已升序。采用标准「平均秩」定义（等同 pandas
    ``rank(pct=True, method='average')``）：

    - 严格小于 ``value`` 的个数为 ``less``、等于的个数为 ``eq``；
    - 名次区间是 ``[less+1, less+eq]``，取中点作为平均秩；
    - 百分位 = 平均秩 / 总数。

    并列值取平均秩而不是任取其一，避免同值行业因微小浮点差异被判成不同
    分位；序列最大值落在 100 分位上，「当前最拥挤」才能被正确识别。
    """
    if not sorted_values:
        return None
    total = len(sorted_values)
    less = bisect.bisect_left(sorted_values, value)
    equal = bisect.bisect_right(sorted_values, value) - less
    average_rank = (2 * less + equal + 1) / 2.0
    return 100.0 * average_rank / total


def expanding_percentiles(values: Sequence[float]) -> List[float]:
    """返回序列中每个位置在「截至该位置」的历史中的平均秩百分位（0-100）。

    与 :func:`percentile` 的并列值口径完全一致（名次区间取中点），区别只在
    参照系：这里第 t 个值只与 ``values[0..t]`` 比较，而不是整段序列。

    这是回测可用的口径。旧实现用整段历史排序后给每一天打分，某一天的分位会
    随之后的新数据改变——最新一天看不出问题（全样本秩恰好等于 as-of 秩），
    但历史序列实际上包含了未来信息。用扩张窗口后，历史值一旦生成就不再变化。

    实现用 Fenwick 树维护已出现值的计数，复杂度 O(n log n)；162 个行业 ×
    约 4100 个交易日 × 两个指标可以在秒级完成，避免逐日 bisect 插入的 O(n²)。
    """
    if len(values) == 0:
        return []

    ordered = sorted(set(values))
    rank_of = {value: index for index, value in enumerate(ordered)}
    tree = [0] * (len(ordered) + 1)

    def add(index: int) -> None:
        index += 1
        while index < len(tree):
            tree[index] += 1
            index += index & -index

    def prefix(index: int) -> int:
        """返回排名 < index 的已出现值个数。"""
        total = 0
        while index > 0:
            total += tree[index]
            index -= index & -index
        return total

    result: List[float] = []
    for position, value in enumerate(values):
        rank = rank_of[value]
        less = prefix(rank)                       # 严格更小的已出现值
        equal_prior = prefix(rank + 1) - less     # 相等的已出现值（不含当前）
        # 含当前值后，名次区间是 [less+1, less+equal_prior+1]，取中点。
        average_rank = less + (equal_prior + 2) / 2.0
        result.append(100.0 * average_rank / (position + 1))
        add(rank)
    return result


def industry_code(level: str, key: str) -> str:
    """统一行业编码：一级用 ``L1:<名称>``，二级用 ``L2:<申万指数代码>``。

    二级用申万指数代码（如 ``801011.SI``）而不是行业名，因为行业名可能重名
    或被改写；一级没有对应的申万指数代码可用（sw_index 里 801 前缀同时含一二级），
    故用名称编码并在表内标注层级。
    """
    if level == LEVEL_FIRST:
        return f"L1:{key}"
    if level == LEVEL_SECOND:
        return f"L2:{key}"
    raise CongestionError(f"未知行业层级: {level!r}")


def _fetch_second_level_codes(conn) -> Dict[str, str]:
    """取二级行业名 → 申万指数代码的映射。

    ``sw_industry_data`` 的 ``parent_industry`` 非空表示这是一级行业下的二级。
    用 ``argMax(timestamp)`` 取最新一条，避免同一行业的多版本行导致重复。
    """
    sql = """
    SELECT argMax(industry_name, timestamp) AS name,
           argMax(industry_code, timestamp) AS code
    FROM sw_industry_data
    WHERE parent_industry != '' AND industry_code LIKE '801%'
    GROUP BY industry_code
    """
    mapping: Dict[str, str] = {}
    for name, code in conn.execute(sql):
        if name and code:
            mapping[str(name)] = str(code)
    return mapping


def _source_result(status, message, checks, issues=None):
    return {
        "ready": status == "ready",
        "status": status,
        "message": message,
        "checks": checks,
        "issues": list(issues or []),
    }


def validate_congestion_sources(conn, now=None) -> dict:
    """检查拥挤度重算所需的源数据是否完整。

    检查口径与 ``compute_rows`` 保持一致：目标交易日必须有股票日线，行业归属
    表和二级行业代码映射必须可用，且目标日股票中至少 ``MIN_MAPPING_RATE`` 能
    匹配到一级行业。交易日历处于投影区或当前日期超出覆盖范围时抛
    ``CalendarSyncError``，由调用方返回 503，不能静默降级成工作日判断。

    **目标交易日是「最近一个已开市日」**：周末与节假日当天同样走完整校验，
    目标日回退到最近的交易日。因此周六手动重算可以补上前一次失败漏掉的
    交易日，而不是一句「非交易日，无需重算」把缺口永久留下。

    **分母只统计沪深股票**：申万行业分类不覆盖北交所，``sw_industry_stocks``
    里没有任何北交所代码，因此当日北交所股票（``market='BJ'``）天然无法匹配
    一级行业。若把它们计入分母，匹配率会被结构性稀释（2026-11-16 实测
    5215/5572 = 93.59%，明明申万覆盖范围内覆盖充分却误判不合格），导致
    18:20 的每日任务连续返回 failed、结果表永不更新。分母限定为沪深在册
    股票后同日为 5215/5217 = 99.96%。
    """
    now = now or datetime.now()
    calendar = get_published_calendar(MARKET)
    projected = get_projected_days(MARKET)
    today = now.date()

    if today not in calendar:
        raise CalendarSyncError(f"日期{today}超出交易日历覆盖范围")
    if today in projected:
        raise CalendarSyncError(
            f"日期{today}处于工作日投影区（数据源未覆盖），无法判定是否为交易日"
        )

    open_days = sorted(
        day for day, is_open in calendar.items()
        if is_open and day not in projected
    )
    # 目标交易日是「最近一个已开市日」，不是「今天」。
    #
    # 这里刻意**不**做「今天非交易日就跳过」的短路：周末/节假日当天补算，
    # 正是把上一次失败漏掉的交易日补回来的时机。2026-11-22（周六）就是因此
    # 把 11-19、11-20 两天永久漏在表外（sw_congestion 停在 11-18）——
    # 前一天 18:20 的任务因源数据未就绪失败，后一天又以「非交易日」为由跳过，
    # 中间的缺口再没有任何计划会补。
    target = resolve_reference_date(now, open_days, True)
    target_text = target.isoformat()

    latest_rows = conn.execute("SELECT max(date) FROM stock_daily")
    latest = _to_date(latest_rows[0][0]) if latest_rows and latest_rows[0] else None
    latest_text = latest.isoformat() if latest else None

    daily_rows = conn.execute(
        "SELECT count() FROM stock_daily WHERE date = %(date)s",
        {"date": target_text},
    )
    target_daily_count = int((daily_rows[0][0] if daily_rows and daily_rows[0] else 0) or 0)

    industry_rows = conn.execute(
        "SELECT count() FROM sw_industry_stocks_v WHERE sw_first_level != ''"
    )
    industry_count = int((industry_rows[0][0] if industry_rows and industry_rows[0] else 0) or 0)
    second_level = _fetch_second_level_codes(conn)

    # 分母只取沪深在册股票：申万分类不覆盖北交所，北交所股票永远匹配不到
    # 一级行业，计入分母只会稀释匹配率。market 取 stock_info_v 的最新版本，
    # 与匹配数同源。
    daily_stock_rows = conn.execute(
        """
        SELECT uniqExact(d.code)
        FROM stock_daily d
        INNER JOIN stock_info_v i ON d.code = i.code
        WHERE d.date = %(date)s AND i.market IN ('SH', 'SZ')
        """,
        {"date": target_text},
    )
    daily_stocks = int((daily_stock_rows[0][0] if daily_stock_rows and daily_stock_rows[0] else 0) or 0)

    matched_rows = conn.execute(
        """
        SELECT uniqExact(code)
        FROM stock_daily d
        INNER JOIN sw_industry_stocks_v s ON d.code = s.code
        WHERE d.date = %(date)s AND s.sw_first_level != ''
        """,
        {"date": target_text},
    )
    matched_stocks = int((matched_rows[0][0] if matched_rows and matched_rows[0] else 0) or 0)
    mapping_rate = round(100.0 * matched_stocks / daily_stocks, 2) if daily_stocks else 0.0

    target_has_data = target_daily_count > 0
    industry_ready = industry_count > 0
    second_level_ready = bool(second_level)
    mapping_ready = daily_stocks > 0 and mapping_rate >= MIN_MAPPING_RATE

    issues = []
    if latest is None:
        issues.append("股票日线表为空")
    elif latest < target:
        issues.append(f"股票日线最新日期 {latest_text} 落后于目标交易日 {target_text}")
    if not target_has_data:
        issues.append(f"目标交易日 {target_text} 没有股票日线")
    if not industry_ready:
        issues.append("申万行业归属表为空")
    if not second_level_ready:
        issues.append("二级行业代码映射为空")
    if daily_stocks and not mapping_ready:
        issues.append(
            f"目标日股票行业匹配率 {mapping_rate:.2f}% 低于 {MIN_MAPPING_RATE:.0f}%"
            f"（{matched_stocks}/{daily_stocks}）"
        )

    checks = {
        "targetDate": target_text,
        "stockDailyLatest": latest_text,
        "targetDateHasData": target_has_data,
        "industryMappingReady": industry_ready,
        "secondLevelMappingReady": second_level_ready,
        "matchedStocks": matched_stocks,
        "dailyStocks": daily_stocks,
        "mappingRate": mapping_rate,
        "minimumMappingRate": MIN_MAPPING_RATE,
    }
    ready = all((
        latest is not None and latest >= target,
        target_has_data,
        industry_ready,
        second_level_ready,
        mapping_ready,
    ))
    if ready:
        return _source_result("ready", "源数据完整，可以重算", checks)
    return _source_result("incomplete", "源数据尚未完整", checks, issues)


# 两级行业各自的每日聚合。GROUPING SETS 让一次扫描同时产出两组结果：
#   grouping(j.lvl2)=1 → (date, lvl1) 组，取该一级行业下**全部成分股**的聚合
#   grouping(j.lvl2)=0 → (date, lvl1, lvl2) 组，取该二级行业的聚合
#
# 一级绝不能用「二级聚合值的平均」代替：那样同一级下的每个二级都会往一级
# 重复追加同一天的行，且一级等权换手率会变成二级均值的均值而非成分股均值。
_DAILY_AGGREGATION_SQL = """
WITH
  mkt AS (
    SELECT date, sum(amount) AS total_amount
    FROM stock_daily
    WHERE date BETWEEN %(start)s AND %(end)s
    GROUP BY date
  ),
  joined AS (
    SELECT
      d.date AS date,
      s.sw_first_level AS lvl1,
      s.sw_second_level AS lvl2,
      d.amount AS amount,
      d.turnover AS turnover
    FROM stock_daily d
    -- 用 _v 视图而不是基表：ReplacingMergeTree 合并延迟期间同一代码可能有多
    -- 版本行，直接 JOIN 会把该股票的成交额重复计入行业。
    INNER JOIN sw_industry_stocks_v s ON d.code = s.code
    WHERE d.date BETWEEN %(start)s AND %(end)s
      AND s.sw_first_level != ''
  )
SELECT
  j.date AS date,
  j.lvl1 AS lvl1,
  j.lvl2 AS lvl2,
  grouping(j.lvl2) AS is_lvl1_group,
  count() AS n_stocks,
  avg(j.turnover) AS eq_turnover,
  sum(j.amount) / any(m.total_amount) * 100 AS amount_pct
FROM joined j
INNER JOIN mkt m ON j.date = m.date
GROUP BY GROUPING SETS (
  (j.date, j.lvl1),
  (j.date, j.lvl1, j.lvl2)
)
ORDER BY j.date, j.lvl1, j.lvl2
"""


def _iter_daily_rows(conn, start: str, end: str) -> Iterator[tuple]:
    """流式产出 ``(date, lvl1, lvl2, n_stocks, eq_turnover, amount_pct)``。

    ``lvl2`` 为空串表示这是一级行业行。用 ``execute_iter`` 而不是 ``execute``：
    全历史区间有 1700 万行日线参与 JOIN，一次性物化会把客户端内存打爆。
    """
    cursor = conn.execute_iter(_DAILY_AGGREGATION_SQL, {"start": start, "end": end})
    for day, lvl1, lvl2, is_lvl1_group, n_stocks, eq_turnover, amount_pct in cursor:
        day_text = str(day)[:10]
        eq = float(eq_turnover or 0.0)
        ap = float(amount_pct or 0.0)
        count = int(n_stocks)
        if is_lvl1_group:
            yield (day_text, str(lvl1), "", count, eq, ap)
        elif lvl2:
            yield (day_text, str(lvl1), str(lvl2), count, eq, ap)


def compute_rows(conn, start: str = HISTORY_START, end: Optional[str] = None) -> List[tuple]:
    """算出全部一级/二级行业的每日拥挤度行。

    返回的行顺序与 ``sw_congestion`` 的列顺序一致：
    ``(IndustryCode, IndustryName, IndustryLevel, ParentIndustry, date,
      turnoverRate, amountRatio, turnoverRateFQuantile,
      amountCongestionQuantile, ConstituentCount)``
    """
    end = end or datetime.now().strftime("%Y-%m-%d")
    code_of = _fetch_second_level_codes(conn)

    # 每个行业保留两段序列：按日排序的原始值（用来写行），以及历史排序值
    # （用来算分位）。分位必须用「整段历史」作参照系，不能只看最近几天。
    turnover_series: Dict[str, List[Tuple[str, float]]] = {}
    amount_series: Dict[str, List[Tuple[str, float]]] = {}
    meta: Dict[str, Tuple[str, str, str]] = {}   # code -> (name, level, parent)
    counts: Dict[Tuple[str, str], int] = {}

    for day_text, lvl1, lvl2, n_stocks, eq_turnover, amount_pct in _iter_daily_rows(conn, start, end):
        if not lvl2:
            key1 = industry_code(LEVEL_FIRST, lvl1)
            turnover_series.setdefault(key1, []).append((day_text, eq_turnover))
            amount_series.setdefault(key1, []).append((day_text, amount_pct))
            meta[key1] = (lvl1, LEVEL_FIRST, "")
            counts[(key1, day_text)] = n_stocks
            continue

        # 二级行业：sw_industry_stocks 里的名称要能映射到申万指数代码；
        # 映射不到的（历史遗留名称）跳过，避免写出无法被 Helix 识别的行。
        index_code = code_of.get(lvl2)
        if not index_code:
            continue
        key2 = industry_code(LEVEL_SECOND, index_code)
        turnover_series.setdefault(key2, []).append((day_text, eq_turnover))
        amount_series.setdefault(key2, []).append((day_text, amount_pct))
        meta[key2] = (lvl2, LEVEL_SECOND, lvl1)
        counts[(key2, day_text)] = n_stocks

    if not meta:
        raise CongestionError(f"{start}..{end} 区间内没有可用的行情与行业映射数据")

    rows: List[tuple] = []
    for key, name_level_parent in meta.items():
        name, level, parent = name_level_parent
        turn_pairs = sorted(turnover_series.get(key, []))
        amount_pairs = sorted(amount_series.get(key, []))
        if not turn_pairs or not amount_pairs:
            continue
        # 分位必须用「截至当天」的扩张窗口，不能用整段历史排序后回头给每一天
        # 打分：那会让 2019 年的分位包含 2020 年以后的信息，回测直接前视。
        turn_quantiles = expanding_percentiles([value for _, value in turn_pairs])
        amount_quantiles = dict(zip(
            (day for day, _ in amount_pairs),
            expanding_percentiles([value for _, value in amount_pairs]),
        ))
        amount_by_day = dict(amount_pairs)
        for (day, turnover_rate), turn_quantile in zip(turn_pairs, turn_quantiles):
            amount_ratio = amount_by_day.get(day)
            amount_quantile = amount_quantiles.get(day)
            if amount_ratio is None or amount_quantile is None:
                continue
            rows.append((
                key,
                name,
                level,
                parent,
                datetime.strptime(day, "%Y-%m-%d"),
                round(turnover_rate, 8),
                round(amount_ratio, 8),
                round(turn_quantile, 4),
                round(amount_quantile, 4),
                counts.get((key, day), 0),
            ))
    rows.sort(key=lambda row: (row[0], row[4]))
    return rows


_INSERT_SQL = """
INSERT INTO sw_congestion
  (IndustryCode, IndustryName, IndustryLevel, ParentIndustry, date,
   turnoverRate, amountRatio, turnoverRateFQuantile,
   amountCongestionQuantile, ConstituentCount)
VALUES
"""

# 单次 INSERT 最多触及 100 个分区。表按月分区，全历史有 ~200 个月，
# 必须按月分批写入，否则服务端报 "Too many partitions for single INSERT block"。
_MAX_PARTITIONS_PER_INSERT = 90


def write_rows(conn, rows: Iterable[tuple]) -> int:
    """写入 ClickHouse，返回写入行数。

    用 ReplacingMergeTree + ``_version``：同一 (IndustryCode, date) 重复写入
    只保留最新版本，重跑幂等。

    按月分批：一次 INSERT 触及的分区数不能超过服务端上限。
    """
    batch = list(rows)
    if not batch:
        return 0
    # 按月分组，再把月份分组成若干批；每批触及的分区数不超过服务端上限。
    by_month: Dict[Tuple[int, int], List[tuple]] = {}
    for row in batch:
        by_month.setdefault((row[4].year, row[4].month), []).append(row)
    months = sorted(by_month)

    saved = 0
    for start in range(0, len(months), _MAX_PARTITIONS_PER_INSERT):
        group = months[start:start + _MAX_PARTITIONS_PER_INSERT]
        chunk: List[tuple] = []
        for month in group:
            chunk.extend(by_month[month])
        conn.execute(_INSERT_SQL, chunk)
        saved += len(chunk)
    return saved


def refresh(conn, start: str = HISTORY_START, end: Optional[str] = None) -> dict:
    """重算并写入指定区间的拥挤度。

    只重算重写，不做物理删除；历史区间被重算时旧行会被同 key 的新版本覆盖
    （ReplacingMergeTree 按 ``_version`` 去重）。
    """
    rows = compute_rows(conn, start=start, end=end)
    written = write_rows(conn, rows)
    dates = [row[4].strftime("%Y-%m-%d") for row in rows]
    return {
        "rows": written,
        "industries": len({row[0] for row in rows}),
        "dateStart": min(dates) if dates else None,
        "dateEnd": max(dates) if dates else None,
    }


def latest_stored_date(conn) -> Optional[str]:
    """表内已写入的最新交易日（ISO 字符串）；表为空返回 None。

    用来判断「表里的数据是否已经覆盖到目标交易日」：周末与节假日跑定时任务时
    目标交易日不会前进，若不加这个判断，每天都会把 66 万行全历史重算重写
    一遍——数据没变，只是白烧一遍 ClickHouse。
    """
    rows = conn.execute("SELECT max(date) FROM sw_congestion")
    if not rows or not rows[0] or not rows[0][0]:
        return None
    return str(rows[0][0])[:10]
