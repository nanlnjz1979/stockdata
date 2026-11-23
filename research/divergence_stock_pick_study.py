#!/usr/bin/env python3
"""「顺势/潜力板块 × 板块内强者」选股思路的事件研究。

回答一个具体问题：在周期状态为「启动(顺势)/预热(潜力)」的申万二级行业里，
通过个股过滤（相对板块强度 + 自身换手分位 + 涨幅质量 + 基本面）选出的股票，
未来 5/20 个交易日的胜率与超额收益，是否显著高于同板块内未通过过滤的股票。

分层假设（每层都可独立开关，消融表直接给出各层贡献）：
  L1 板块状态   拥挤度档 × 20 日方向（口径与 stocks/sw_cycle.py 一致）
  L2 相对强度   个股 20 日涨幅 - 板块指数 20 日涨幅 >= REL_STRENGTH_MIN
  L3 自身拥挤   个股换手率的 expanding 分位 <= SELF_TURNOVER_Q_MAX
  L4 涨幅质量   最近 20 日最大单日贡献占比 <= MAX_SINGLE_DAY_SHARE
  L5 基本面     ROE>0 且经营现金流>0（fin_*，visible_date as-of）

口径与坑（先读再跑）：
  - 板块状态用「as-of 重新计算」的分位，不用 sw_congestion 表里含前视的
    历史分位值（见 reference_sw_congestion_quantile_lookahead：表里是全样本
    秩，直接用会让结论虚高约两成）。
  - 行业成分取 sw_industry_stocks 当前快照：有幸存者偏差，实时无碍、回测
    历史段略偏乐观，读结论时带这个折扣。
  - 个股换手分位按 expanding window 自算，参考窗自本脚本取数起点起算
    （--history-start，默认 2020-11；比行业拥挤度的 2010 起点短，README 已注明）。
  - 收益用 raw 收盘：T 日信号、T+1 收盘建仓、T+N+1 收盘平仓（不吃 T 日收盘）。
  - 财务按 visible_date <= t 取当时已披露的最新报告期。

**与线上页面的口径差异（读这份报告前务必知道）**：本脚本分桶时，L4「涨幅质量」
在单日贡献占比无定义（20 日总涨幅 <= 0，share 为 NaN）时按**通过**处理——
理由是「无法证伪」。但 Helix 的「板块机会筛选」页面判定同一条规则时判**不通过**，
否则会给 20 日跌了两成的票打上「涨幅温和」的标签。因此页面的「涨幅温和」组是
本报告口径的**子集**，页面展示的胜率数字仍取自本报告，但样本并不完全相同。
改这里之前先读 `backend/stocks/sw_candidates.py` 的模块注释。

输出：research/backtest_output/divergence_stock_pick/report.md + result.json
用法：
  cd stockdata/research && python3 divergence_stock_pick_study.py \
      --host 127.0.0.1 --start 2022-01-01 --end 2026-10-31 --level 2

只读，不写库。
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from array import array
from bisect import bisect_left, bisect_right, insort
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path

import numpy as np

try:
    from clickhouse_driver import Client
except ImportError:
    print("需要 clickhouse-driver 与 numpy：pip install clickhouse-driver numpy")
    sys.exit(1)

ROOT = Path(__file__).resolve().parent
DEFAULT_OUT = ROOT / "backtest_output" / "divergence_stock_pick"

# ---------------------------------------------------------------------------
# 口径参数（改这些会改变结论含义）
# ---------------------------------------------------------------------------
CONGESTION_HOT = 75.0
CONGESTION_MID = 40.0
RETURN_WINDOW = 20
MIN_HISTORY = 60          # 计算分位所需的最短历史（交易日）
REL_STRENGTH_MIN = 15.0   # L2：相对板块强度门槛（百分点）
SELF_TURNOVER_Q_MAX = 70.0  # L3：个股自身换手分位上限
MAX_SINGLE_DAY_SHARE = 0.40  # L4：最大单日贡献占比上限
HORIZONS = (5, 20)
TOP_N_PER_INDUSTRY = 3

PHASE_WARM = "预热"
PHASE_START = "启动"
STUDY_PHASES = (PHASE_WARM, PHASE_START)

LAYER_NAMES = ("rel", "self_q", "quality", "has_fin", "fin_positive")
# 「全部过滤通过」现在指五层全过（其中 has_fin 是数据存在性，不是选股条件）。
ALL_PASS_MASK = 0b11111


def percentile_rank(sorted_values, value) -> float | None:
    """平均秩百分位（0-100），与 stocks/sw_congestion.py 口径一致。"""
    if not sorted_values or value is None:
        return None
    total = len(sorted_values)
    less = bisect_left(sorted_values, value)
    equal = bisect_right(sorted_values, value) - less
    return 100.0 * (2 * less + equal + 1) / 2.0 / total


class StockSeries:
    """单只股票的预计算序列（numpy），供逐日 O(1) 查询。"""

    __slots__ = ("dates", "close", "r20", "self_q", "single_share")

    def __init__(self, dates: np.ndarray, close: np.ndarray,
                 r20: np.ndarray, self_q: np.ndarray, single_share: np.ndarray):
        self.dates = dates
        self.close = close
        self.r20 = r20
        self.self_q = self_q
        self.single_share = single_share


def build_stock_series(dates: list[date], closes: list[float],
                       turnovers: list[float | None]) -> StockSeries:
    """预计算 r20 / 自身换手分位 / 最大单日贡献占比。

    自身换手分位按 expanding window 自算（当前值不参与自己的秩），
    与行业拥挤度的 as-of 口径一致。
    """
    n = len(dates)
    close_arr = np.asarray(closes, dtype=np.float64)
    r20 = np.full(n, np.nan)
    if n > RETURN_WINDOW:
        with np.errstate(invalid="ignore", divide="ignore"):
            r20[RETURN_WINDOW:] = (
                close_arr[RETURN_WINDOW:] / close_arr[:-RETURN_WINDOW] - 1.0)

    # 最大单日贡献占比：用对数收益近似（复利拆解）
    single_share = np.full(n, np.nan)
    if n > RETURN_WINDOW:
        with np.errstate(invalid="ignore", divide="ignore"):
            logret = np.diff(np.log(close_arr), prepend=np.nan)
        # sliding_window_view 给出 n-W+1 个窗口；窗口 i 覆盖 logret[i:i+W]，
        # 对齐到「以 pos 结尾的 W 个收益」需要 i = pos-W+1，比 total_log 的下标多 1，
        # 所以取 max_log[1:] 才能与 total_log 逐位对齐。
        window = np.lib.stride_tricks.sliding_window_view(logret, RETURN_WINDOW)
        max_log = np.nanmax(window, axis=1)[1:]         # 长度 n-RETURN_WINDOW
        total_log = np.log(close_arr[RETURN_WINDOW:] / close_arr[:-RETURN_WINDOW])
        with np.errstate(invalid="ignore", divide="ignore"):
            share = np.where(total_log > 0, max_log / total_log, np.nan)
        single_share[RETURN_WINDOW:] = np.clip(share, 0.0, 1.0)

    # 自身换手分位：逐点插入维护有序历史
    self_q = np.full(n, np.nan)
    sorted_prev: list[float] = []
    for i in range(n):
        value = turnovers[i]
        if value is not None:
            if len(sorted_prev) >= MIN_HISTORY:
                self_q[i] = percentile_rank(sorted_prev, value)
            insort(sorted_prev, value)
    return StockSeries(np.asarray(dates, dtype="datetime64[D]"),
                       close_arr, r20, self_q, single_share)


class Bucket:
    """流式累加器：只保留必要统计量，不留事件明细。"""

    def __init__(self):
        self.values: dict[int, array] = {h: array("f") for h in HORIZONS}
        self.excess: dict[int, array] = {h: array("f") for h in HORIZONS}
        self.rel: array = array("f")
        self.mask: array = array("B")

    def add(self, horizon_values: dict[int, float], excess_values: dict[int, float],
            rel: float, mask: int):
        for horizon, value in horizon_values.items():
            self.values[horizon].append(value)
        for horizon, value in excess_values.items():
            self.excess[horizon].append(value)
        self.rel.append(rel)
        self.mask.append(mask)


def summarize(values, excess_values=None):
    if values is None or len(values) == 0:
        return None
    arr = np.asarray(values, dtype=np.float64)
    out = {
        "n": int(arr.size),
        "winRate": round(float((arr > 0).mean() * 100), 1),
        "mean": round(float(arr.mean() * 100), 2),
        "median": round(float(np.median(arr) * 100), 2),
        "p10": round(float(np.percentile(arr, 10) * 100), 2),
        "p90": round(float(np.percentile(arr, 90) * 100), 2),
    }
    if excess_values is not None and len(excess_values):
        ex = np.asarray(excess_values, dtype=np.float64)
        out["excessMean"] = round(float(ex.mean() * 100), 2)
        out["excessWinRate"] = round(float((ex > 0).mean() * 100), 1)
    return out


class Study:
    def __init__(self, client: Client, start: date, end: date, level: str,
                 history_start: date):
        self.client = client
        self.start = start
        self.end = end
        self.level = level
        self.history_start = history_start

        self.members: dict[str, list[str]] = {}
        self.industry_code: dict[str, str] = {}
        self.index_days: dict[str, np.ndarray] = {}
        self.index_close: dict[str, np.ndarray] = {}
        self.congestion: dict[str, dict[date, float]] = {}
        self.stock: dict[str, StockSeries] = {}
        self.roe: dict[str, dict[date, float]] = {}
        self.cash: dict[str, dict[date, float]] = {}

    # ------------------------------------------------------------------
    def load_members(self):
        rows = self.client.execute(
            "SELECT sw_second_level AS name, code FROM sw_industry_stocks "
            "WHERE sw_second_level != '' AND sw_second_level != 'n/a'"
        )
        for name, code in rows:
            self.members.setdefault(str(name), []).append(str(code))
        rows = self.client.execute(
            "SELECT argMax(industry_name, timestamp) AS name, "
            "argMax(industry_code, timestamp) AS code "
            "FROM sw_industry_data WHERE industry_code LIKE '801%' GROUP BY industry_code"
        )
        for name, code in rows:
            if name and code:
                self.industry_code[str(name)] = str(code).split(".")[0]

    def load_index(self):
        codes = sorted({c for c in self.industry_code.values() if c})
        fetch_start = self.start - timedelta(days=150)
        code_list = ",".join("'%s'" % c for c in codes)
        rows = self.client.execute(
            f"SELECT IndustryCode, toDate(date), argMax(indexClose, _version) "
            f"FROM sw_index WHERE IndustryCode IN ({code_list}) "
            f"AND date >= '{fetch_start.isoformat()}' AND date <= '{self.end.isoformat()}' "
            f"GROUP BY IndustryCode, toDate(date)"
        )
        by_code: dict[str, list[tuple[date, float]]] = defaultdict(list)
        for code, day, close in rows:
            if close:
                by_code[str(code)].append((day, float(close)))
        for code, series in by_code.items():
            series.sort()
            self.index_days[code] = np.asarray([d for d, _ in series], dtype="datetime64[D]")
            self.index_close[code] = np.asarray([c for _, c in series], dtype=np.float64)

    def load_congestion(self):
        """读原始换手率/成交额占比，再按 as-of 扩张窗口重算分位。"""
        rows = self.client.execute(
            "SELECT toDate(date), IndustryName, argMax(turnoverRate, _version), "
            "argMax(amountRatio, _version) FROM sw_congestion "
            "WHERE IndustryLevel = %(level)s AND date >= '2010-01-01' "
            "AND date <= %(end)s GROUP BY toDate(date), IndustryName",
            {"level": self.level, "end": self.end.isoformat()},
        )
        raw: dict[str, list[tuple[date, float, float]]] = defaultdict(list)
        for day, name, turnover, ratio in rows:
            if turnover is None or ratio is None:
                continue
            raw[str(name)].append((day, float(turnover), float(ratio)))
        for name, series in raw.items():
            series.sort()
            turn_sorted: list[float] = []
            ratio_sorted: list[float] = []
            store = self.congestion.setdefault(name, {})
            for day, turnover, ratio in series:
                t_q = percentile_rank(turn_sorted, turnover) if len(turn_sorted) >= MIN_HISTORY else None
                r_q = percentile_rank(ratio_sorted, ratio) if len(ratio_sorted) >= MIN_HISTORY else None
                if t_q is not None and r_q is not None:
                    store[day] = (t_q + r_q) / 2.0
                turn_sorted.append(turnover)
                ratio_sorted.append(ratio)

    def load_stocks(self):
        codes = sorted({c for members in self.members.values() for c in members})
        print(f"  加载 {len(codes)} 只个股日线（自 {self.history_start}）...", flush=True)
        batch_size = 500
        for offset in range(0, len(codes), batch_size):
            batch = codes[offset:offset + batch_size]
            code_list = ",".join("'%s'" % c for c in batch)
            rows = self.client.execute(
                f"SELECT code, toDate(date), argMax(close, _version), "
                f"argMax(turnover, _version) FROM stock_daily "
                f"WHERE code IN ({code_list}) AND date >= '{self.history_start.isoformat()}' "
                f"AND date <= '{self.end.isoformat()}' GROUP BY code, toDate(date)"
            )
            by_code: dict[str, list[tuple[date, float, float | None]]] = defaultdict(list)
            for code, day, close, turnover in rows:
                if close is None or close <= 0:
                    continue
                by_code[str(code)].append(
                    (day, float(close), float(turnover) if turnover is not None else None))
            for code, series in by_code.items():
                series.sort()
                self.stock[code] = build_stock_series(
                    [d for d, _, _ in series],
                    [c for _, c, _ in series],
                    [t for _, _, t in series],
                )
            print(f"    {min(offset + batch_size, len(codes))}/{len(codes)}", flush=True)

    def load_financials(self):
        codes = sorted({c for members in self.members.values() for c in members})
        print(f"  加载 {len(codes)} 只个股财务（visible_date as-of）...", flush=True)
        for offset in range(0, len(codes), 500):
            batch = codes[offset:offset + 500]
            code_list = ",".join("'%s'" % c for c in batch)
            rows = self.client.execute(
                f"SELECT code, visible_date, argMax(CM_ROE, _version), "
                f"argMax(CM_NOCF, _version) FROM stock_fin "
                f"WHERE code IN ({code_list}) GROUP BY code, visible_date"
            )
            for code, visible, roe, cash in rows:
                if roe is not None:
                    self.roe.setdefault(str(code), {})[visible] = float(roe)
                if cash is not None:
                    self.cash.setdefault(str(code), {})[visible] = float(cash)

    # ------------------------------------------------------------------
    def industry_momentum(self, code: str, day: date) -> float | None:
        days = self.index_days.get(code)
        closes = self.index_close.get(code)
        if days is None or closes is None:
            return None
        pos = int(np.searchsorted(days, np.datetime64(day, "D"), side="right")) - 1
        if pos < RETURN_WINDOW:
            return None
        base = closes[pos - RETURN_WINDOW]
        if not base:
            return None
        return float(closes[pos] / base - 1.0)

    def industry_phase(self, name: str, day: date):
        congestion = self.congestion.get(name, {}).get(day)
        momentum = self.industry_momentum(self.industry_code.get(name, ""), day)
        if congestion is None or momentum is None:
            return None, None
        rising = momentum > 0
        if congestion >= CONGESTION_HOT:
            phase = "主升" if rising else "退潮"
        elif congestion >= CONGESTION_MID:
            phase = "启动" if rising else "降温"
        else:
            phase = "预热" if rising else "冰点"
        return phase, momentum

    def visible_financial(self, mapping, day: date):
        days = sorted(d for d in mapping if d <= day)
        return mapping[days[-1]] if days else None

    # ------------------------------------------------------------------
    def run(self) -> dict:
        signal_days = sorted({
            day for name in self.congestion
            for day in self.congestion[name]
            if self.start <= day <= self.end
        })
        signal_days = signal_days[: max(1, len(signal_days) - max(HORIZONS))]
        print(f"信号日 {len(signal_days)} 个（{signal_days[0]} ~ {signal_days[-1]}）", flush=True)

        industries = [
            name for name in self.members
            if name in self.industry_code and self.industry_code[name] in self.index_days
        ]
        print(f"研究行业 {len(industries)} 个", flush=True)

        # 因子桶：按 4 层过滤的 16 种组合分别统计，
        # 这样能看到「哪一层真正有用」，而不是只有「全过 vs 全不过」。
        combo_buckets: dict[int, Bucket] = defaultdict(Bucket)
        phase_combo: dict[tuple[str, int], Bucket] = defaultdict(Bucket)
        # 相位桶（不看个股过滤）：量化「板块状态」本身有没有用
        phase_all: dict[str, Bucket] = defaultdict(Bucket)
        # 市场基准：所有研究样本个股的等权前瞻收益
        market_sum: dict[tuple[date, int], float] = defaultdict(float)
        market_cnt: dict[tuple[date, int], int] = defaultdict(int)
        # 逐事件记录（用于超额与分层）
        event_day: array = array("i")
        event_fwd: dict[int, array] = {h: array("f") for h in HORIZONS}
        event_mask: array = array("B")
        event_rel: array = array("f")
        event_self_q: array = array("f")
        event_phase: array = array("b")

        started = time.time()
        for step, day in enumerate(signal_days):
            if step % 200 == 0:
                print(f"  进度 {step}/{len(signal_days)}（{time.time() - started:.0f}s）", flush=True)
            day_np = np.datetime64(day, "D")
            hot = []
            for name in industries:
                phase, ind_momentum = self.industry_phase(name, day)
                if phase in STUDY_PHASES and ind_momentum is not None:
                    hot.append((name, phase, ind_momentum))
            if not hot:
                continue

            for name, phase, ind_momentum in hot:
                for code in self.members.get(name, []):
                    series = self.stock.get(code)
                    if series is None:
                        continue
                    pos = int(np.searchsorted(series.dates, day_np, side="right")) - 1
                    if pos < RETURN_WINDOW or pos + 1 + max(HORIZONS) >= len(series.dates):
                        continue
                    r20 = series.r20[pos]
                    if not np.isfinite(r20):
                        continue
                    rel = (float(r20) - ind_momentum) * 100.0
                    self_q = series.self_q[pos]
                    share = series.single_share[pos]
                    roe = self.visible_financial(self.roe.get(code, {}), day)
                    cash = self.visible_financial(self.cash.get(code, {}), day)

                    entry_price = series.close[pos + 1]
                    fwd = {}
                    for horizon in HORIZONS:
                        exit_price = series.close[pos + 1 + horizon]
                        fwd[horizon] = float(exit_price / entry_price - 1.0)

                    for horizon, value in fwd.items():
                        market_sum[(day, horizon)] += value
                        market_cnt[(day, horizon)] += 1

                    mask = 0
                    if rel >= REL_STRENGTH_MIN:
                        mask |= 1
                    if np.isfinite(self_q) and self_q <= SELF_TURNOVER_Q_MAX:
                        mask |= 2
                    if (not np.isfinite(share)) or share <= MAX_SINGLE_DAY_SHARE:
                        mask |= 4
                    # 财务拆成两层：「有没有数据」与「数据是否为正」。
                    # 不拆的话，「财务未通过」会把数据缺失（次新/小市值）混进来，
                    # 让人误以为是基本面差导致的差表现。
                    has_fin = roe is not None or cash is not None
                    fin_positive = (roe is not None and roe > 0) and (cash is not None and cash > 0)
                    if has_fin:
                        mask |= 8
                    if fin_positive:
                        mask |= 16

                    combo_buckets[mask].add(fwd, {}, rel, mask)
                    phase_combo[(phase, mask)].add(fwd, {}, rel, mask)
                    phase_all[phase].add(fwd, {}, rel, mask)
                    event_day.append(day.toordinal())
                    for horizon, value in fwd.items():
                        event_fwd[horizon].append(value)
                    event_mask.append(mask)
                    event_rel.append(rel)
                    event_self_q.append(self_q if np.isfinite(self_q) else np.nan)
                    event_phase.append(0 if phase == PHASE_WARM else 1)

        return self.summarize(combo_buckets, phase_combo, phase_all,
                               event_day, event_fwd, event_mask, event_rel,
                               event_self_q, market_sum, market_cnt)

    # ------------------------------------------------------------------
    def summarize(self, combo_buckets, phase_combo, phase_all,
                   event_day, event_fwd, event_mask, event_rel, event_self_q,
                   market_sum, market_cnt) -> dict:
        report = {"eventCounts": {}, "combos": {}, "phases": {},
                  "layerPassRate": {}, "market": {}}

        # 市场基准：逐日等权均值，再对事件取平均
        for horizon in HORIZONS:
            daily_means = []
            for (day, h), total in market_sum.items():
                if h == horizon:
                    count = market_cnt[(day, h)]
                    if count:
                        daily_means.append(total / count)
            if daily_means:
                arr = np.asarray(daily_means)
                report["market"][f"h{horizon}"] = {
                    "n": int(arr.size),
                    "winRate": round(float((arr > 0).mean() * 100), 1),
                    "mean": round(float(arr.mean() * 100), 2),
                    "median": round(float(np.median(arr) * 100), 2),
                }

        # 16 种过滤组合的统计（哪些层组合有效）
        for mask, bucket in combo_buckets.items():
            report["combos"][f"mask{mask:02d}"] = {
                "mask": mask,
                "layers": layer_list(mask),
                "n": len(bucket.values[HORIZONS[0]]),
                **{f"h{h}": summarize(bucket.values[h]) for h in HORIZONS},
            }

        # 每层的通过率（在全部研究样本里）
        total_n = len(event_mask)
        for index, name in enumerate(LAYER_NAMES):
            bit = 1 << index
            passed = sum(1 for m in event_mask if m & bit)
            report["layerPassRate"][name] = {
                "passed": passed,
                "total": total_n,
                "rate": round(passed / total_n * 100, 1) if total_n else 0,
            }

        # 相位（只看板块状态，不看个股过滤）
        for phase, bucket in phase_all.items():
            report["phases"][phase] = {
                f"h{h}": summarize(bucket.values[h]) for h in HORIZONS
            }
            report["eventCounts"][phase] = len(bucket.values[HORIZONS[0]])

        # 单层效果：固定其它层全过，只看某层开关的差
        # 用 numpy 位运算，避免用 Python 列表做成员查找（那是 O(n²)）。
        mask_arr = np.asarray(event_mask, dtype=np.uint8)
        fwd20 = np.asarray(event_fwd[20], dtype=np.float64)
        report["singleLayer"] = {}
        for index, name in enumerate(LAYER_NAMES):
            bit = 1 << index
            base = (mask_arr | np.uint8(bit)) == np.uint8(ALL_PASS_MASK)
            on_mask = base & (mask_arr & np.uint8(bit) != 0)
            off_mask = base & (mask_arr & np.uint8(bit) == 0)
            report["singleLayer"][name] = {
                "on": summarize(fwd20[on_mask]),
                "off": summarize(fwd20[off_mask]),
            }

        # 全过 vs 全不过
        report["groups"] = {}
        for group, keep in (("treatment", mask_arr == ALL_PASS_MASK),
                             ("control", mask_arr != ALL_PASS_MASK)):
            report["groups"][group] = {}
            for horizon in HORIZONS:
                values = np.asarray(event_fwd[horizon], dtype=np.float64)
                report["groups"][group][f"h{horizon}"] = summarize(values[keep])
        report["eventCounts"]["treatment"] = int((mask_arr == ALL_PASS_MASK).sum())
        report["eventCounts"]["control"] = int((mask_arr != ALL_PASS_MASK).sum())
        report["eventCounts"]["total"] = total_n

        # 超额：事件收益 - 同日全样本等权均值
        for horizon in HORIZONS:
            values = []
            for i, m in enumerate(event_mask):
                day = date.fromordinal(event_day[i])
                count = market_cnt[(day, horizon)]
                if not count:
                    continue
                base = market_sum[(day, horizon)] / count
                values.append(event_fwd[horizon][i] - base)
            arr = np.asarray(values, dtype=np.float64)
            report["market"][f"h{horizon}Excess"] = {
                "mean": round(float(arr.mean() * 100), 2),
                "median": round(float(np.median(arr) * 100), 2),
            }
        return report


def layer_list(mask: int) -> list[str]:
    return [name for index, name in enumerate(LAYER_NAMES) if mask & (1 << index)]


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--start", default="2022-01-01")
    parser.add_argument("--end", default="2026-10-31")
    parser.add_argument("--level", default="2", choices=["1", "2"])
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--password", default="123456")
    parser.add_argument("--history-start", default="2020-11-01",
                        help="个股自身换手分位的参考窗起点")
    parser.add_argument("--out", default=str(DEFAULT_OUT))
    args = parser.parse_args()

    client = Client(host=args.host, port=args.port, user="default",
                    password=args.password, database="default",
                    connect_timeout=15, send_receive_timeout=900)
    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end)
    history_start = date.fromisoformat(args.history_start)

    study = Study(client, start, end, args.level, history_start)
    print("[1/5] 行业成分与指数映射...", flush=True)
    study.load_members()
    print("[2/5] 指数收盘...", flush=True)
    study.load_index()
    print("[3/5] 拥挤度 as-of 分位...", flush=True)
    study.load_congestion()
    print("[4/5] 个股日线（预计算序列）...", flush=True)
    study.load_stocks()
    print("[5/5] 财务...", flush=True)
    study.load_financials()

    print("开始事件研究...", flush=True)
    report = study.run()

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "result.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")

    lines = [
        "# 背离选股事件研究报告",
        "",
        f"窗口 {args.start} ~ {args.end} · 申万{args.level}级 · "
        f"研究相位：潜力(预热)/顺势(启动) · 个股换手参考窗自 {args.history_start}",
        "",
        "## 样本量",
        "",
    ]
    for key, count in report["eventCounts"].items():
        lines.append(f"- {key}: {count}")
    lines += ["", "## 市场基准（研究样本等权）", "",
              "| 窗口 | 样本日 | 日胜率 | 日均 | 中位 |", "|---|---|---|---|---|"]
    for horizon in HORIZONS:
        s = report["market"].get(f"h{horizon}")
        if s:
            lines.append(f"| {horizon}d | {s['n']} | {s['winRate']}% | "
                         f"{s['mean']}% | {s['median']}% |")
    lines += ["", "## 全过滤 vs 不过滤", "",
              "| 组 | 窗口 | 样本 | 胜率 | 均值 | 中位 | p10 | p90 |",
              "|---|---|---|---|---|---|---|---|"]
    for group, label in (("treatment", "通过全部过滤"), ("control", "未通过全部")):
        for horizon in HORIZONS:
            s = report["groups"][group][f"h{horizon}"]
            if s:
                lines.append(
                    f"| {label} | {horizon}d | {s['n']} | {s['winRate']}% | "
                    f"{s['mean']}% | {s['median']}% | {s['p10']}% | {s['p90']}% |")
    lines += ["", "## 各层通过率", "", "| 层 | 通过 | 样本 | 通过率 |", "|---|---|---|---|"]
    for name, payload in report["layerPassRate"].items():
        lines.append(f"| {name} | {payload['passed']} | {payload['total']} | "
                     f"{payload['rate']}% |")
    lines += ["", "## 16 种过滤组合（20 日）", "",
              "| 通过的层 | 样本 | 胜率 | 均值 | 中位 |", "|---|---|---|---|---|"]
    for key, payload in sorted(report["combos"].items()):
        s = payload.get("h20")
        if not s:
            continue
        layers = "+".join(payload["layers"]) or "无"
        lines.append(f"| {layers} | {s['n']} | {s['winRate']}% | {s['mean']}% | "
                     f"{s['median']}% |")
    lines += ["", "## 相位（只看板块状态，不看个股过滤）", "",
              "| 相位 | 窗口 | 样本 | 胜率 | 均值 | 中位 |", "|---|---|---|---|---|---|"]
    for phase, payload in report["phases"].items():
        for horizon in HORIZONS:
            s = payload[f"h{horizon}"]
            if s:
                lines.append(f"| {phase} | {horizon}d | {s['n']} | {s['winRate']}% | "
                             f"{s['mean']}% | {s['median']}% |")
    lines += ["", "## 单层效果（其它层全过时，该层开 vs 关，20 日）", "",
              "| 层 | 开: n/胜率/均值 | 关: n/胜率/均值 |", "|---|---|---|"]
    for name, payload in report["singleLayer"].items():
        on, off = payload["on"], payload["off"]
        on_text = (f"{on['n']} / {on['winRate']}% / {on['mean']}%" if on else "-")
        off_text = (f"{off['n']} / {off['winRate']}% / {off['mean']}%" if off else "-")
        lines.append(f"| {name} | {on_text} | {off_text} |")
    lines += ["", "## 口径警告", "",
              "- 行业成分取当前快照：历史段有幸存者偏差，胜率略偏乐观。",
              "- 拥挤度分位为 as-of 扩张窗口重算（不含前视），与实时口径一致。",
              "- 个股换手分位按 expanding window 自算，参考窗自 "
              f"{args.history_start} 起（比行业拥挤度的 2010 起点短）。",
              "- 收益为 T+1 收盘建仓、T+N+1 收盘平仓的 raw 收盘收益；"
              "样本高度重叠（同一只票连续多日入选），不是独立样本。",
              "- 结论只在样本期行情结构内成立，不是未来收益保证。",
              "- L4「涨幅质量」在单日贡献占比无定义（20 日总涨幅 <= 0）时按通过分桶；"
              "线上页面对同一情况判不通过，所以页面的「涨幅温和」组是本报告口径的子集。"]

    (out_dir / "report.md").write_text("\n".join(lines), encoding="utf-8")
    print(f"\n完成。报告：{out_dir / 'report.md'}")


if __name__ == "__main__":
    main()
