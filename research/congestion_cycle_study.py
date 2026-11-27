#!/usr/bin/env python3
"""申万行业拥挤度「周期化」研究：IC 分解 + 相位事件研究。

目的：回答一个具体问题——把拥挤度从「水平因子」改成「周期状态」是否有依据。
输出三类证据：

1. 因子 IC：-C（当前 v7 的用法）、V5/V20（拥挤度变化）、Flow5（轮动流向）、
   Fresh60（拥挤度新高）对未来 5/10/20 日行业超额收益的 rank IC。
2. 分层：按 -C 做五分层，检查「低拥挤=好」是否单调。
3. 相位事件研究：按 冰点/预热/启动/降温/主升/退潮 六种状态，统计未来超额收益，
   并单独看 D80（拥挤持续天数）的衰减。

两种数据源：
- clickhouse：生产口径，sw_congestion_v 的扩张窗口分位 + sw_index_v 收盘价。
- csv：本地 sw_index_download 目录的指数级行情，按同样方法自算分位。
  这是代理口径（指数市值加权换手率，不是成分股等权），只用于先跑通链路和
  方向性检查，不能替代生产口径结论。

用法（在 Mac 上、stockdata 后端 venv 里）：
    python research/congestion_cycle_study.py --source clickhouse
    python research/congestion_cycle_study.py --source csv

只读，不写库。输出到 research/backtest_output/congestion_cycle/。
"""

from __future__ import annotations

import argparse
import math
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent
BACKEND = ROOT.parent / "backend"
CSV_DIR = BACKEND / "data" / "sw_index_download"
DEFAULT_OUT = ROOT / "backtest_output" / "congestion_cycle"

CH_ARGS = dict(
    host="localhost", port=9000, user="default", password="123456",
    database="default", connect_timeout=10,
)

# 申万 31 个一级行业代码。CSV 目录里同时有一级、二级和旧代码，靠这张表剔除一级。
L1_CODES = {
    "801010", "801030", "801040", "801050", "801080", "801110", "801120",
    "801130", "801140", "801150", "801160", "801170", "801180", "801200",
    "801210", "801230", "801710", "801720", "801730", "801740", "801750",
    "801760", "801770", "801780", "801790", "801880", "801890", "801950",
    "801960", "801970", "801980",
}

PHASES = ["冰点", "预热", "启动", "降温", "主升", "退潮"]


# ---------------------------------------------------------------- 通用工具
def _expanding_pct(values: np.ndarray, min_periods: int) -> np.ndarray:
    """扩张窗口平均秩百分位（0-100），与 stocks.sw_congestion 同口径。

    Fenwick 树维护已出现值计数，O(n log n)。min_periods 之前返回 NaN。
    """
    n = len(values)
    out = np.full(n, np.nan)
    if n == 0:
        return out
    ordered = sorted(set(float(v) for v in values if np.isfinite(v)))
    if not ordered:
        return out
    rank_of = {v: i for i, v in enumerate(ordered)}
    tree = [0] * (len(ordered) + 1)

    def add(index: int) -> None:
        index += 1
        while index < len(tree):
            tree[index] += 1
            index += index & -index

    def prefix(index: int) -> int:
        total = 0
        while index > 0:
            total += tree[index]
            index -= index & -index
        return total

    seen = 0
    for i, raw in enumerate(values):
        if not np.isfinite(raw):
            continue
        value = float(raw)
        rank = rank_of[value]
        less = prefix(rank)
        equal_prior = prefix(rank + 1) - less
        average_rank = less + (equal_prior + 2) / 2.0
        seen += 1
        if seen >= min_periods:
            out[i] = 100.0 * average_rank / seen
        add(rank)
    return out


def _days_above(frame: pd.DataFrame, threshold: float) -> pd.DataFrame:
    """每个行业连续 >= threshold 的天数（当天满足则至少为 1）。"""
    cond = frame >= threshold
    out = pd.DataFrame(0, index=frame.index, columns=frame.columns, dtype=int)
    for col in frame.columns:
        s = cond[col].fillna(False)
        if not s.any():
            continue
        groups = (~s).cumsum()
        out[col] = s.groupby(groups).cumsum().astype(int)
    return out


def _nw_tstat(series: pd.Series, lag: int) -> float:
    """Newey-West t 值，处理重叠样本带来的自相关。"""
    x = series.dropna().to_numpy(dtype=float)
    n = len(x)
    if n < 8:
        return float("nan")
    mu = x.mean()
    e = x - mu
    gamma0 = float(np.dot(e, e) / n)
    var = gamma0
    for l in range(1, min(lag, n - 1) + 1):
        gamma = float(np.dot(e[l:], e[:-l]) / n)
        var += 2.0 * (1.0 - l / (lag + 1.0)) * gamma
    if var <= 0:
        return float("nan")
    return float(mu / math.sqrt(var / n))


def _fmt(value, digits: int = 3) -> str:
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return "—"
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


# ---------------------------------------------------------------- 数据加载
def load_clickhouse(start: str, end: str, warmup_days: int = 400) -> Dict[str, pd.DataFrame]:
    """生产口径：拥挤度分位直接取 sw_congestion_v，收益用 sw_index_v。"""
    from clickhouse_driver import Client  # 延迟导入，csv 模式不需要

    warm_start = (pd.Timestamp(start) - pd.Timedelta(days=warmup_days)).strftime("%Y-%m-%d")
    client = Client(**CH_ARGS)
    print(f"[data] ClickHouse {warm_start}..{end}")

    rows = client.execute(
        """
        SELECT IndustryCode, IndustryName, date,
               turnoverRateFQuantile, amountCongestionQuantile, amountRatio
        FROM sw_congestion_v
        WHERE IndustryLevel = '2' AND date BETWEEN %(s)s AND %(e)s
        ORDER BY date, IndustryCode
        """,
        {"s": warm_start, "e": end},
    )
    if not rows:
        raise SystemExit("sw_congestion_v 在所选区间没有二级行业数据")

    cong = pd.DataFrame(rows, columns=["code_raw", "name", "date", "tq", "aq", "share"])
    cong["date"] = pd.to_datetime(cong["date"])
    # L2:801011.SI -> 801011
    cong["code"] = cong["code_raw"].str.replace("L2:", "", regex=False).str.split(".").str[0]
    codes = tuple(sorted(cong["code"].unique()))
    print(f"[data] 拥挤度 {len(codes)} 个二级行业 / {len(cong)} 行")

    px_rows = client.execute(
        """
        SELECT IndustryCode, date, indexClose
        FROM sw_index_v
        WHERE IndustryCode IN %(codes)s AND date BETWEEN %(s)s AND %(e)s
        ORDER BY date, IndustryCode
        """,
        {"codes": codes, "s": warm_start, "e": end},
    )
    client.disconnect()
    px = pd.DataFrame(px_rows, columns=["code", "date", "close"])
    px["date"] = pd.to_datetime(px["date"])
    if px.empty:
        raise SystemExit("sw_index_v 没有对应行业的收盘价")

    missing = sorted(set(codes) - set(px["code"].unique()))
    if missing:
        print(f"[warn] {len(missing)} 个行业没有指数收盘价，例如 {missing[:5]}")

    panel = {
        "C": cong.pivot_table(index="date", columns="code", values="tq", aggfunc="last"),
        "aq": cong.pivot_table(index="date", columns="code", values="aq", aggfunc="last"),
        "share": cong.pivot_table(index="date", columns="code", values="share", aggfunc="last"),
        "close": px.pivot_table(index="date", columns="code", values="close", aggfunc="last"),
    }
    panel["tq"] = panel["C"]
    panel["C"] = (panel["tq"] + panel["aq"]) / 2.0
    panel["source"] = pd.DataFrame({"source": ["clickhouse"]})
    panel["meta"] = pd.DataFrame({"value": [
        f"sw_congestion_v 二级 {len(codes)} 个行业，{warm_start}..{end}",
    ]})
    return panel


def load_csv(start: str, end: str, min_periods: int = 250) -> Dict[str, pd.DataFrame]:
    """代理口径：用 sw_index_download 的指数行情自算换手率/成交额占比分位。

    指数 turnoverRate 是市值加权口径，与生产的成分股等权口径不同；只用于先跑通
    研究链路与看方向，不能替代生产口径。
    """
    frames = []
    for path in sorted(CSV_DIR.glob("801*.csv")):
        code = path.stem
        if code in L1_CODES:
            continue
        try:
            df = pd.read_csv(path, usecols=["date", "indexClose", "turnoverRate", "amountRatio"])
        except Exception:
            continue
        if len(df) < 500 or df["indexClose"].dropna().empty:
            continue
        df["code"] = code
        df["date"] = pd.to_datetime(df["date"])
        frames.append(df)

    if not frames:
        raise SystemExit(f"{CSV_DIR} 没有可用的 801 二级指数 CSV")

    long = pd.concat(frames, ignore_index=True)
    # 分位是扩张窗口，必须用完整历史算，不能先按分析起点裁剪；分析区间最后再切。
    long = long[long["date"] <= pd.Timestamp(end)]
    long = long.dropna(subset=["indexClose"]).sort_values(["code", "date"])

    tq, aq = {}, {}
    for code, group in long.groupby("code"):
        group = group.sort_values("date")
        tq[code] = pd.Series(
            _expanding_pct(group["turnoverRate"].to_numpy(dtype=float), min_periods),
            index=group["date"].to_numpy(),
        )
        aq[code] = pd.Series(
            _expanding_pct(group["amountRatio"].to_numpy(dtype=float), min_periods),
            index=group["date"].to_numpy(),
        )

    def to_frame(mapping):
        frame = pd.concat(mapping, axis=1)
        frame.index = pd.to_datetime(frame.index)
        return frame.sort_index()

    panel = {
        "tq": to_frame(tq),
        "aq": to_frame(aq),
        "share": long.pivot_table(index="date", columns="code", values="amountRatio", aggfunc="last"),
        "close": long.pivot_table(index="date", columns="code", values="indexClose", aggfunc="last"),
    }
    panel["C"] = (panel["tq"] + panel["aq"]) / 2.0
    panel["source"] = pd.DataFrame({"source": ["csv-proxy"]})
    panel["meta"] = pd.DataFrame({"value": [
        f"sw_index 指数级代理：{panel['C'].shape[1]} 个二级行业，"
        f"{panel['C'].index.min().date()}..{panel['C'].index.max().date()}；"
        "换手率为市值加权口径，非生产成分股等权口径",
    ]})
    return panel


# ---------------------------------------------------------------- 特征构造
def build_features(panel: Dict[str, pd.DataFrame]) -> Dict[str, pd.DataFrame]:
    """所有特征只用 t 及以前的数据，不使用未来信息。"""
    C = panel["C"].sort_index()
    share = panel["share"].reindex_like(C)
    close = panel["close"].reindex_like(C)

    v5 = C.diff(5)
    v20 = C.diff(20)
    # 60 日新高：当前值减此前 60 日的最高值；>0 表示创出新高。
    fresh60 = C - C.rolling(60, min_periods=20).max().shift(1)
    d80 = _days_above(C, 80.0)
    flow5 = share.diff(5)
    # 截面去均值并标准化，得到「相对轮动流向」。
    flow5 = flow5.sub(flow5.mean(axis=1), axis=0)
    flow5 = flow5.div(flow5.std(axis=1).replace(0, np.nan), axis=0)
    mom20 = close.pct_change(20, fill_method=None)

    cooling = (C >= 75) & (v5 < 0)
    exit_ = (C >= 90) | (d80 >= 15) | cooling
    main = (C >= 75) & (C < 90) & (v5 > 0) & ~exit_
    start = (C >= 40) & (C < 75) & (v5 > 0)
    cold = (C < 40) & (v5 <= 0)
    warm = (C < 40) & (v5 > 0)
    cool = (C >= 40) & (C < 75) & (v5 <= 0)

    phase = pd.DataFrame(
        np.select(
            [exit_, main, start, cold, warm, cool],
            ["退潮", "主升", "启动", "冰点", "预热", "降温"],
            default="其他",
        ),
        index=C.index, columns=C.columns,
    )
    phase = phase.where(C.notna() & v5.notna(), "其他")

    return {
        "C": C, "v5": v5, "v20": v20, "fresh60": fresh60, "d80": d80,
        "flow5": flow5, "mom20": mom20, "phase": phase,
        "negC": -C, "share": share,
    }


def forward_excess(close: pd.DataFrame, horizon: int, entry_lag: int = 1) -> pd.DataFrame:
    """t 日信号 → t+entry_lag 日收盘入场 → 再持有 horizon 日；截面去均值。"""
    entry = close.shift(-entry_lag)
    exit_ = close.shift(-entry_lag - horizon)
    fwd = exit_ / entry - 1.0
    return fwd.sub(fwd.mean(axis=1), axis=0)


# ---------------------------------------------------------------- 统计
def rank_ic(signal: pd.DataFrame, forward: pd.DataFrame, min_names: int = 20) -> pd.Series:
    """逐日截面 Spearman rank IC。"""
    valid = signal.notna() & forward.notna()
    counts = valid.sum(axis=1)
    sig_rank = signal.where(valid).rank(axis=1)
    fwd_rank = forward.where(valid).rank(axis=1)
    ic = sig_rank.corrwith(fwd_rank, axis=1)
    return ic[counts >= min_names].dropna()


def ic_summary(signal: pd.DataFrame, forward: pd.DataFrame, horizon: int) -> dict:
    ic = rank_ic(signal, forward)
    if ic.empty:
        return {"n": 0}
    return {
        "n": len(ic),
        "mean": float(ic.mean()),
        "std": float(ic.std(ddof=1)),
        "icir": float(ic.mean() / ic.std(ddof=1)) if ic.std(ddof=1) > 0 else float("nan"),
        "t": _nw_tstat(ic, max(5, horizon)),
        "hit": float((ic > 0).mean()),
    }


def quintile_spread(signal: pd.DataFrame, forward: pd.DataFrame, horizon: int) -> Tuple[pd.DataFrame, pd.Series]:
    """逐日按 C 分五层（Q1 最不拥挤、Q5 最拥挤），返回各层平均未来超额。"""
    rows = {q: {} for q in range(1, 6)}
    spreads = {}
    for day in signal.index:
        s = signal.loc[day]
        f = forward.loc[day]
        valid = s.notna() & f.notna()
        if valid.sum() < 25:
            continue
        sv = s[valid]
        fv = f[valid]
        # rank(method="first") 避免分位边界重复导致 qcut 失败。
        buckets = pd.qcut(sv.rank(method="first"), 5, labels=False) + 1
        for q in range(1, 6):
            mask = buckets == q
            if mask.any():
                rows[q].setdefault("values", []).append(float(fv[mask].mean()))
        spreads[day] = float(fv[buckets == 5].mean() - fv[buckets == 1].mean())
    table = pd.DataFrame({
        f"Q{q}": {
            "mean": float(np.mean(rows[q]["values"])) if rows[q].get("values") else float("nan"),
            "days": len(rows[q].get("values", [])),
        }
        for q in range(1, 6)
    }).T
    return table, pd.Series(spreads)


def residualize(signal: pd.DataFrame, control: pd.DataFrame) -> pd.DataFrame:
    """逐日把 signal 对 control 做截面回归，返回残差（去掉水平信息）。"""
    out = pd.DataFrame(np.nan, index=signal.index, columns=signal.columns)
    for day in signal.index:
        y = signal.loc[day]
        x = control.loc[day]
        valid = y.notna() & x.notna()
        if valid.sum() < 20:
            continue
        yv = y[valid].to_numpy(dtype=float)
        xv = x[valid].to_numpy(dtype=float)
        var = float(np.var(xv))
        if var <= 0:
            continue
        beta = float(np.cov(xv, yv, bias=True)[0, 1] / var)
        out.loc[day, valid.index[valid]] = yv - yv.mean() - beta * (xv - xv.mean())
    return out


def double_sort(control: pd.DataFrame, signal: pd.DataFrame, forward: pd.DataFrame,
                horizon: int, n_groups: int = 3) -> pd.DataFrame:
    """先按 C 分 n 组，再在组内按 V5 正负分组，看变化量是否有增量。"""
    labels = [f"C{ i+1 }" for i in range(n_groups)]  # C1=最不拥挤
    daily = {(label, side): [] for label in labels for side in ("V5>0", "V5<=0")}
    for day in control.index:
        c = control.loc[day]
        v = signal.loc[day]
        f = forward.loc[day]
        valid = c.notna() & v.notna() & f.notna()
        if valid.sum() < 30:
            continue
        groups = pd.qcut(c[valid].rank(method="first"), n_groups, labels=False)
        for i, label in enumerate(labels):
            idx = groups[groups == i].index
            if len(idx) < 5:
                continue
            for side, mask in (
                ("V5>0", v.loc[idx] > 0),
                ("V5<=0", v.loc[idx] <= 0),
            ):
                chosen = idx[mask.to_numpy()]
                if len(chosen) >= 3:
                    daily[(label, side)].append(float(f.loc[chosen].mean()))
    rows = []
    for label in labels:
        up = pd.Series(daily[(label, "V5>0")], dtype=float)
        down = pd.Series(daily[(label, "V5<=0")], dtype=float)
        rows.append({
            "crowd": label,
            "V5>0": float(up.mean()) if len(up) else float("nan"),
            "V5<=0": float(down.mean()) if len(down) else float("nan"),
            "diff": float((up - down).mean()) if len(up) and len(down) else float("nan"),
            "t_diff": _nw_tstat((up - down).dropna(), max(5, horizon)) if len(up) and len(down) else float("nan"),
        })
    return pd.DataFrame(rows).set_index("crowd")


def phase_daily_mean(phase: pd.DataFrame, forward: pd.DataFrame) -> Dict[str, pd.Series]:
    """每个相位每日的截面平均未来超额；用于 NW t 检验。"""
    out = {}
    for name in PHASES:
        mask = phase == name
        daily = forward.where(mask).mean(axis=1)
        daily = daily.dropna()
        if not daily.empty:
            out[name] = daily
    return out


def phase_table(phase: pd.DataFrame, forward: pd.DataFrame, horizon: int) -> pd.DataFrame:
    daily = phase_daily_mean(phase, forward)
    rows = []
    for name in PHASES:
        series = daily.get(name)
        if series is None or series.empty:
            rows.append({"phase": name, "mean": float("nan"), "t": float("nan"),
                         "days": 0, "avg_names": float("nan")})
            continue
        counts = (phase == name).sum(axis=1).reindex(series.index)
        rows.append({
            "phase": name,
            "mean": float(series.mean()),
            "t": _nw_tstat(series, max(5, horizon)),
            "days": len(series),
            "avg_names": float(counts.mean()),
        })
    return pd.DataFrame(rows).set_index("phase")


def bucket_table(values: pd.DataFrame, forward: pd.DataFrame, edges: List[float],
                 labels: List[str], horizon: int) -> pd.DataFrame:
    daily_groups = {label: [] for label in labels}
    for day in values.index:
        v = values.loc[day]
        f = forward.loc[day]
        valid = v.notna() & f.notna()
        if valid.sum() < 20:
            continue
        cuts = pd.cut(v[valid], bins=edges, labels=labels, include_lowest=True)
        for label in labels:
            mask = cuts == label
            if mask.any():
                daily_groups[label].append(float(f[valid][mask].mean()))
    rows = []
    for label in labels:
        arr = pd.Series(daily_groups[label], dtype=float)
        rows.append({
            "bucket": label,
            "mean": float(arr.mean()) if len(arr) else float("nan"),
            "t": _nw_tstat(arr, max(5, horizon)),
            "days": len(arr),
        })
    return pd.DataFrame(rows).set_index("bucket")


# ---------------------------------------------------------------- 输出
def write_markdown(path: Path, panel, feats, results: dict, args) -> None:
    lines = []
    add = lines.append
    add("# 申万行业拥挤度周期化研究")
    add("")
    add(f"- 数据源：**{args.source}**（{panel['meta']['value'].iloc[0]}）")
    add(f"- 分析区间：{args.start} → {args.end}；入场滞后 {args.entry_lag} 个交易日")
    add(f"- 行业数：{feats['C'].shape[1]}；交易日：{feats['C'].shape[0]}")
    add("")
    if args.source == "csv":
        add("> 注意：CSV 模式是**代理口径**——指数 turnoverRate 为市值加权，"
            "不是生产 `sw_congestion` 的成分股等权换手率。结论只用于方向性判断，"
            "最终以 clickhouse 模式复跑为准。")
        add("")
    add("## 一、因子 IC（截面 Spearman）")
    add("")
    add("| 信号 | 持有期 | 均值 IC | ICIR | NW t | IC>0 占比 | 天数 |")
    add("|---|---|---|---|---|---|---|")
    for signal_name, signal in results["signals"].items():
        for h in args.horizons:
            stat = results["ic"][(signal_name, h)]
            if stat.get("n", 0) == 0:
                continue
            add(f"| {signal_name} | {h}日 | {_fmt(stat['mean'], 4)} | {_fmt(stat['icir'], 3)} "
                f"| {_fmt(stat['t'], 2)} | {stat['hit']*100:.1f}% | {stat['n']} |")
    add("")
    add("### 中性化 C 后的增量 IC（逐日截面回归残差）")
    add("")
    add("| 残差信号 | 持有期 | 均值 IC | NW t |")
    add("|---|---|---|---|")
    for signal_name, by_h in results["residual_ic"].items():
        for h in args.horizons:
            stat = by_h[h]
            if stat.get("n", 0) == 0:
                continue
            add(f"| {signal_name} | {h}日 | {_fmt(stat['mean'], 4)} | {_fmt(stat['t'], 2)} |")
    add("")
    add("## 二、按 C 五分层（Q1 最不拥挤 → Q5 最拥挤）")
    add("")
    for h in args.horizons:
        table = results["quintile"][("C", h)][0]
        spread = results["quintile"][("C", h)][1]
        add(f"**{h} 日未来超额**")
        add("")
        add("| 层 | 日均超额 | 天数 |")
        add("|---|---|---|")
        for q in table.index:
            add(f"| {q} | {_fmt(float(table.loc[q, 'mean']), 3)}% | {int(table.loc[q, 'days'])} |")
        add("")
        add(f"Q5−Q1（最拥挤−最不拥挤）= {_fmt(float(spread.mean()), 3)}%，"
            f"NW t = {_fmt(_nw_tstat(spread, max(5, h)), 2)}")
        add("")
    add("### V5 在 C 分层内是否还有增量")
    add("")
    for h in args.horizons:
        add(f"**{h} 日未来超额**")
        add("")
        add("| C 组 | V5>0 | V5<=0 | 差（>0 − <=0） | NW t |")
        add("|---|---|---|---|---|")
        table = results["double_sort"][h]
        for label in table.index:
            row = table.loc[label]
            add(f"| {label} | {_fmt(float(row['V5>0'])*100, 3)}% | {_fmt(float(row['V5<=0'])*100, 3)}% "
                f"| {_fmt(float(row['diff'])*100, 3)}% | {_fmt(float(row['t_diff']), 2)} |")
        add("")
    add("## 三、相位事件研究（核心）")
    add("")
    for h in args.horizons:
        add(f"**未来 {h} 日超额**")
        add("")
        add("| 相位 | 日均超额 | NW t | 有效天数 | 日均行业数 |")
        add("|---|---|---|---|---|")
        table = results["phase"][h]
        for name in PHASES:
            if name not in table.index:
                continue
            row = table.loc[name]
            add(f"| {name} | {_fmt(float(row['mean'])*100, 3)}% | {_fmt(float(row['t']), 2)} "
                f"| {int(row['days'])} | {_fmt(float(row['avg_names']), 1)} |")
        add("")
    add("## 四、拥挤持续天数 D80 的衰减")
    add("")
    for h in args.horizons:
        add(f"**未来 {h} 日超额**")
        add("")
        add("| D80 | 日均超额 | NW t | 天数 |")
        add("|---|---|---|---|")
        table = results["d80"][h]
        for label in table.index:
            row = table.loc[label]
            add(f"| {label} | {_fmt(float(row['mean'])*100, 3)}% | {_fmt(float(row['t']), 2)} | {int(row['days'])} |")
        add("")
    if results.get("subperiod") is not None:
        add("## 五、子区间稳健性（启动 − 退潮）")
        add("")
        add("| 区间 | 持有期 | 启动 | 退潮 | 差 |")
        add("|---|---|---|---|---|")
        for (label, h), row in results["subperiod"].items():
            add(f"| {label} | {h}日 | {_fmt(row['start']*100, 2)}% | "
                f"{_fmt(row['exit']*100, 2)}% | {_fmt((row['start']-row['exit'])*100, 2)}% |")
        add("")
    add("## 六、口径与限制")
    add("")
    add("- 信号在 t 日收盘生成，t+1 日收盘入场，再持有 h 日；避免同日收盘成交的前视。")
    add("- 未来收益做了截面去均值，衡量的是行业相对强弱，不含市场 beta。")
    add("- 重叠样本用 Newey-West t 值（滞后至少 5 期），但相位状态高度持续，t 值仍偏乐观。")
    add("- `-C` 只是 v7「低拥挤」方向的代理：v7 实际用 120 日滚动份额分位，"
        "且与动量/相对强弱/趋势合成为组合分。单因子 IC 不能直接等同于组合贡献。")
    add("- CSV 代理口径下二级指数有 148 个，生产 `sw_congestion` 为 131 个二级行业；"
        "行业集合差异会轻微影响截面均值。")
    add("- 生产口径的 `sw_congestion` 分位是扩张窗口，历史越早样本越少；本次从 "
        f"{args.start} 起算，已跳过 2010–2021 的冷启动段。")
    add("- 成分股为当前快照，时序择时存在已知前视偏差；相位结论需结合真实历史成分复核。")
    add("")
    path.write_text("\n".join(lines), encoding="utf-8")


# ---------------------------------------------------------------- 主流程
def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=["auto", "clickhouse", "csv"], default="auto")
    parser.add_argument("--start", default="2022-01-01")
    parser.add_argument("--end", default=pd.Timestamp.today().strftime("%Y-%m-%d"))
    parser.add_argument("--horizons", default="5,10,20")
    parser.add_argument("--entry-lag", type=int, default=1)
    parser.add_argument("--out-dir", default=str(DEFAULT_OUT))
    args = parser.parse_args()
    args.horizons = [int(x) for x in str(args.horizons).split(",") if x.strip()]
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    panel = None
    if args.source in ("auto", "clickhouse"):
        try:
            panel = load_clickhouse(args.start, args.end)
            args.source = "clickhouse"
        except Exception as exc:
            if args.source == "clickhouse":
                raise
            print(f"[warn] ClickHouse 不可用（{exc}），回退到 CSV 代理口径")

    if panel is None:
        panel = load_csv(args.start, args.end)
        args.source = "csv"

    feats = build_features(panel)
    close = panel["close"].sort_index()

    signals = {
        "-C（当前用法）": feats["negC"],
        "V5（5日变化）": feats["v5"],
        "V20（20日变化）": feats["v20"],
        "Flow5（轮动流向）": feats["flow5"],
        "Fresh60（拥挤新高）": feats["fresh60"],
    }

    ic = {}
    for signal_name, signal in signals.items():
        for h in args.horizons:
            fwd = forward_excess(close, h, args.entry_lag)
            # 只统计分析区间内的信号。
            signal_window = signal.loc[(signal.index >= pd.Timestamp(args.start))
                                       & (signal.index <= pd.Timestamp(args.end))]
            fwd_window = fwd.reindex(signal_window.index)
            ic[(signal_name, h)] = ic_summary(signal_window, fwd_window, h)

    quintile = {}
    for h in args.horizons:
        fwd = forward_excess(close, h, args.entry_lag)
        signal = feats["C"].loc[(feats["C"].index >= pd.Timestamp(args.start))
                                & (feats["C"].index <= pd.Timestamp(args.end))]
        quintile[("C", h)] = quintile_spread(signal, fwd.reindex(signal.index), h)

    # 变化量/流向/新高在中性化 C 之后还剩多少信息。
    residuals = {
        "V5⊥C": residualize(feats["v5"], feats["C"]),
        "V20⊥C": residualize(feats["v20"], feats["C"]),
        "Flow5⊥C": residualize(feats["flow5"], feats["C"]),
        "Fresh60⊥C": residualize(feats["fresh60"], feats["C"]),
    }
    residual_ic = {}
    for signal_name, signal in residuals.items():
        residual_ic[signal_name] = {}
        for h in args.horizons:
            fwd = forward_excess(close, h, args.entry_lag)
            window = signal.loc[(signal.index >= pd.Timestamp(args.start))
                                & (signal.index <= pd.Timestamp(args.end))]
            residual_ic[signal_name][h] = ic_summary(window, fwd.reindex(window.index), h)

    double_sort_tables = {}
    for h in args.horizons:
        fwd = forward_excess(close, h, args.entry_lag)
        c = feats["C"].loc[(feats["C"].index >= pd.Timestamp(args.start))
                           & (feats["C"].index <= pd.Timestamp(args.end))]
        v = feats["v5"].reindex(c.index)
        double_sort_tables[h] = double_sort(c, v, fwd.reindex(c.index), h)

    phase = {}
    for h in args.horizons:
        fwd = forward_excess(close, h, args.entry_lag)
        p = feats["phase"].loc[(feats["phase"].index >= pd.Timestamp(args.start))
                               & (feats["phase"].index <= pd.Timestamp(args.end))]
        phase[h] = phase_table(p, fwd.reindex(p.index), h)

    d80 = {}
    for h in args.horizons:
        fwd = forward_excess(close, h, args.entry_lag)
        vals = feats["d80"].loc[(feats["d80"].index >= pd.Timestamp(args.start))
                                & (feats["d80"].index <= pd.Timestamp(args.end))]
        d80[h] = bucket_table(
            vals, fwd.reindex(vals.index),
            edges=[-0.5, 0.5, 4.5, 14.5, 1e9],
            labels=["0", "1-4", "5-14", "15+"],
            horizon=h,
        )

    # 子区间：2022-2024 / 2025-至今
    subperiod = {}
    split = pd.Timestamp("2025-01-01")
    for label, lo, hi in (
        ("2022-2024", pd.Timestamp(args.start), split - pd.Timedelta(days=1)),
        ("2025-至今", split, pd.Timestamp(args.end)),
    ):
        for h in args.horizons:
            fwd = forward_excess(close, h, args.entry_lag)
            p = feats["phase"].loc[(feats["phase"].index >= lo) & (feats["phase"].index <= hi)]
            daily = phase_daily_mean(p, fwd.reindex(p.index))
            start_mean = float(daily["启动"].mean()) if "启动" in daily else float("nan")
            exit_mean = float(daily["退潮"].mean()) if "退潮" in daily else float("nan")
            subperiod[(label, h)] = {"start": start_mean, "exit": exit_mean}

    results = {
        "signals": signals, "ic": ic, "quintile": quintile,
        "residual_ic": residual_ic, "double_sort": double_sort_tables,
        "phase": phase, "d80": d80, "subperiod": subperiod,
    }
    write_markdown(out_dir / "congestion_cycle_study.md", panel, feats, results, args)

    # 明细 CSV，便于复核
    pd.DataFrame([
        {"signal": k[0], "horizon": k[1], **v} for k, v in ic.items()
    ]).to_csv(out_dir / "ic.csv", index=False, encoding="utf-8-sig")
    for h in args.horizons:
        phase[h].to_csv(out_dir / f"phase_h{h}.csv", encoding="utf-8-sig")

    print(f"[done] {out_dir / 'congestion_cycle_study.md'}")


if __name__ == "__main__":
    main()
