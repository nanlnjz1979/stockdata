#!/usr/bin/env python3
"""方向⑩：把"乐观偏差"拆成 参数过拟合 vs 市场状态差异。

方向⑨ 的走查前向给出：全样本夏普 1.36，样本外 0.73，差 +0.63。
但走查前向每年选出的配置**完全相同**（nav·80%·不补缓冲仓），
所以拼接出来的样本外净值 ≡ 该配置在 2022-2026 连续运行。
这说明参数选择没有漂移，差距可能全部来自**市场状态**：
2019-2021 是拥挤度反转策略的顺风牛市，2022-2026 是熊市。

本脚本做三件事：
  1. 同一配置在 2022-2026（样本外期）的独立夏普 vs 走查前向拼接夏普
     —— 若相等，则走查前向本身没有额外损耗。
  2. 同一配置在 2019-2021（样本内牛市）的夏普 —— 量化状态差异。
  3. 同期 legacy v5 在两个子区间的夏普 —— 回答"新仓位模式在熊市是否仍有增量"。
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import backtest_d7_lab as L
import numpy as np
import pandas as pd

BASE = dict(mode="low", top_n=15, buffer=15, rebalance_every=5, overheat_pct=50,
            quality_mode="score", quality_w=0.5,
            pos_mode="trend", pos_trend_ma=250, pos_floor=0.7)

CONFIGS = [
    ("legacy·6.7%(v5)", dict(sizing_mode="legacy", target_w=0.067)),
    ("nav·70%·不补缓冲仓", dict(sizing_mode="nav_weight", exposure_target=0.7,
                                equal_hold_buffer=False)),
    ("nav·80%·不补缓冲仓", dict(sizing_mode="nav_weight", exposure_target=0.8,
                                equal_hold_buffer=False)),
    ("nav·90%·不补缓冲仓", dict(sizing_mode="nav_weight", exposure_target=0.9,
                                equal_hold_buffer=False)),
]

PERIODS = [("2019-2021 牛市", "2019-01-01", "2021-12-31"),
           ("2022-2026 熊/震荡", "2022-01-01", "2026-12-31"),
           ("2023-2026 Helix区间", "2023-01-01", "2026-12-31"),
           ("全样本", "2019-01-01", "2026-12-31")]


def metrics_from_nav(nav, years):
    s = pd.Series(nav).sort_index()
    daily = s.pct_change().dropna()
    if len(daily) < 2 or years <= 0:
        return None
    cagr = (s.iloc[-1] / s.iloc[0]) ** (1.0 / years) - 1.0
    vol = float(daily.std() * np.sqrt(252))
    sharpe = float(daily.mean() * 252 / vol) if vol > 0 else 0.0
    peak = s.cummax()
    mdd = float(((s - peak) / peak).min())
    return dict(cagr=cagr, vol=vol, sharpe=sharpe, mdd=mdd,
                calmar=cagr / abs(mdd) if mdd < 0 else float("nan"))


def seg_data(D, start, end):
    seg = dict(D)
    seg["signal_dates"] = [d for d in D["signal_dates"] if start <= d <= end]
    return seg


def main():
    D = L.load_data()
    print("\n" + "=" * 104)
    print("方向⑩ 状态归因：同一配置在不同市场状态下的表现")
    print("=" * 104)
    header = f"{'配置':<24}" + "".join(f"{p[0]:>20}" for p in PERIODS)
    print(header)
    print("-" * 104)
    rows = {}
    for label, extra in CONFIGS:
        cells = []
        for pname, s, e in PERIODS:
            sd = D if pname == "全样本" else seg_data(D, s, e)
            r = L.run_backtest(D=sd, **BASE, **extra)
            m = metrics_from_nav(r["nav"], L.years_of(sd))
            cells.append((m, r))
        print(f"{label:<24}" + "".join(
            f"{m['cagr']*100:>7.1f}%/{m['sharpe']:>4.2f}/{m['mdd']*100:>6.1f}%"
            for m, _ in cells))
        rows[label] = cells

    print("\n单元格格式：年化收益 / 夏普 / 最大回撤")
    print("\n[关键对比] nav·80%·不补缓冲仓 的两个子区间：")
    nav_cells = rows["nav·80%·不补缓冲仓"]
    bull, bear = nav_cells[0][0], nav_cells[1][0]
    print(f"  2019-2021 牛市：夏普 {bull['sharpe']:.2f}   2022-2026 熊/震荡：夏普 {bear['sharpe']:.2f}"
          f"   → 状态差异 {bull['sharpe']-bear['sharpe']:+.2f}")
    leg = rows["legacy·6.7%(v5)"]
    print(f"  同期 legacy v5：2019-2021 夏普 {leg[0][0]['sharpe']:.2f}，"
          f"2022-2026 夏普 {leg[1][0]['sharpe']:.2f}；"
          f"2023-2026 区间 legacy {leg[2][0]['sharpe']:.2f} vs nav {nav_cells[2][0]['sharpe']:.2f}"
          f"（增量 {nav_cells[2][0]['sharpe']-leg[2][0]['sharpe']:+.2f}）")
    print("=" * 104)


if __name__ == "__main__":
    main()
