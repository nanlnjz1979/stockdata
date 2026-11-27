#!/usr/bin/env python3
"""方向⑧回测：nav_weight 仓位模式（按当前净值等权定权重 + 定期再平衡）。

要解决的问题
------------
实测（方向⑦诊断）：legacy 模式每只股票的预算 = **初始资金** × target_w，
而净值从 1000 万涨到 2416 万。老仓位被摊薄成小豆子，长期实际敞口只有
36%~58%，钱越赚越睡。实测 2019 年敞口 30.7%、2026 年 47.7%。

nav_weight 模式改成：每个持仓的目标市值 = 当前净值 × exposure_target × scale
/ 持仓数，并在每次调仓时再平衡（超配减仓、不足补仓），让敞口回到目标值。

对照线
------
  legacy 线A  固定 6.7% 单票预算（v5 原样）
  legacy 线B  固定 10.4% 单票预算（方向⑦ 线B：靠抬高单票比例硬顶敞口）
  nav_weight  按净值等权定权重，敞口由 exposure_target 直接控制

用法
----
  cd /Users/nan/git/stockdata/backend && ./venv/bin/python ../research/backtest_d8_navweight.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import backtest_d7_lab as L

# v5 选定的选股/择时配置
BASE = dict(mode="low", top_n=15, buffer=15, rebalance_every=5, overheat_pct=50,
            quality_mode="score", quality_w=0.5,
            pos_mode="trend", pos_trend_ma=250, pos_floor=0.7)

SEGMENTS = [("全样本", "2019-01-01", "2026-12-31"),
            ("2019-2022", "2019-01-01", "2022-12-31"),
            ("2023-2026", "2023-01-01", "2026-12-31")]


def seg_data(D, start, end):
    seg = dict(D)
    seg["signal_dates"] = [d for d in D["signal_dates"] if start <= d <= end]
    return seg


def main():
    D = L.load_data()
    y = L.years_of(D)

    scenarios = [
        ("legacy·单票6.7%(v5原样)", dict(sizing_mode="legacy", target_w=0.067)),
        ("legacy·单票10.4%(硬顶)", dict(sizing_mode="legacy", target_w=0.104)),
    ]
    for et in (0.5, 0.6, 0.7, 0.8, 0.9, 1.0):
        scenarios.append((f"nav_weight·目标敞口{int(et*100)}%",
                          dict(sizing_mode="nav_weight", exposure_target=et)))
    scenarios.append(("nav_weight·敞口90%·缓冲仓不补",
                      dict(sizing_mode="nav_weight", exposure_target=0.9,
                           equal_hold_buffer=False)))

    results = {}
    for label, extra in scenarios:
        r = L.run_backtest(D=D, **BASE, **extra)
        results[label] = r

    for seg_name, s, e in SEGMENTS:
        rows = []
        sd = D if seg_name == "全样本" else seg_data(D, s, e)
        sy = L.years_of(sd)
        for label, extra in scenarios:
            r = results[label] if seg_name == "全样本" else \
                L.run_backtest(D=sd, **BASE, **extra)
            rows.append((label, r, L.metrics(r["nav"], sy)))
        L.print_table(rows, f"方向⑧ nav_weight 仓位模式 —— {seg_name}  {sy:.1f}年")

    print("\n" + "=" * 112)
    print("实际敞口对照（暴露 legacy 的仓位衰减 vs nav_weight 的定权重）")
    print(f"{'场景':<34}{'平均敞口':>10}{'最大敞口':>10}{'持仓数':>10}")
    print("-" * 112)
    for label, _ in scenarios:
        r = results[label]
        import numpy as np
        print(f"{label:<34}{r['exposure_avg']*100:>9.1f}%{r['exposure_max']*100:>9.1f}%"
              f"{np.mean(r['positions_series']):>10.1f}")
    print("=" * 112)

    L.save_nav(results, "nav_d8_navweight.csv")


if __name__ == "__main__":
    main()
