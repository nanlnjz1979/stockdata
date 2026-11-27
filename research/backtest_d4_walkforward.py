#!/usr/bin/env python3
"""方向④回测：样本外检验 + 前视偏差对照（识别"伪提升"）。

这个方向不是找新 alpha，而是给方向①-③的结论做可信度背书，并量化
"把回测数字刷高"能虚高多少：

Part A 前视偏差对照
  - lookahead5/20/60：T 日决策时偷看 T+5/20/60 日的拥挤度（未来函数）
  - perfect_foresight：直接按未来 60 日行业收益排序选行业（理论作弊上限）
  两者与真实信号的收益差 = 前视偏差能刷出的"伪收益"。

Part B walk-forward 样本外检验
  - 按自然年切分；每年只用当年之前的交易日做训练期
  - 在候选参数集里按训练期夏普选最优，然后在下一年（从未参与选参）实盘化交易
  - 逐年拼接得到真正的样本外净值，与"全样本事后挑最优"（偷看未来）对比
  若样本外收益远低于全样本挑最优，说明方向①-③的参数存在过拟合风险。

用法
----
  cd /Users/nan/git/stockdata/backend
  ./venv/bin/python ../research/backtest_d4_walkforward.py

只读数据，输出净值 CSV 到 research/backtest_output/nav_d4_walkforward.csv。
"""

from __future__ import annotations

import sys
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))

import backtest_common as B

# 候选参数：(标签, mode, buffer, 调仓间隔)
CANDIDATES = [
    ("追高·裸日频",        "high",    0, 1),
    ("追低·裸日频",        "low",     0, 1),
    ("追低·缓冲5·日频",    "low",     5, 1),
    ("追低·缓冲5·周频",    "low",     5, 5),
    ("追低·缓冲10·双周",   "low",    10, 10),
    ("双因子·缓冲5·周频",  "low_mom", 5, 5),
]
TRAIN_MIN_YEARS = 3          # 至少 3 年训练期才进入样本外


def shifted_cong(D: dict, k: int) -> dict:
    """未来函数：T 日的信号用 T+k 日的拥挤度（k>0 即前视偏差）。"""
    dates = D["signal_dates"]
    out = {}
    for i, d in enumerate(dates):
        out[d] = D["cong"][dates[min(i + k, len(dates) - 1)]]
    return out


def perfect_foresight_cong(D: dict, horizon: int = 60) -> dict:
    """理论作弊上限：把未来 horizon 日行业收益映射成伪拥挤度。

    mode='low' 按 score 升序取前 N，因此给"未来收益越高"的行业赋越小的
    伪 score，等价于完美预知未来排名。仅作对照，绝不可用于实盘。
    """
    close_df = pd.DataFrame(D["close"], index=D["all_dates"], columns=D["codes"])
    ind_fwd = defaultdict(dict)
    for ind, members in D["ind_groups"].items():
        cols = [s for s in members if s in D["code_pos"]]
        if len(cols) < 2:
            continue
        sub = close_df[cols]
        fwd = sub.shift(-horizon) / sub - 1.0
        fwd = fwd.mean(axis=1)
        for d, v in fwd.items():
            if np.isfinite(v):
                ind_fwd[ind][d] = float(v)

    fake = {}
    for d in D["signal_dates"]:
        fake[d] = {ind: -r.get(d, 0.0) for ind, r in ind_fwd.items()}
    return fake


def sub_D(D: dict, dates: list) -> dict:
    """构造只含指定交易日子集的 D（共享底层行情/财务数组，零拷贝）。"""
    E = dict(D)
    E["signal_dates"] = dates
    return E


def part_a(D: dict, y: float):
    print("\n" + "=" * 104)
    print("Part A  前视偏差对照：偷看未来能把回测刷高多少（全部用追低 + 缓冲5 + 周频）")
    print("=" * 104)
    cases = [
        ("真实信号(无未来函数)", None),
        ("lookahead 5 日",      shifted_cong(D, 5)),
        ("lookahead 20 日",     shifted_cong(D, 20)),
        ("lookahead 60 日",     shifted_cong(D, 60)),
        ("完美后视60日(作弊上限)", perfect_foresight_cong(D, 60)),
    ]
    rows, results = [], {}
    for label, cong in cases:
        r = B.run_backtest("low", D, buffer=5, rebalance_every=5, cong=cong)
        results[label] = r
        rows.append((label, r, B.metrics(r["nav"], y)))
    B.print_table(rows)
    base = rows[0][2]["total"]
    print("\n相对真实信号的变化（正=虚高，负=反而变差）:")
    for label, _, m in rows[1:]:
        print(f"  {label:<24} {(m['total']-base)*100:+8.1f}pct  "
              f"(总收益 {m['total']*100:.1f}% / 夏普 {m['sharpe']:.2f})")
    print("  ↑ 拥挤度本身有均值回复特性，单纯前移信号反而选在未来低点；只有直接用未来收益")
    print("    排序（完美后视）才能刷出异常高收益——这类 +700pct 级别的回测一定是未来函数。")
    return results


def part_b(D: dict, y: float):
    dates = D["signal_dates"]
    years = sorted({d[:4] for d in dates})
    test_years = years[TRAIN_MIN_YEARS:]

    def dates_until(year):
        return [d for d in dates if d < f"{year}-01-01"]

    def dates_of(year):
        return [d for d in dates if d.startswith(year)]

    print("\n" + "=" * 104)
    print("Part B  walk-forward 样本外检验：每年只用历史选参，下一年实盘化交易")
    print("=" * 104)
    print(f"训练期起点 {years[0]}，样本外年度 {test_years[0]} ~ {test_years[-1]}（{len(test_years)}年）\n")

    oos_nav, cum = {}, 1.0
    oos_trades = 0
    print(f"{'测试年':<8}{'训练期选中的参数':<24}{'训练夏普':>10}{'样本外收益':>12}")
    print("-" * 60)
    for yy in test_years:
        train = sub_D(D, dates_until(yy))
        train_years = (pd.Timestamp(train["signal_dates"][-1]) -
                       pd.Timestamp(train["signal_dates"][0])).days / 365.25
        scored = []
        for label, mode, buf, every in CANDIDATES:
            r = B.run_backtest(mode, train, buffer=buf, rebalance_every=every)
            scored.append((B.metrics(r["nav"], train_years)["sharpe"], label, mode, buf, every))
        shard, label, mode, buf, every = max(scored, key=lambda x: x[0])  # 训练期夏普最高

        test = sub_D(D, dates_of(yy))
        r = B.run_backtest(mode, test, buffer=buf, rebalance_every=every)
        s = pd.Series(r["nav"]).sort_index()
        year_ret = float(s.iloc[-1] / s.iloc[0] - 1.0)
        # 逐年净值链式拼接：cum 是"之前所有年"的累积收益因子，当年 v 是
        # 从 CAPITAL 起的绝对净值，两者相乘即为连续净值（保持绝对资金口径）。
        for d, v in s.items():
            oos_nav[d] = cum * v
        cum *= (1.0 + year_ret)
        oos_trades += len(r["trades"])
        print(f"{yy:<8}{label:<24}{shard:>10.2f}{year_ret*100:>11.1f}%")

    oos_years = (pd.Timestamp(dates[-1]) - pd.Timestamp(dates_until(test_years[0])[-1])).days / 365.25
    oos_m = B.metrics(oos_nav, oos_years)

    # 对照：全样本事后挑最优（偷看未来）——展示过拟合上界
    full_scored = []
    for label, mode, buf, every in CANDIDATES:
        r = B.run_backtest(mode, D, buffer=buf, rebalance_every=every)
        full_scored.append((B.metrics(r["nav"], y)["sharpe"], label, mode, buf, every, r))
    fsh, flabel, fmode, fbuf, fevery, fr = max(full_scored, key=lambda x: x[0])

    rows = [
        ("walk-forward 样本外", {"nav": oos_nav, "trades": [1] * oos_trades}, oos_m),
        ("全样本事后挑最优(偷看)", fr, B.metrics(fr["nav"], y)),
    ]
    B.print_table(rows, "样本外 vs 偷看未来（交易数仅为示意，样本外为逐年累加）")
    print(f"\n  全样本事后挑中的参数: {flabel}（夏普 {fsh:.2f}）")
    gap = (rows[1][2]["total"] - oos_m["total"]) * 100
    print(f"  偷看未来比真实样本外虚高 {gap:+.1f}pct —— 这就是参数过拟合的量化代价。")
    return oos_nav, flabel


def main():
    D = B.load_data()
    y = B.years_of(D)
    print(f"\n回测区间 {D['signal_dates'][0]} ~ {D['signal_dates'][-1]}（{y:.1f}年）  初始资金 {B.CAPITAL:,.0f}  沪深300池")

    a_results = part_a(D, y)
    oos_nav, _ = part_b(D, y)

    # 合并净值输出：Part A 各对照 + Part B 样本外
    merged = dict(a_results)  # save_nav 期望 {标签: {"nav": ...}} 结构
    merged["walkforward OOS"] = {"nav": oos_nav}
    out = B.save_nav(merged, "nav_d4_walkforward.csv")

    print("\n[总结] 方向④不提供新收益，而是给出可信度边界：")
    print("  1) 前视偏差/完美后视能把收益刷到多高 → 用来识别异常回测；")
    print("  2) walk-forward 样本外收益才是方向①-③结论的真实预期；")
    print("  3) 若样本外显著低于全样本挑最优，实盘应按样本外数值打折预期。")
    print(f"  净值文件: {out}")
    print("\n  免责声明：以上为历史数据回测，不构成投资建议。市场有风险，投资需谨慎。")


if __name__ == "__main__":
    main()
