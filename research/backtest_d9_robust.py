#!/usr/bin/env python3
"""方向⑨：稳健性验证 —— 成本敏感性 + 走查前向（walk-forward）。

方向⑧ 发现 nav_weight 模式把年化从 8.6% 抬到 20%+，但夏普几乎没变，
说明它是"放大"而不是"新增 alpha"，而且换手涨了 5 倍。两个必须回答的问题：

Q1 成本关：这 5 倍换手在滑点变大时会不会把收益吃掉？
Q2 过拟合关：敞口目标是我看完全样本选出来的，必须做样本外检验。

Q1 成本敏感性
  滑点 0.01 / 0.03 / 0.05 元（基线 / 3倍 / 5倍），叠加佣金万1 + 印花税千1 + 过户费。

Q2 走查前向
  按自然年切分。第 Y 年只用 2019~Y-1 的数据在候选配置里选夏普最优，
  然后用该配置跑第 Y 年，逐年拼接成纯样本外净值。
  与「全样本事后挑最优」对比，差距越大说明越可能是过拟合。

用法
----
  cd /Users/nan/git/stockdata/backend
  ./venv/bin/python ../research/backtest_d9_robust.py [q1|q2|all]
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

CANDIDATES = [
    ("legacy·6.7%(v5)", dict(sizing_mode="legacy", target_w=0.067)),
    ("legacy·10.4%(硬顶)", dict(sizing_mode="legacy", target_w=0.104)),
    ("nav·60%", dict(sizing_mode="nav_weight", exposure_target=0.6)),
    ("nav·70%", dict(sizing_mode="nav_weight", exposure_target=0.7)),
    ("nav·80%", dict(sizing_mode="nav_weight", exposure_target=0.8)),
    ("nav·90%", dict(sizing_mode="nav_weight", exposure_target=0.9)),
    ("nav·90%·不补缓冲仓", dict(sizing_mode="nav_weight", exposure_target=0.9,
                                equal_hold_buffer=False)),
    ("nav·80%·不补缓冲仓", dict(sizing_mode="nav_weight", exposure_target=0.8,
                                equal_hold_buffer=False)),
]


def metrics_from_nav(nav, years):
    s = pd.Series(nav).sort_index()
    daily = s.pct_change().dropna()
    if len(daily) < 2 or years <= 0:
        return None
    total = float(s.iloc[-1] / s.iloc[0] - 1.0)
    cagr = (s.iloc[-1] / s.iloc[0]) ** (1.0 / years) - 1.0
    vol = float(daily.std() * np.sqrt(252))
    sharpe = float(daily.mean() * 252 / vol) if vol > 0 else 0.0
    peak = s.cummax()
    mdd = float(((s - peak) / peak).min())
    return dict(total=total, cagr=cagr, vol=vol, sharpe=sharpe, mdd=mdd,
                calmar=cagr / abs(mdd) if mdd < 0 else float("nan"))


def run_q1(D, years_all):
    print("\n" + "=" * 100)
    print("Q1 成本敏感性（滑点倍率 → 年化收益/夏普）")
    print("=" * 100)
    print(f"{'场景':<24}" + "".join(f"{'滑点%.2f元' % sl:>16}" for sl in (0.01, 0.03, 0.05)))
    print("-" * 100)
    for label, extra in CANDIDATES:
        row = f"{label:<24}"
        for sl in (0.01, 0.03, 0.05):
            L.SLIP = sl
            r = L.run_backtest(D=D, **BASE, **extra)
            m = metrics_from_nav(r["nav"], years_all)
            row += f"{m['cagr']*100:>8.1f}%/{m['sharpe']:>5.2f}"
        L.SLIP = 0.01
        print(row)
    print("=" * 100)


def run_q2(D, years_all):
    print("\n" + "=" * 100)
    print("Q2 走查前向（每年只用历史选参，逐年拼接样本外净值）")
    print("=" * 100)
    navs = {}
    for label, extra in CANDIDATES:
        L.SLIP = 0.01
        navs[label] = pd.Series(L.run_backtest(D=D, **BASE, **extra)["nav"]).sort_index()

    def slice_year(s, year):
        return s[s.index.astype(str).str[:4] == str(year)]

    years = sorted({int(d[:4]) for d in D["signal_dates"]})
    start_year = 2022
    picks, oos_parts = [], []
    for y in years:
        if y < start_year:
            continue
        train_years = [t for t in years if t < y]
        best, best_sharpe = None, -1e9
        for label, _ in CANDIDATES:
            seg = pd.concat([slice_year(navs[label], t) for t in train_years])
            seg = seg[~seg.index.duplicated(keep="last")].sort_index()
            m = metrics_from_nav(seg.to_dict(), len(train_years))
            if m and m["sharpe"] > best_sharpe:
                best, best_sharpe = label, m["sharpe"]
        oos = slice_year(navs[best], y)
        picks.append((y, best, best_sharpe))
        oos_parts.append(oos)
        yr_ret = float(oos.iloc[-1] / oos.iloc[0] - 1.0) * 100
        print(f"  {y} 年：训练期选 [{best}]（训练夏普 {best_sharpe:.2f}）"
              f" → 该年样本外收益 {yr_ret:>6.1f}%")

    oos_nav = pd.concat(oos_parts).sort_index()
    oos_nav = oos_nav[~oos_nav.index.duplicated(keep="last")]
    m_oos = metrics_from_nav(oos_nav.to_dict(), len(picks))

    best_is = max(CANDIDATES, key=lambda kv: metrics_from_nav(
        navs[kv[0]].to_dict(), years_all)["sharpe"])
    m_is = metrics_from_nav(navs[best_is[0]].to_dict(), years_all)

    print("-" * 100)
    print(f"  样本外（走查前向 {len(picks)} 年拼接）：年化 {m_oos['cagr']*100:.1f}%  "
          f"夏普 {m_oos['sharpe']:.2f}  回撤 {m_oos['mdd']*100:.1f}%  Calmar {m_oos['calmar']:.2f}")
    print(f"  全样本事后挑最优 [{best_is[0]}]：年化 {m_is['cagr']*100:.1f}%  "
          f"夏普 {m_is['sharpe']:.2f}  回撤 {m_is['mdd']*100:.1f}%")
    gap = m_is["sharpe"] - m_oos["sharpe"]
    print(f"  乐观偏差（全样本夏普 − 样本外夏普）= {gap:+.2f}"
          f"   {'→ 过拟合风险可控' if gap < 0.35 else '→ 过拟合风险显著'}")
    print("=" * 100)


def main():
    only = sys.argv[1] if len(sys.argv) > 1 else "all"
    D = L.load_data()
    years_all = L.years_of(D)
    if only in ("all", "q1"):
        run_q1(D, years_all)
    if only in ("all", "q2"):
        run_q2(D, years_all)


if __name__ == "__main__":
    main()
