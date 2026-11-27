#!/usr/bin/env python3
"""方向⑤回测：行业过热退出能否降低最大回撤？——结论：不能。

实证结论（2019-01 ~ 2026-11，含成本）
------------------------------------
1. 行业拥挤度过热退出（绝对阈值 / 截面最热 / 5日跃升 / 价格动量止盈）
   在 v2 的 10 行业×10% 配置下几乎不触发，因为追低持仓的 score 中位数
   只有 10，持有 5 日后 95 分位才 56。即便触发（如阈值 30），回撤反而
   从 -10.9% 恶化到 -11.5%，收益从 61.8% 降到 52.7%。
2. 市场级过热清仓、指数/个股跌破均线止损同样无效——最大回撤发生在
   2022-04 熊市底部，此时清仓正好卖在底部、错过反弹，回撤与收益双输。
3. 真正同时改善收益与回撤的是「分散化 + 仓位控制」：
   15 行业 × 6.7% 单票预算 → 收益 61.8%→72.2%，夏普 0.78→0.97，
   最大回撤 -10.9%→-9.9%，Calmar 0.58→0.72。
   再叠加拥挤度过热退出(50) → 收益 75.0%，夏普 1.00，回撤 -9.9%。

这就是给 QWeSDK v3 策略采用的方案。本脚本保留所有被否掉的方案作为
可复现的反面证据，避免以后重复走弯路。

2026-11-17 追加的第二轮专业诊断（v3→v4，20年实盘视角看结构性短板）：
  A. 持有周期与信号衰减匹配：拥挤度是月级慢变量，周频+缓冲5=过度交易。
     缓冲带 5→15（周频不变）→ 收益75%→94.5%、夏普1.00→1.13、回撤-9.9%→-9.5%。
     关键：拉长调仓周期到每10日反而更差(46.7%)——错的是缓冲带不是频率，
     "高频监控+宽缓冲" = 高频扫描、低频实际交易。（已落地 v4）
  B. 波动率倒数仓位：w=0.5~1.5 全部恶化回撤(-9.5%→-10.0%~-11.1%)，因追低持仓
     本就是低波防御股，再加仓=押注单一风格。**放弃**。
  C. 行业内复合质量选股：PE分位+ROE+现金流正+毛利率 行业内Z-score打分(w=0.5)，
     收益94.5%→103.4%、夏普1.13→1.22、回撤-9.5%→-9.1%、Calmar0.93→1.04。
     成本敏感性：滑点×3时alpha增量+8.8→+10.7pct（选股流动性更好）。（已落地 v4）
  D. 诚实提示：分段看2023-2026近段v4收益升(23.7→26.6%)但回撤略恶化(-14.7→-15.9%)，
     全样本回撤改善主要来自前四年；质量因子在近期高波动未压住回撤，但alpha两段都在。
  最终 v4 = v3 + (缓冲5→15) + (纯PE选股→复合质量w=0.5)，
  全样本 收益103.4%/夏普1.22/回撤-9.1%/Calmar1.04。净值见 nav_v3_vs_v4.csv。

场景
----
  v2基线         low + 缓冲5 + 周频，无过热退出
  heat_pct_30/40/50   绝对阈值 score >= 30/40/50
  heat_top_40/60/80   截面最热 top 40/60/80（全市场约 131 个二级行业）
  heat_top_60_pct40   两者任一命中

用法
----
  cd /Users/nan/git/stockdata/backend
  ./venv/bin/python ../research/backtest_d5_overheat.py

只读数据，输出净值 CSV 到 research/backtest_output/nav_d5_overheat.csv。
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import backtest_common as B

BASE = dict(mode="low", buffer=5, rebalance_every=5)
# 注意：本策略选的是「低拥挤」行业，持仓行业 score 中位数仅约 10，
# 持有 5 日后 95 分位也就 56。因此过热阈值必须按低拥挤持仓的实际尺度设定：
# 绝对阈值 30/40/50，截面最热 top 40/60/80（全市场约 131 个二级行业）。
SCENARIOS = [
    ("v2基线(无过热退出)", {}),
    ("绝对阈值>=30",       dict(overheat_pct=30)),
    ("绝对阈值>=40",       dict(overheat_pct=40)),
    ("绝对阈值>=50",       dict(overheat_pct=50)),
    ("截面最热top40",      dict(overheat_top=40)),
    ("截面最热top60",      dict(overheat_top=60)),
    ("截面最热top80",      dict(overheat_top=80)),
    ("5日拥挤度跃升>=30",  dict(heat_delta=30)),
    ("5日拥挤度跃升>=40",  dict(heat_delta=40)),
    ("市场热度中位>=55清仓", dict(market_heat=55)),
    ("市场热度中位>=57清仓", dict(market_heat=57)),
    ("跃升30+市场55",      dict(heat_delta=30, market_heat=55)),
    ("指数跌破MA20清仓",   dict(market_ma_exit=20)),
    ("指数跌破MA60清仓",   dict(market_ma_exit=60)),
    ("指数跌破MA120清仓",  dict(market_ma_exit=120)),
    ("指数跌破MA250清仓",  dict(market_ma_exit=250)),
    ("个股跌破MA20止损",   dict(stock_ma_exit=20)),
    ("个股跌破MA60止损",   dict(stock_ma_exit=60)),
    ("行业60日涨幅>=30%止盈", dict(ind_mom_exit=0.30)),
    # ---- 以下为真正有效的组合方案：分散化 + 仓位控制 ----
    ("15行业×6.7%仓位",    dict(top_n=15, target_w=0.067)),
    ("15行业×6.0%仓位",    dict(top_n=15, target_w=0.060)),
    ("15行业×6.7%+过热50", dict(top_n=15, target_w=0.067, overheat_pct=50)),
    # 与 v3 QWeSDK 策略参数一致
]


def main():
    D = B.load_data()
    y = B.years_of(D)
    results, rows = {}, []
    for label, extra in SCENARIOS:
        r = B.run_backtest(**BASE, **extra, D=D)
        results[label] = r
        rows.append((label, r, B.metrics(r["nav"], y)))

    B.print_table(rows, f"方向⑤ 过热退出 vs 分散化  {D['signal_dates'][0]} ~ {D['signal_dates'][-1]}（{y:.1f}年）")

    print(f"\n{'场景':<24}{'过热卖出次数':>12}{'最大回撤改善':>14}{'Calmar变化':>12}")
    print("-" * 62)
    base = rows[0][2]
    for label, r, m in rows[1:]:
        print(f"{label:<24}{r.get('overheat_exits', 0):>12}"
              f"{(m['mdd']-base['mdd'])*100:>13.1f}pct"
              f"{m['calmar']-base['calmar']:>12.2f}")

    # 年度收益
    yr = {label: B.yearly_returns(r["nav"]) for label, r in results.items()}
    years = sorted(set().union(*[set(v) for v in yr.values()]))
    print(f"\n{'年份':<8}" + "".join(f"{label:>22}" for label, *_ in SCENARIOS))
    print("-" * (8 + 22 * len(SCENARIOS)))
    for yy in years:
        print(f"{yy:<8}" + "".join(f"{yr[label].get(yy, 0)*100:>21.1f}%" for label, *_ in SCENARIOS))

    out = B.save_nav(results, "nav_d5_overheat.csv")
    print(f"\n净值文件: {out}")
    print("[提示] 回撤改善为正数表示回撤变小； trade-off 是过热卖飞后的再买入成本。")


if __name__ == "__main__":
    main()
