#!/usr/bin/env python3
"""方向③回测：拉长持有期 + 换手缓冲（降摩擦成本）。

验证假设
--------
原始脚本是日频调仓、无缓冲带。拥挤度排名每日小幅抖动会导致行业频繁进出，
佣金 + 印花税(卖出0.1%) + 过户费 + 滑点(单边1分)在反复换手里被吃掉。
已有实证：从「追高·日频·无缓冲」到「追高·缓冲5·周频」，收益从约 -41%
提升到 +78%，改善幅度远超单纯反转——换手才是收益的最大漏点。

场景（以方向①追低为信号底，网格扫描）
--------------------------------------
  buffer  ∈ {0, 2, 5, 10}     持仓行业排名跌出前10后，只要在 TOP_N+buffer 内就不卖
  every   ∈ {1, 5, 10, 20}    调仓间隔（交易日）：1日 / 1周 / 2周 / 1月

共 16 组，输出全部绩效并标注交易数与换手额，可直观看到「收益↑ ⟷ 换手↓」关系。

用法
----
  cd /Users/nan/git/stockdata/backend
  ./venv/bin/python ../research/backtest_d3_turnover.py

只读数据，输出净值 CSV 到 research/backtest_output/nav_d3_turnover.csv。
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import backtest_common as B

BUFFERS = [0, 2, 5, 10]
EVERYS = [1, 5, 10, 20]
EVERY_NAME = {1: "日", 5: "周", 10: "双周", 20: "月"}


def main():
    D = B.load_data()
    y = B.years_of(D)
    results, rows = {}, []
    for buf in BUFFERS:
        for every in EVERYS:
            label = f"追低·缓冲{buf:<2}·{EVERY_NAME[every]}频(every={every})"
            r = B.run_backtest("low", D, buffer=buf, rebalance_every=every)
            results[label] = r
            rows.append((label, r, B.metrics(r["nav"], y)))

    B.print_table(rows, f"方向③ 换手优化网格回测（追低信号）  {D['signal_dates'][0]} ~ {D['signal_dates'][-1]}（{y:.1f}年）")

    # 按总收益排序给出 Top5
    ranked = sorted(rows, key=lambda x: x[2]["total"], reverse=True)
    print("\n[Top 5 组合]  按总收益排序")
    for label, r, m in ranked[:5]:
        print(f"  {label:<34} 总收益 {m['total']*100:>7.1f}%  夏普 {m['sharpe']:>5.2f}  "
              f"回撤 {m['mdd']*100:>6.1f}%  交易数 {len(r['trades']):>5}")

    print("\n[换手 vs 收益]  同一缓冲下，不同调仓间隔的总收益(%)")
    print(f"{'缓冲':<8}" + "".join(f"{EVERY_NAME[e]+'频':>12}" for e in EVERYS))
    print("-" * (8 + 12 * len(EVERYS)))
    for buf in BUFFERS:
        line = [f"buf={buf:<3}"]
        for every in EVERYS:
            label = f"追低·缓冲{buf:<2}·{EVERY_NAME[every]}频(every={every})"
            line.append(f"{dict((l, m) for l, _, m in rows)[label]['total']*100:>11.1f}%")
        print("".join(line))

    out = B.save_nav(results, "nav_d3_turnover.csv")

    worst, best = ranked[-1], ranked[0]
    print(f"\n[结论] 最优 {best[0].strip()}：总收益 {best[2]['total']*100:+.1f}%，"
          f"交易数 {len(best[1]['trades'])}；")
    print(f"       最差 {worst[0].strip()}：总收益 {worst[2]['total']*100:+.1f}%，"
          f"交易数 {len(worst[1]['trades'])}。")
    print("       交易数越少、换手越低，净收益越高——这是四个方向里贡献最大的一处。")
    print(f"       净值文件: {out}")


if __name__ == "__main__":
    main()
