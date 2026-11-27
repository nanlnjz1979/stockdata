#!/usr/bin/env python3
"""方向①回测：拥挤度反转——追低不追高。

验证假设
--------
拥挤度与行业未来收益显著负相关（截面 IC = -0.135，正 IC 占比仅 32%，
分层收益从最低拥挤组 +4.01% 单调递减到最高组 -0.13%）。现策略选拥挤度
最高的 10 个行业，等于把这股负向力量反过来吃。改成选最低的 10 个行业应提升收益。

场景
----
  baseline       现策略：追高 + 裸日频
  d1_bare        方向①裸反转：追低 + 日频（验证"单纯反转"的增量）
  d1_buffer      追低 + 缓冲5 + 日频
  d1_buffer_week 追低 + 缓冲5 + 周频（反转 + 换手优化的组合效果）

用法
----
  cd /Users/nan/git/stockdata/backend
  ./venv/bin/python ../research/backtest_d1_reversal.py

只读数据，输出净值 CSV 到 research/backtest_output/nav_d1_reversal.csv。

注意：财务数据按 (visible_date, 报告期) 确定性排序，基准数值稳定可复现；
      原始综合脚本因同日多份财报未排序，收益会在 -39%~-49% 间漂移。
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import backtest_common as B

SCENARIOS = [
    ("baseline 追高·日频",       "high", 0, 1),
    ("d1 追低·日频(裸反转)",     "low",  0, 1),
    ("d1 追低·缓冲5·日频",       "low",  5, 1),
    ("d1 追低·缓冲5·周频",       "low",  5, 5),
]


def main():
    D = B.load_data()
    y = B.years_of(D)
    results, rows = {}, []
    for label, mode, buf, every in SCENARIOS:
        r = B.run_backtest(mode, D, buffer=buf, rebalance_every=every)
        results[label] = r
        rows.append((label, r, B.metrics(r["nav"], y)))

    B.print_table(rows, f"方向① 拥挤度反转回测  {D['signal_dates'][0]} ~ {D['signal_dates'][-1]}（{y:.1f}年）")

    base = rows[0][2]
    print("\n相对基准(追高·日频)的改善:")
    for label, _, m in rows[1:]:
        print(f"  {label:<24} 总收益 {(m['total']-base['total'])*100:+7.1f}pct  "
              f"年化 {(m['cagr']-base['cagr'])*100:+6.1f}pct  "
              f"夏普 {m['sharpe']-base['sharpe']:+6.2f}")

    # 年度收益
    yr = {label: B.yearly_returns(r["nav"]) for label, r in results.items()}
    years = sorted(set().union(*[set(v) for v in yr.values()]))
    print(f"\n{'年份':<8}" + "".join(f"{label:>24}" for label, *_ in SCENARIOS))
    print("-" * (8 + 24 * len(SCENARIOS)))
    for yy in years:
        print(f"{yy:<8}" + "".join(f"{yr[label].get(yy, 0)*100:>23.1f}%" for label, *_ in SCENARIOS))

    out = B.save_nav(results, "nav_d1_reversal.csv")

    # 结论提示：实证显示单纯反转的增量有限，大头来自换手优化（见方向③）
    bare, combo = rows[1][2], rows[3][2]
    print(f"\n[结论] 裸反转相对基准 {(bare['total']-base['total'])*100:+.1f}pct；"
          f"反转+缓冲+周频 {(combo['total']-base['total'])*100:+.1f}pct。")
    print("       单纯反转方向正确但增量有限，带成本时换手损耗才是主导——见方向③。")
    print(f"       净值文件: {out}")


if __name__ == "__main__":
    main()
