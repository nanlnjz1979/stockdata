#!/usr/bin/env python3
"""方向②回测：低拥挤 + 高动量双因子。

验证假设
--------
拥挤度水平截面 IC = -0.135（负向），动量单独几乎无效（60日动量 IC = -0.005），
但两者互补：组合因子「-拥挤度 + 60日动量*100」的截面 IC 翻正到 +0.089，
正 IC 占比 68%。因此叠加动量应比单纯追低更强。

场景
----
  low_w_week      对照：单纯追低 + 缓冲5 + 周频
  dual_w100_week  方向②：双因子(动量权重100) + 缓冲5 + 周频
  dual_w50_week   双因子(动量权重50)，检验权重敏感性
  dual_w100_daily 双因子 + 日频，检验换手影响是否仍主导
  dual_w100_qual  双因子 + 质量过滤(ROE>0)，检验避开低PE价值陷阱

用法
----
  cd /Users/nan/git/stockdata/backend
  ./venv/bin/python ../research/backtest_d2_dual_factor.py

只读数据，输出净值 CSV 到 research/backtest_output/nav_d2_dual_factor.csv。
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import backtest_common as B

# (标签, mode, buffer, 调仓间隔, 动量权重, 质量过滤)
SCENARIOS = [
    ("low    追低·缓冲5·周频",       "low",     5, 5, 100.0, False),
    ("dual   双因子w100·缓冲5·周频", "low_mom", 5, 5, 100.0, False),
    ("dual   双因子w50·缓冲5·周频",  "low_mom", 5, 5, 50.0,  False),
    ("dual   双因子w100·缓冲5·日频", "low_mom", 5, 1, 100.0, False),
    ("dual   双因子w100·周频+ROE>0", "low_mom", 5, 5, 100.0, True),
]


def main():
    D = B.load_data()
    y = B.years_of(D)
    results, rows = {}, []
    for label, mode, buf, every, mw, qual in SCENARIOS:
        r = B.run_backtest(mode, D, buffer=buf, rebalance_every=every,
                           quality=qual, mom_weight=mw)
        results[label] = r
        rows.append((label, r, B.metrics(r["nav"], y)))

    B.print_table(rows, f"方向② 低拥挤+高动量双因子回测  {D['signal_dates'][0]} ~ {D['signal_dates'][-1]}（{y:.1f}年）")

    base = rows[0][2]
    print("\n相对单纯追低(low·缓冲5·周频)的增量:")
    for label, _, m in rows[1:]:
        print(f"  {label:<30} 总收益 {(m['total']-base['total'])*100:+7.1f}pct  "
              f"年化 {(m['cagr']-base['cagr'])*100:+6.1f}pct  "
              f"夏普 {m['sharpe']-base['sharpe']:+6.2f}")

    out = B.save_nav(results, "nav_d2_dual_factor.csv")

    dual = rows[1][2]
    print(f"\n[结论] 双因子相对单纯追低总收益 {(dual['total']-base['total'])*100:+.1f}pct、"
          f"夏普 {dual['sharpe']-base['sharpe']:+.2f}。")
    print("       动量单独无效但与拥挤度互补；注意 IC 改善不等于带成本净值一定改善，")
    print("       需结合方向③的换手优化一起看。")
    print(f"       净值文件: {out}")


if __name__ == "__main__":
    main()
