"""方向⑥回测：动态仓位管理——解决"下跌趋势仍满仓"的风险暴露错配。

问题
----
v4 策略只要选出 15 个低拥挤行业就满仓（15×6.7%），不管市场牛熊。
实测市场仅 57% 时间在 MA250 上方，43% 处于熊市；最大回撤正发生在
深熊（指数 363 vs MA250 480，2022-04-26）。这是典型的风险暴露错配。

为什么不用"跌破均线清仓"
------------------------
方向⑤已实证：二元清仓开关（market_ma_exit）会把仓位砍到 0，卖在底部、
错过反弹，回撤与收益双双恶化。正确做法是**留底仓的渐进式调节**：
市场越弱仓位越低，但永远保留底仓参与反弹。

三种仓位模式（run_backtest 的 pos_mode 参数）
--------------------------------------------
  trend  趋势档位：价格在 pos_trend_ma 均线上满仓；跌破后按偏离档位
         0.85 / 0.6，深跌到 pos_floor 底仓。默认 MA250、底仓 0.7。
  vol    波动率目标：仓位 = clip(pos_vol_target / 市场20日已实现波动,
         pos_floor, 1)。市场越动荡仓位越低（经典 vol targeting）。
  dd     市场回撤自适应：距 250 日高点回撤从 -5% 到 -25% 时，
         仓位从满仓线性降到 pos_floor。

仓位系数同时作用于新买入预算和已有持仓（按比例减仓，100股整数倍，
至少留100股）；scale 回升时不主动追高，靠正常换手自然恢复仓位。

运行
----
  cd /Users/nan/git/stockdata/backend && ./venv/bin/python ../research/backtest_d6_position.py

结论（2019-01~2026-11，含成本，v4 质量选股基础上叠加）
------------------------------------------------------
  全样本：v4满仓 收益103.4%/夏普1.22/回撤-9.1%/Calmar1.04；
          趋势MA250底0.7 收益91.3%/夏普1.24/回撤-7.5%/Calmar1.15。
  分段：  2019-22 动态仓位全面占优；2023-26（Helix区间）趋势仓位把
          回撤 -15.9%→-11.6%（改善4.3pct），收益 26.6%→21.0%，
          Calmar 0.40→0.44 不降反升——对"回撤大"这一诉求最有效。
  最终选定：趋势 MA250 + 底仓 0.7（温和、可持续、两段都稳）。
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import backtest_common as B

D = B.load_data()
y = B.years_of(D)

BASE = dict(mode="low", D=D, top_n=15, target_w=0.067,
            buffer=15, rebalance_every=5, overheat_pct=50,
            quality_mode="score", quality_w=0.5)

SCENARIOS = [
    ("v4基线(全程满仓)", {}),
    ("趋势MA250 底仓0.7（选定）", dict(pos_mode="trend", pos_trend_ma=250, pos_floor=0.7)),
    ("趋势MA250 底仓0.5", dict(pos_mode="trend", pos_trend_ma=250, pos_floor=0.5)),
    ("趋势MA120 底仓0.7", dict(pos_mode="trend", pos_trend_ma=120, pos_floor=0.7)),
    ("波动目标 vol18% 底仓0.3", dict(pos_mode="vol", pos_vol_target=0.18, pos_floor=0.3)),
    ("市场回撤自适应 底仓0.6", dict(pos_mode="dd", pos_floor=0.6)),
]

if __name__ == "__main__":
    rows = []
    results = {}
    for label, extra in SCENARIOS:
        r = B.run_backtest(**BASE, **extra)
        m = B.metrics(r["nav"], y)
        rows.append((label, r, m))
        results[label] = r
    B.print_table(rows, f"方向⑥ 动态仓位回测  {D['signal_dates'][0]} ~ {D['signal_dates'][-1]}（{y:.1f}年）")

    # 分段校验
    for start, end in [("2019-01-01", "2022-12-31"), ("2023-01-01", "2026-11-13")]:
        seg = dict(D)
        seg["signal_dates"] = [d for d in D["signal_dates"] if start <= d <= end]
        sy = B.years_of(seg)
        srows = []
        for label, extra in SCENARIOS[:3]:
            r = B.run_backtest(**{**BASE, "D": seg}, **extra)
            srows.append((label, r, B.metrics(r["nav"], sy)))
        B.print_table(srows, f"分段 {start} ~ {end}")

    B.save_nav(results, "nav_d6_position.csv")
