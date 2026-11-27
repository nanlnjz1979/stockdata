#!/usr/bin/env python3
"""方向⑦回测：股票池扩容 × 仓位校准。

背景（实测诊断）
----------------
拥挤度表覆盖 131 个申万二级行业，但沪深300 池内只有 80 个行业有成分股。
低拥挤 top-15 里平均 5.89 个在池内无成分股 → 实际持仓平均只有 9.11 只，
持仓 < 15 只的交易日占 100%。即 v1-v5 长期只在约 61% 仓位上运行，
v3 "15 行业 × 6.7% = 总仓位 100%" 的前提并不成立。

本轮要回答两个可分离的问题
--------------------------
  Q1 池子扩大后收益是否提高？（可能只是因为仓位从 61% 打满了）
  Q2 在**同等敞口**下，不同池子的 alpha 是否不同？（这才是真 alpha）

为此设计两条对照线
  线A 固定单票预算 6.7%（legacy）：池子越大 → 可投槽位越多 → 敞口越高
  线B 敞口对齐：单票预算 = 0.95 / 该池可投槽位数 → 各池敞口基本一致
两线之差 = "敞口效应"与"池子 alpha 效应"的分解。

用法
----
  cd /Users/nan/git/stockdata/backend && ./venv/bin/python ../research/backtest_d7_pool.py

只读数据，不写库。输出净值 CSV 到 research/backtest_output/。
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import backtest_common as B

# 候选池：(标签, index_codes)。000985 中证全指 1977 只 < Worker 5000 上限，可落地。
POOLS = [
    ("沪深300", ("000300",)),
    ("中证500", ("000905",)),
    ("中证1000", ("000852",)),
    ("沪深300+500", ("000300", "000905")),
    ("沪深300+500+1000", ("000300", "000905", "000852")),
    ("中证全指", ("000985",)),
]

# v5 选定的配置
BASE = dict(mode="low", top_n=15, buffer=15, rebalance_every=5, overheat_pct=50,
            quality_mode="score", quality_w=0.5,
            pos_mode="trend", pos_trend_ma=250, pos_floor=0.7)

FIXED_W = 0.067          # v5 单票预算（legacy）
TARGET_EXPOSURE = 0.95   # 线B 的目标总敞口


def investable_slots(D, day):
    """当日 top15 低拥挤行业里，池内确实有成分股的数量。"""
    sc = D["cong"].get(day, {})
    if not sc:
        return 0
    ranked = sorted(sc, key=lambda i: (sc[i], i))[:BASE["top_n"]]
    return sum(1 for i in ranked
               if D["ind_groups"].get(i) and len(D["ind_groups"][i]) > 0)


def avg_slots(D):
    vals = [investable_slots(D, d) for d in D["signal_dates"]]
    return sum(vals) / len(vals) if vals else 0.0


def main():
    rows = []
    results = {}
    summary = []
    for label, codes in POOLS:
        D = B.load_data(index_codes=codes)
        y = B.years_of(D)
        slots = avg_slots(D)

        # 线A：固定单票预算 6.7%（敞口随池子自然变化）
        rA = B.run_backtest(D=D, target_w=FIXED_W, **BASE)
        mA = B.metrics(rA["nav"], y)
        rows.append((f"{label}·线A固定6.7%", rA, mA))
        results[f"{label}·线A固定6.7%"] = rA

        # 线B：敞口对齐 —— 单票预算 = 0.95 / 可投槽位数
        wB = TARGET_EXPOSURE / max(slots, 1.0)
        rB = B.run_backtest(D=D, target_w=wB, **BASE)
        mB = B.metrics(rB["nav"], y)
        rows.append((f"{label}·线B敞口对齐{wB*100:.1f}%", rB, mB))
        results[f"{label}·线B敞口对齐{wB*100:.1f}%"] = rB

        summary.append((label, len(D["codes"]), len(D["ind_groups"]), slots,
                        rA["exposure_avg"], mA, rB["exposure_avg"], mB))
        print(f"[d7] {label}: 池={len(D['codes'])} 可投行业={len(D['ind_groups'])} "
              f"top15可投槽位={slots:.2f} | 线A敞口={rA['exposure_avg']*100:.1f}% "
              f"收益{mA['total']*100:.1f}% 夏普{mA['sharpe']:.2f} | "
              f"线B敞口={rB['exposure_avg']*100:.1f}% 收益{mB['total']*100:.1f}% "
              f"夏普{mB['sharpe']:.2f}", flush=True)

    B.print_table(rows, f"方向⑦ 股票池扩容×仓位校准  {D['signal_dates'][0]} ~ {D['signal_dates'][-1]}")

    print("\n" + "=" * 112)
    print("敞口分解：池子效应 vs 敞口效应")
    print(f"{'池':<16}{'成分数':>8}{'可投行业':>10}{'槽位':>8}{'线A敞口':>10}"
          f"{'线A年化':>10}{'线B敞口':>10}{'线B年化':>10}{'敞口贡献':>10}")
    print("-" * 112)
    for label, ncodes, nind, slots, expA, mA, expB, mB in summary:
        print(f"{label:<16}{ncodes:>8}{nind:>10}{slots:>8.2f}{expA*100:>9.1f}%"
              f"{mA['cagr']*100:>9.1f}%{expB*100:>9.1f}%{mB['cagr']*100:>9.1f}%"
              f"{(mA['cagr']-mB['cagr'])*100:>9.1f}pct")
    print("=" * 112)

    B.save_nav(results, "nav_d7_pool.csv")


if __name__ == "__main__":
    main()
