#!/usr/bin/env python3
"""验证 v6ctl 的优化点是否稳健：多参数组合搜索 + 样本外分段 + 参数邻域稳定性。

单参数扫描容易挑出假最优。这里做三层检验：
  1. 组合搜索：多个「单点更优」的参数一起改，看是否叠加。
  2. 邻域稳定性：最优参数附近取值是否都更优（而非孤立尖峰）。
  3. 样本外分段：前 1/3 与后 2/3 分别表现，剔除「只在前段赚钱」的假象。

用法：
  python3 verify_sw31_opt.py --host 127.0.0.1 --password 123456
"""

from __future__ import annotations

import argparse
import itertools
import math
import statistics

from clickhouse_driver import Client

import ablate_sw31 as A
from sweep_sw31 import split_stats


def ev(si, sa, mi, ma, dates, p, **kw):
    nav = A.run_backtest(si, sa, mi, ma, dates, p, **kw)
    s = A.stats(nav)
    thirds = split_stats(nav)
    # 前 1/3 与后 2/3
    t1 = nav[:len(nav) // 3]
    t3 = nav[len(nav) // 3:]

    def _sh(seg):
        if len(seg) < 30:
            return 0.0
        rets = [seg[i][1] / seg[i - 1][1] - 1.0 for i in range(1, len(seg))]
        total = seg[-1][1] / seg[0][1] - 1.0
        years = len(seg) / 252.0
        if years <= 0 or seg[-1][1] <= 0:
            return 0.0
        cagr = seg[-1][1] ** (1 / years) - 1.0
        vol = statistics.pstdev(rets) * math.sqrt(252) if len(rets) > 1 else 0
        return cagr / vol if vol > 0 else 0.0

    s["h1"], s["h2"] = _sh(t1), _sh(t3)
    s["r1"], s["r3"] = t1[-1][1] - 1.0, t3[-1][1] - 1.0
    return s


def main():
    ap = argparse.ArgumentParser(description="v6ctl 优化点稳健性验证")
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--user", default="default")
    ap.add_argument("--password", default="123456")
    args = ap.parse_args()

    client = Client(host=args.host, port=args.port, user=args.user,
                    password=args.password, database="default", connect_timeout=10)
    syms = {m for v in A.SECTOR_POOLS.values() for m in v}
    closes, amounts, dates = A.load_panel(client, syms)
    client.disconnect()
    si, sa, mi, ma = A.build_indices(closes, amounts, dates)
    base = dict(A.DEFAULT)
    print(f"[verify] 交易日 {len(dates)}")

    base_s = ev(si, sa, mi, ma, dates, base)
    print(f"\n基线: 总收益 {base_s['total']*100:.1f}%  夏普 {base_s['sharpe']:.2f}  "
          f"回撤 {base_s['mdd']*100:.1f}%  前1/3夏普 {base_s['h1']:.2f}  后2/3夏普 {base_s['h3'] if False else base_s['h2']:.2f}")

    # ---- 1) maWindow 邻域稳定性 ----
    print("\n" + "=" * 92)
    print("1) maWindow 邻域稳定性（120 附近连续取值）")
    print("=" * 92)
    print(f"    {'maWindow':>9}{'总收益':>10}{'夏普':>8}{'回撤':>9}{'前1/3夏普':>11}{'后2/3夏普':>11}{'前1/3收益':>11}")
    for w in [100, 110, 120, 130, 140, 150, 160, 180, 200, 220, 250, 300]:
        p = dict(base)
        p["maWindow"] = w
        s = ev(si, sa, mi, ma, dates, p)
        print(f"    {w:>9}{s['total']*100:>9.1f}%{s['sharpe']:>8.2f}{s['mdd']*100:>8.1f}%"
              f"{s['h1']:>11.2f}{s['h2']:>11.2f}{s['r1']*100:>10.1f}%")

    # ---- 2) 组合搜索 ----
    print("\n" + "=" * 92)
    print("2) 组合搜索（maWindow × marketBand × bufferOut × trendWindow）")
    print("=" * 92)
    results = []
    grid = {
        "maWindow": [120, 150, 180, 200],
        "marketBand": [0.0, 0.01, 0.02],
        "bufferOut": [8, 10],
        "trendWindow": [60, 90],
    }
    keys = list(grid)
    for combo in itertools.product(*(grid[k] for k in keys)):
        p = dict(base)
        p.update(dict(zip(keys, combo)))
        s = ev(si, sa, mi, ma, dates, p)
        results.append((s["sharpe"], s, dict(zip(keys, combo))))
    results.sort(key=lambda x: -x[0])
    print(f"    {'夏普':>7}{'总收益':>10}{'回撤':>9}{'前1/3夏普':>11}{'后2/3夏普':>11}  参数")
    for sh, s, cfg in results[:12]:
        print(f"    {sh:>7.2f}{s['total']*100:>9.1f}%{s['mdd']*100:>8.1f}%"
              f"{s['h1']:>11.2f}{s['h2']:>11.2f}  {cfg}")
    print("  ...")
    for sh, s, cfg in results[-3:]:
        print(f"    {sh:>7.2f}{s['total']*100:>9.1f}%{s['mdd']*100:>8.1f}%"
              f"{s['h1']:>11.2f}{s['h2']:>11.2f}  {cfg}")

    # ---- 3) 最优组合的邻域 ----
    best_cfg = results[0][2]
    print(f"\n" + "=" * 92)
    print(f"3) 最优组合 {best_cfg} 的单参数扰动")
    print("=" * 92)
    for key in keys:
        print(f"  --- {key} ---")
        for v in grid[key]:
            p = dict(base)
            p.update(best_cfg)
            p[key] = v
            s = ev(si, sa, mi, ma, dates, p)
            mark = " <= 当前" if v == best_cfg[key] else ""
            print(f"    {str(v):>7}  收益{s['total']*100:>7.1f}%  夏普{s['sharpe']:>5.2f}  "
                  f"回撤{s['mdd']*100:>6.1f}%  前1/3 {s['h1']:>5.2f}  后2/3 {s['h2']:>5.2f}{mark}")


if __name__ == "__main__":
    main()
