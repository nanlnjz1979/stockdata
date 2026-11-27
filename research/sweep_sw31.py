#!/usr/bin/env python3
"""在离线复刻的 v6ctl 上做参数扫描，量化各参数的可优化空间。

沿用 ablate_sw31.py 的复刻逻辑，逐个参数扫描 + 组合搜索，
并对每个候选做「分段一致性」检查（前半段/后半段都要为正），
避免只在这段样本内拟合出来的假最优。

用法：
  python3 sweep_sw31.py --host 127.0.0.1 --password 123456
"""

from __future__ import annotations

import argparse
import itertools
import math
import statistics
from collections import defaultdict
from datetime import date as _date

from clickhouse_driver import Client

import ablate_sw31 as A


def split_stats(nav):
    """把净值序列按中点切成两段，分别算夏普；返回 (前半夏普, 后半夏普, 全段夏普)。"""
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
    half = len(nav) // 2
    return _sh(nav[:half]), _sh(nav[half:]), _sh(nav)


def evaluate(si, sa, mi, ma, dates, p, **kw):
    nav = A.run_backtest(si, sa, mi, ma, dates, p, **kw)
    s = A.stats(nav)
    s["h1"], s["h2"], s["full"] = split_stats(nav)
    return s


def main():
    ap = argparse.ArgumentParser(description="v6ctl 参数扫描")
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
    print(f"[sweep] 交易日 {len(dates)}")

    base = dict(A.DEFAULT)

    print("\n" + "=" * 96)
    print("单参数扫描（基线: 总收益 74.5% 夏普 0.60 回撤 -24.0%）")
    print("=" * 96)

    grids = {
        "topN": [2, 3, 4, 5, 6, 8],
        "bufferOut": [4, 5, 6, 8, 10, 14],
        "bufferIn": [1, 2, 3, 4, 5],
        "stopLoss": [0.05, 0.06, 0.08, 0.10, 0.12, 0.15],
        "stopCooldown": [0, 1, 2, 3, 4],
        "minHoldDays": [0, 5, 10, 15, 20],
        "lookback": [20, 40, 60, 90, 120],
        "maWindow": [60, 90, 120, 150, 200],
        "marketBand": [0.0, 0.01, 0.02, 0.04, 0.06],
        "crowdWindow": [60, 120, 180, 250],
        "trendWindow": [20, 40, 60, 90],
    }

    for name, values in grids.items():
        print(f"\n--- {name} ---")
        print(f"    {'值':>6}{'总收益':>10}{'年化':>8}{'夏普':>8}{'回撤':>9}"
              f"{'前段夏普':>10}{'后段夏普':>10}")
        for v in values:
            p = dict(base)
            p[name] = v
            s = evaluate(si, sa, mi, ma, dates, p)
            flag = ""
            if s["h1"] > 0 and s["h2"] > 0 and s["sharpe"] > 0.60:
                flag = "  <= 两段均为正且优于基线"
            print(f"    {str(v):>6}{s['total']*100:>9.1f}%{s['cagr']*100:>7.1f}%"
                  f"{s['sharpe']:>8.2f}{s['mdd']*100:>8.1f}%"
                  f"{s['h1']:>10.2f}{s['h2']:>10.2f}{flag}")


if __name__ == "__main__":
    main()
