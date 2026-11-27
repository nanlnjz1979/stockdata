#!/usr/bin/env python3
"""决定性对照：人工挑选的 93 只代表股 vs 真实申万一级行业成分股。

策略源码 `sw_industry_rotation_multifactor_v7.py` 用 `SECTOR_POOLS` 里
人工挑的每行业 3 只代表股合成「行业指数」。这带来两个问题：
  1. 股票池只有 93 只，收益天然集中在少数票上；
  2. 人工选股若是事后挑的（挑了后来涨得好的），就是幸存者偏差。

本脚本用真实成分股（`sw_industry_stocks_v` 的 sw_first_level）重跑同一套
策略逻辑，对比：
  - 代表股池（人工 93 只，原样）
  - 真实成分股池（每行业取成交额最大的 N 只，避免全量 5227 只拖慢）
  - 随机成分股池（同 N 只，随机抽，作为「无选股偏差」的对照）

三种股票池跑同一份参数，比较收益、回撤、利润集中度。

用法：
  python3 sw31_universe_test.py --host 127.0.0.1 --password 123456
"""

from __future__ import annotations

import argparse
import random
import statistics
from collections import defaultdict

from clickhouse_driver import Client

import ablate_sw31 as A


def load_real_constituents(client, per_sector, select_before="2021-12-31"):
    """每行业按 select_before 之前的平均成交额取前 per_sector 只真实成分股。

    select_before 必须早于回测起点，否则就是前视偏差（用未来行情挑股票）。
    默认 2021-12-31：回测从 2022-01-04 起，选股信息只到 2021 年底为止。
    """
    rows = client.execute(
        "SELECT code, sw_first_level FROM sw_industry_stocks_v WHERE sw_first_level != ''")
    by_sector = defaultdict(list)
    for code, sector in rows:
        by_sector[sector].append(code)
    picked = {}
    for sector, codes in by_sector.items():
        if sector not in A.SECTOR_POOLS:
            continue
        ph = ",".join(f"%(c{i})s" for i in range(len(codes)))
        par = {f"c{i}": x for i, x in enumerate(codes)}
        res = client.execute(
            f"""SELECT code, avg(amount) FROM stock_daily_hfq_v
                WHERE code IN ({ph}) AND date >= '2019-01-01' AND date < %(cut)s
                GROUP BY code
                ORDER BY avg(amount) DESC LIMIT {per_sector}""",
            {**par, "cut": select_before})
        picked[sector] = [r[0] for r in res]
    return picked


def load_random_constituents(client, per_sector, seed=42):
    rows = client.execute(
        "SELECT code, sw_first_level FROM sw_industry_stocks_v WHERE sw_first_level != ''")
    by_sector = defaultdict(list)
    for code, sector in rows:
        by_sector[sector].append(code)
    rng = random.Random(seed)
    picked = {}
    for sector, codes in by_sector.items():
        if sector not in A.SECTOR_POOLS:
            continue
        picked[sector] = rng.sample(codes, min(per_sector, len(codes)))
    return picked


def run_with_pools(client, pools, params, start, end, label):
    """用给定股票池复刻策略；pools: {行业: [代码...]}"""
    syms = {m for v in pools.values() for m in v}
    A.SECTOR_POOLS = pools          # 复刻逻辑直接读模块级常量
    closes, amounts, dates = A.load_panel(client, syms)
    dates = [d for d in dates if start <= d <= end]
    keep = set(dates)
    closes = {k: {d: v for d, v in ser.items() if d in keep} for k, ser in closes.items()}
    amounts = {k: {d: v for d, v in ser.items() if d in keep} for k, ser in amounts.items()}
    si, sa, mi, ma = A.build_indices(closes, amounts, dates)
    nav = A.run_backtest(si, sa, mi, ma, dates, params)
    s = A.stats(nav)
    return s, nav, len(syms)


def main():
    ap = argparse.ArgumentParser(description="代表股池 vs 真实成分股池 对照")
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--user", default="default")
    ap.add_argument("--password", default="123456")
    ap.add_argument("--per-sector", type=int, default=3)
    ap.add_argument("--select-before", default="2021-12-31",
                    help="选股信息截止日，必须早于回测起点 2022-01-04")
    args = ap.parse_args()

    client = Client(host=args.host, port=args.port, user=args.user,
                    password=args.password, database="default", connect_timeout=10)

    original = {k: list(v) for k, v in A.SECTOR_POOLS.items()}
    params = dict(A.DEFAULT)

    real = load_real_constituents(client, args.per_sector, args.select_before)
    rand = load_random_constituents(client, args.per_sector)

    print(f"[test] 股票池对比（每行业 {args.per_sector} 只）")
    print(f"  人工代表股: {sum(len(v) for v in original.values())} 只")
    print(f"  真实龙头股: {sum(len(v) for v in real.values())} 只")
    print(f"  随机成分股: {sum(len(v) for v in rand.values())} 只")

    results = []
    for label, pools in (("人工代表股(现策略)", original),
                         ("真实龙头股(成交额前3)", real),
                         ("随机成分股(对照)", rand)):
        s, nav, n = run_with_pools(client, pools, params,
                                   A.BACKTEST_START, A.END, label)
        results.append((label, s, n))
        print(f"\n{label}: 池{n}只")
        print(f"  总收益 {s['total']*100:>7.1f}%  年化 {s['cagr']*100:>5.1f}%  "
              f"夏普 {s['sharpe']:>5.2f}  回撤 {s['mdd']*100:>6.1f}%  "
              f"空仓 {s['flat_ratio']*100:>4.0f}%")

    A.SECTOR_POOLS = original
    client.disconnect()

    print("\n" + "=" * 92)
    print("汇总")
    print("=" * 92)
    print(f"{'股票池':<24}{'池大小':>7}{'总收益':>10}{'年化':>8}{'夏普':>8}{'回撤':>9}")
    for label, s, n in results:
        print(f"{label:<24}{n:>7}{s['total']*100:>9.1f}%{s['cagr']*100:>7.1f}%"
              f"{s['sharpe']:>8.2f}{s['mdd']*100:>8.1f}%")


if __name__ == "__main__":
    main()
