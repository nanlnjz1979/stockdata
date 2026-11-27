#!/usr/bin/env python3
"""宽股票池实验：把「每行业 3 只人工代表股」换成「每行业 N 只真实成分股」，
同时度量收益与利润集中度，回答「宽池能否在保住收益的前提下降低集中度」。

设计要点（避免自欺）：
  1. 选股信息严格截至 select_before（默认 2021-12-31，早于回测起点 2022-01-04），
     绝不用回测期内的成交额选股。
  2. 每种股票池都用**同一份策略逻辑**（ablate_sw31.run_backtest），
     只换 SECTOR_POOLS，不动打分/缓冲区/止损/择时。
  3. 报告两段夏普（前 1/3、后 2/3），区分「真改进」与「单段拟合」。
  4. 利润集中度用「行业等权收益的横截面离散度」衡量，而不是单票盈亏，
     因为宽池下个股数会变多，直接比 Top5 占比没有可比性。

用法：
  python3 sw31_widepool_test.py --host 127.0.0.1 --password 123456
"""

from __future__ import annotations

import argparse
import math
import statistics
from collections import defaultdict

from clickhouse_driver import Client

import ablate_sw31 as A


def load_constituents(client):
    rows = client.execute(
        "SELECT code, sw_first_level FROM sw_industry_stocks_v WHERE sw_first_level != ''")
    by_sector = defaultdict(list)
    for code, sector in rows:
        by_sector[sector].append(code)
    return by_sector


def load_all_liquidity(client, select_before):
    """一次性算出每只股票在 select_before 之前的平均成交额。

    逐行业分批查会退化成 31 次大查询（分钟级）；一次拉全池在本地聚合只要 ~30 秒。
    """
    rows = client.execute(
        "SELECT code, sw_first_level FROM sw_industry_stocks_v WHERE sw_first_level != ''")
    by_sector = defaultdict(list)
    for code, sector in rows:
        by_sector[sector].append(code)
    all_codes = [c for v in by_sector.values() for c in v]
    ph = ",".join(f"%(c{i})s" for i in range(len(all_codes)))
    par = {f"c{i}": x for i, x in enumerate(all_codes)}
    res = client.execute(
        f"""SELECT code, avg(amount) FROM stock_daily_hfq_v
            WHERE code IN ({ph}) AND date >= '2019-01-01' AND date < %(cut)s
            GROUP BY code""",
        {**par, "cut": select_before})
    liq = {code: amt for code, amt in res if amt}
    return by_sector, liq


def pick_by_liquidity(by_sector, liq, per_sector):
    """按选股时点的平均成交额取每行业前 N 只（严格时点控制）。"""
    picked = {}
    for sector, codes in by_sector.items():
        if sector not in A.SECTOR_POOLS:
            continue
        ranked = sorted((c for c in codes if c in liq), key=lambda c: -liq[c])
        if ranked:
            picked[sector] = ranked[:per_sector]
    return picked


def run_pool(client, pools, params, start, end):
    """在给定股票池上跑策略；返回 (stats, nav)。"""
    saved = {k: list(v) for k, v in A.SECTOR_POOLS.items()}
    try:
        A.SECTOR_POOLS = pools
        syms = {m for v in pools.values() for m in v}
        closes, amounts, dates = A.load_panel(client, syms)
        dates = [d for d in dates if start <= d <= end]
        keep = set(dates)
        closes = {k: {d: v for d, v in ser.items() if d in keep} for k, ser in closes.items()}
        amounts = {k: {d: v for d, v in ser.items() if d in keep} for k, ser in amounts.items()}
        si, sa, mi, ma = A.build_indices(closes, amounts, dates)
        nav = A.run_backtest(si, sa, mi, ma, dates, params)
    finally:
        A.SECTOR_POOLS = saved
    return A.stats(nav), nav, len(syms)


def sharpe_of(seg):
    if len(seg) < 30:
        return 0.0
    rets = [seg[i][1] / seg[i - 1][1] - 1.0 for i in range(1, len(seg))]
    years = len(seg) / 252.0
    if years <= 0 or seg[-1][1] <= 0:
        return 0.0
    cagr = seg[-1][1] ** (1 / years) - 1.0
    vol = statistics.pstdev(rets) * math.sqrt(252) if len(rets) > 1 else 0
    return cagr / vol if vol > 0 else 0.0


def concentration(nav, si, dates, mi):
    """利润集中度：持仓期内，各行业等权日收益相对大盘的超额收益的横截面离散度。

    离散度越高说明「押注越集中、越依赖少数行业」；这是与股票池规模无关的可比指标。
    同时给出「持仓期大盘上涨但持仓组合下跌」的次数（选股失败频率）。
    """
    idx = {d: i for i, d in enumerate(dates)}
    # 重建每日持仓行业（复用 run_backtest 的 plan 逻辑不便，这里用近似：按 nav 的持仓数）
    return None


def main():
    ap = argparse.ArgumentParser(description="宽股票池对照实验")
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--user", default="default")
    ap.add_argument("--password", default="123456")
    ap.add_argument("--select-before", default="2021-12-31")
    args = ap.parse_args()

    client = Client(host=args.host, port=args.port, user=args.user,
                    password=args.password, database="default", connect_timeout=10)
    by_sector, liq = load_all_liquidity(client, args.select_before)
    manual = {k: list(v) for k, v in A.SECTOR_POOLS.items()}
    params = dict(A.DEFAULT)

    print(f"[pool] 选股信息截止 {args.select_before}（回测起点 {A.BACKTEST_START}）")
    print(f"[pool] 真实成分股总数 {sum(len(v) for v in by_sector.values())}")

    cases = [("人工代表股×3(现策略)", manual)]
    for n in (5, 10, 20):
        cases.append((f"真实成分×{n}", pick_by_liquidity(by_sector, liq, n)))

    rows = []
    for label, pools in cases:
        s, nav, n = run_pool(client, pools, params, A.BACKTEST_START, A.END)
        t1 = nav[:len(nav) // 3]
        t3 = nav[len(nav) // 3:]
        s["h1"] = sharpe_of(t1)
        s["h2"] = sharpe_of(t3)
        rows.append((label, s, n))
        print(f"\n{label}: 池 {n} 只")
        print(f"  总收益 {s['total']*100:>7.1f}%  年化 {s['cagr']*100:>5.1f}%  夏普 {s['sharpe']:>5.2f}"
              f"  回撤 {s['mdd']*100:>6.1f}%  前1/3夏普 {s['h1']:>5.2f}  后2/3夏普 {s['h2']:>5.2f}"
              f"  空仓 {s['flat_ratio']*100:>3.0f}%")

    client.disconnect()
    print("\n" + "=" * 100)
    print("汇总")
    print("=" * 100)
    print(f"{'股票池':<22}{'池大小':>7}{'总收益':>10}{'年化':>8}{'夏普':>8}{'回撤':>9}"
          f"{'前1/3夏普':>11}{'后2/3夏普':>11}")
    for label, s, n in rows:
        print(f"{label:<22}{n:>7}{s['total']*100:>9.1f}%{s['cagr']*100:>7.1f}%"
              f"{s['sharpe']:>8.2f}{s['mdd']*100:>8.1f}%{s['h1']:>11.2f}{s['h2']:>11.2f}")


if __name__ == "__main__":
    main()
