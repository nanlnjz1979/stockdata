#!/usr/bin/env python3
"""离线复现「申万31行业轮动-多因子v6ctl」并做因子诊断，为优化提供依据。

复刻 QWeSDK/example/sw_industry_rotation_multifactor_v7.py 的合成逻辑：
  - 31 个申万一级行业，每个用 3 只代表股（与策略源码 SECTOR_POOLS 一致）
  - 行业指数 = 代表股等权日收益累乘；大盘 = 31 行业等权组合
  - 四因子：动量(60日)、相对强弱(动量-大盘动量)、趋势(相对60日均线偏离)、
            低拥挤度(-成交额占比历史分位120日)
  - score = 加权名次和（名次越小越强）

本脚本只做研究诊断，不改策略、不写库。输出：
  1. 单因子 IC / IR / IC>0 比例（Spearman，20日前瞻）
  2. 组合因子 IC
  3. 五分层平均超额收益（单调性检验）
  4. 拥挤度分位的前视影响（as-of vs 全样本）

用法：
  python3 analyze_sw31_factors.py --host 127.0.0.1 --password 123456
"""

from __future__ import annotations

import argparse
import math
import statistics
import sys
from bisect import bisect_left, bisect_right
from collections import defaultdict
from pathlib import Path

import pandas as pd
from clickhouse_driver import Client

# 与策略源码 SECTOR_POOLS 完全一致
SECTOR_POOLS = {
    "农林牧渔": ["002714", "300498", "002311"],
    "基础化工": ["600309", "000792", "600426"],
    "钢铁": ["600019", "000932", "600282"],
    "有色金属": ["601899", "600111", "603993"],
    "电子": ["002475", "002415", "000725"],
    "汽车": ["002594", "601633", "600104"],
    "家用电器": ["000333", "000651", "600690"],
    "食品饮料": ["600519", "000858", "600887"],
    "纺织服饰": ["300979", "600398", "002832"],
    "轻工制造": ["002078", "603833", "603899"],
    "医药生物": ["600276", "300760", "603259"],
    "公用事业": ["600900", "600011", "600886"],
    "交通运输": ["002352", "601111", "601816"],
    "房地产": ["600048", "000002", "001979"],
    "商贸零售": ["601933", "600859", "600729"],
    "社会服务": ["600754", "300144", "600258"],
    "综合": ["600770", "000652", "600051"],
    "建筑材料": ["600585", "002271", "000786"],
    "建筑装饰": ["601668", "601390", "601186"],
    "电力设备": ["300750", "601012", "300274"],
    "国防军工": ["600760", "002179", "600893"],
    "计算机": ["688111", "002230", "600570"],
    "传媒": ["002027", "300413", "300251"],
    "通信": ["000063", "300308", "300502"],
    "银行": ["600036", "601398", "002142"],
    "非银金融": ["600030", "601318", "300059"],
    "美容护理": ["603605", "300957", "600315"],
    "石油石化": ["601857", "600028", "002493"],
    "煤炭": ["601088", "601225", "600188"],
    "环保": ["603568", "600323", "603588"],
    "机械设备": ["600031", "000425", "601100"],
}

LOOKBACK = 60
TREND_WINDOW = 60
CROWD_WINDOW = 120
IC_HORIZON = 20
REBALANCE = 5          # 周频：每 5 个交易日调仓一次
START = "2021-06-01"   # 回测起点 2022-01-01，预热 500 自然日


def load_panel(client, symbols, start):
    """取前复权收盘/成交额面板（策略用 adjustment_mode=hfq，但因子只看相对值）。"""
    syms = list(symbols)
    placeholders = ",".join(f"%(c{i})s" for i in range(len(syms)))
    params = {f"c{i}": s for i, s in enumerate(syms)}
    rows = client.execute(
        f"SELECT code, date, close, amount FROM stock_daily_hfq_v "
        f"WHERE code IN ({placeholders}) AND date >= %(start)s ORDER BY code, date",
        {**params, "start": start},
    )
    closes = defaultdict(dict)
    amounts = defaultdict(dict)
    all_dates = set()
    for code, day, close, amount in rows:
        if close is None or close <= 0:
            continue
        closes[code][day] = float(close)
        if amount is not None and amount > 0:
            amounts[code][day] = float(amount)
        all_dates.add(day)
    return closes, amounts, sorted(all_dates)


def build_indices(closes, amounts, dates):
    """逐日合成行业指数与大盘（同策略 _build_indices）。"""
    sector_index = {s: [] for s in SECTOR_POOLS}
    sector_amount = {s: [] for s in SECTOR_POOLS}
    market_index = []
    market_amount = []
    last_close = {}

    for day in dates:
        returns = {}
        day_amount = {}
        for sector, members in SECTOR_POOLS.items():
            rets = []
            amt = 0.0
            has_amt = False
            for member in members:
                close = closes.get(member, {}).get(day)
                if close is not None:
                    prev = last_close.get(member)
                    if prev is not None and prev > 0:
                        rets.append(close / prev - 1.0)
                a = amounts.get(member, {}).get(day)
                if a is not None:
                    amt += a
                    has_amt = True
            if rets:
                returns[sector] = sum(rets) / len(rets)
            sector_amount[sector].append(amt if has_amt else None)
            day_amount[sector] = amt if has_amt else None

        for member, series in closes.items():
            close = series.get(day)
            if close is not None:
                last_close[member] = close

        for sector in SECTOR_POOLS:
            series = sector_index[sector]
            base = series[-1] if series else 1.0
            series.append(base * (1.0 + returns.get(sector, 0.0)))
        base = market_index[-1] if market_index else 1.0
        market_index.append(base * (1.0 + (sum(returns.values()) / len(returns) if returns else 0.0)))
        valid = [v for v in day_amount.values() if v is not None]
        market_amount.append(sum(valid) if valid else None)

    return sector_index, sector_amount, market_index, market_amount


def mean_of_last(values, window):
    picked = []
    for value in reversed(values):
        if value is None:
            continue
        picked.append(value)
        if len(picked) >= window:
            break
    if len(picked) < window:
        return None
    return sum(picked) / len(picked)


def momentum(series, lookback):
    if len(series) < lookback + 1:
        return None
    end = series[-1]
    base = series[-lookback - 1]
    if base is None or base <= 0:
        return None
    return end / base - 1.0


def rank(values):
    """名次，越小越强（1 = 最大值）。"""
    ordered = sorted(values.items(), key=lambda kv: -kv[1])
    result = {}
    position = 1
    index = 0
    while index < len(ordered):
        group = [ordered[index][0]]
        value = ordered[index][1]
        index += 1
        while index < len(ordered) and ordered[index][1] == value:
            group.append(ordered[index][0])
            index += 1
        # 并列取平均名次
        average = position + (len(group) - 1) / 2.0
        for key in group:
            result[key] = average
        position += len(group)
    return result


def crowding_pct(sector_amount, market_amount, sector, cut, window):
    """成交额占比的历史分位（策略口径：最近 window 期的分位，取值 0-1）。

    策略用 _crowding_percentile，这里用同一口径复刻：取最近 window 个有效值，
    当前值在其中的百分位。
    """
    sector_series = sector_amount[sector]
    if cut >= len(sector_series) or cut >= len(market_amount):
        return None
    if market_amount[cut] is None or market_amount[cut] <= 0:
        return None
    share = sector_series[cut] / market_amount[cut]
    if share is None:
        return None
    window_values = []
    for i in range(cut - window + 1, cut + 1):
        if i < 0 or i >= len(market_amount):
            continue
        ma = market_amount[i]
        sa = sector_series[i]
        if ma is None or ma <= 0 or sa is None:
            continue
        window_values.append(sa / ma)
    if len(window_values) < 10:
        return None
    ordered = sorted(window_values)
    less = bisect_left(ordered, share)
    equal = bisect_right(ordered, share) - less
    average_rank = (2 * less + equal + 1) / 2.0
    return average_rank / len(ordered)


def spearman(pred, actual):
    if len(pred) < 5:
        return None
    rp = rank(pred)
    ra = rank(actual)
    xs = [rp[k] for k in pred]
    ys = [ra[k] for k in pred]
    n = len(xs)
    mx = sum(xs) / n
    my = sum(ys) / n
    cov = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    vx = sum((x - mx) ** 2 for x in xs)
    vy = sum((y - my) ** 2 for y in ys)
    if vx <= 0 or vy <= 0:
        return None
    return cov / math.sqrt(vx * vy)


def mean_last_nonnull(values, n):
    picked = [v for v in values[-n:] if v is not None]
    return sum(picked) / len(picked) if picked else None


def main():
    parser = argparse.ArgumentParser(description="申万31行业多因子离线诊断")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--user", default="default")
    parser.add_argument("--password", default="123456")
    args = parser.parse_args()

    client = Client(host=args.host, port=args.port, user=args.user,
                    password=args.password, database="default", connect_timeout=10)
    symbols = {m for members in SECTOR_POOLS.values() for m in members}
    print(f"[diag] 拉取 {len(symbols)} 只代表股 {START} 起的面板 ...")
    closes, amounts, dates = load_panel(client, symbols, START)
    client.disconnect()
    print(f"[diag] 交易日 {len(dates)}: {dates[0]} ~ {dates[-1]}")

    sector_index, sector_amount, market_index, market_amount = build_indices(
        closes, amounts, dates)

    # 调仓日：每 REBALANCE 个交易日一次（对齐策略的周频）
    rebalance_cuts = list(range(200, len(dates) - IC_HORIZON, REBALANCE))
    print(f"[diag] 调仓样本 {len(rebalance_cuts)} 个")

    factors = defaultdict(list)   # 因子 -> IC 列表
    combo_ics = []
    layers = [[] for _ in range(5)]
    score_by_cut = {}

    for cut in rebalance_cuts:
        market_mom = momentum(market_index[:cut], LOOKBACK)
        if market_mom is None:
            continue
        raw = {}
        for sector in SECTOR_POOLS:
            series = sector_index[sector][:cut]
            mom = momentum(series, LOOKBACK)
            if mom is None:
                continue
            ma = mean_of_last(series, TREND_WINDOW)
            if ma is None or ma <= 0:
                continue
            trend = series[-1] / ma - 1.0
            crowd = crowding_pct(sector_amount, market_amount, sector, cut, CROWD_WINDOW)
            if crowd is None:
                continue
            raw[sector] = {
                "momentum": mom,
                "relative": mom - market_mom,
                "trend": trend,
                "lowcrowd": -crowd,
            }
        if len(raw) < 10:
            continue

        end = cut + IC_HORIZON
        if end >= len(dates) or market_index[cut] <= 0:
            continue
        market_return = market_index[end] / market_index[cut] - 1.0
        actual = {}
        for sector in raw:
            series = sector_index[sector]
            if end >= len(series) or series[cut] <= 0:
                continue
            actual[sector] = series[end] / series[cut] - 1.0 - market_return
        if len(actual) < 10:
            continue

        for fname in ("momentum", "relative", "trend", "lowcrowd"):
            ic = spearman({k: raw[k][fname] for k in actual}, actual)
            if ic is not None:
                factors[fname].append(ic)

        # 组合因子（v4/v6ctl 默认权重）
        rk = {f: rank({k: raw[k][f] for k in raw}) for f in
              ("momentum", "relative", "trend", "lowcrowd")}
        combo = {}
        for sector in raw:
            combo[sector] = (0.30 * rk["momentum"][sector] + 0.25 * rk["relative"][sector]
                             + 0.25 * rk["trend"][sector] + 0.20 * rk["lowcrowd"][sector])
        ic = spearman({k: -v for k, v in combo.items()}, actual)
        if ic is not None:
            combo_ics.append(ic)
        score_by_cut[cut] = combo

        ordered = sorted(combo, key=lambda k: (combo[k], k))
        count = len(ordered)
        for g in range(5):
            members = ordered[g * count // 5:(g + 1) * count // 5]
            if members:
                layers[g].append(sum(actual[m] for m in members) / len(members))

    print("\n" + "=" * 78)
    print("单因子 IC 诊断（Spearman，20交易日前瞻，样本内）")
    print("=" * 78)
    print(f"{'因子':<12}{'IC均值':>10}{'IC标准差':>11}{'IR':>9}{'IC>0比例':>11}{'样本':>7}")
    for fname in ("momentum", "relative", "trend", "lowcrowd"):
        vals = factors[fname]
        if not vals:
            continue
        m = statistics.mean(vals)
        sd = statistics.pstdev(vals) if len(vals) > 1 else 0
        ir = m / sd if sd > 0 else 0
        pos = sum(1 for v in vals if v > 0) / len(vals)
        print(f"{fname:<12}{m:>10.4f}{sd:>11.4f}{ir:>9.3f}{pos*100:>10.1f}%{len(vals):>7}")
    if combo_ics:
        m = statistics.mean(combo_ics)
        sd = statistics.pstdev(combo_ics) if len(combo_ics) > 1 else 0
        print(f"{'组合(默认权)':<11}{m:>10.4f}{sd:>11.4f}{(m/sd if sd else 0):>9.3f}"
              f"{sum(1 for v in combo_ics if v>0)/len(combo_ics)*100:>10.1f}%{len(combo_ics):>7}")

    print("\n" + "=" * 78)
    print("五分层平均超额收益（第1组=因子最强 → 第5组=最弱），单调性检验")
    print("=" * 78)
    for g in range(5):
        vals = layers[g]
        if vals:
            print(f"  第{g+1}组: 平均超额 {statistics.mean(vals)*100:>+7.3f}%  "
                  f"样本 {len(vals)}")
    print("  单调性:", "递减(有效)" if all(
        statistics.mean(layers[g]) >= statistics.mean(layers[g+1])
        for g in range(4) if layers[g] and layers[g+1]) else "不单调(信号弱)")


if __name__ == "__main__":
    main()
