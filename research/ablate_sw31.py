#!/usr/bin/env python3
"""离线复刻「申万31行业轮动-多因子v6ctl」并做消融实验，回答「收益来自哪里、能否优化」。

复刻 QWeSDK/example/sw_industry_rotation_multifactor_v7.py 的全部交易逻辑
（合成指数、四因子打分、缓冲区、相对止损、冷却、大盘择时迟滞、EMA 平滑），
然后逐项消融，量化每个组件的贡献。

这不是重写策略，而是「可复现的实验台」：与策略源码对齐后，
消融结果才说明得了问题在哪。

用法：
  python3 ablate_sw31.py --host 127.0.0.1 --password 123456
"""

from __future__ import annotations

import argparse
import math
import statistics
from bisect import bisect_left, bisect_right
from collections import defaultdict
from datetime import date as _date

from clickhouse_driver import Client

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

START = _date(2021, 6, 1)
BACKTEST_START = _date(2022, 1, 4)
END = _date(2026, 11, 16)
COST_RATE = 0.0015          # 单边成本（佣金+印花税+过户费+滑点）近似
CAPITAL = 10_000_000.0


# --------------------------------------------------------------- 数据与指数
def load_panel(client, symbols):
    syms = list(symbols)
    ph = ",".join(f"%(c{i})s" for i in range(len(syms)))
    params = {f"c{i}": s for i, s in enumerate(syms)}
    rows = client.execute(
        f"SELECT code, date, close, amount FROM stock_daily_hfq_v "
        f"WHERE code IN ({ph}) AND date >= %(start)s ORDER BY code, date",
        {**params, "start": START})
    closes = defaultdict(dict)
    amounts = defaultdict(dict)
    all_dates = set()
    for code, day, close, amount in rows:
        if close is None or close <= 0:
            continue
        d = day.date() if hasattr(day, "date") else day
        closes[code][d] = float(close)
        if amount is not None and amount > 0:
            amounts[code][d] = float(amount)
        all_dates.add(d)
    return closes, amounts, sorted(all_dates)


def build_indices(closes, amounts, dates):
    sector_index = {s: [] for s in SECTOR_POOLS}
    sector_amount = {s: [] for s in SECTOR_POOLS}
    market_index, market_amount = [], []
    last_close = {}
    for day in dates:
        returns, day_amount = {}, {}
        for sector, members in SECTOR_POOLS.items():
            rets, amt, has_amt = [], 0.0, False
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
            c = series.get(day)
            if c is not None:
                last_close[member] = c
        for sector in SECTOR_POOLS:
            s = sector_index[sector]
            base = s[-1] if s else 1.0
            s.append(base * (1.0 + returns.get(sector, 0.0)))
        base = market_index[-1] if market_index else 1.0
        market_index.append(base * (1.0 + (sum(returns.values()) / len(returns) if returns else 0.0)))
        valid = [v for v in day_amount.values() if v is not None]
        market_amount.append(sum(valid) if valid else None)
    return sector_index, sector_amount, market_index, market_amount


# ------------------------------------------------------------------- 因子
def mean_of_last(values, window):
    picked = []
    for v in reversed(values):
        if v is None:
            continue
        picked.append(v)
        if len(picked) >= window:
            break
    return sum(picked) / len(picked) if len(picked) >= window else None


def momentum(series, lookback):
    if len(series) <= lookback:
        return None
    base = series[-lookback - 1]
    if base is None or base <= 0:
        return None
    return series[-1] / base - 1.0


def rank(values):
    """策略口径：数值越大名次越小；并列同名次（1 + 严格更大个数）。"""
    ordered = sorted(values.items(), key=lambda item: (-item[1], item[0]))
    return {k: 1 + sum(1 for _k, o in ordered if o > v) for k, v in values.items()}


def crowding_pct(sector_amount, market_amount, sector, cut, window):
    """策略口径：当前成交额占比在 cut 前 window 日序列中的分位（0~1）。"""
    shares = []
    start = max(0, cut - window)
    for i in range(start, cut):
        total = market_amount[i]
        amount = sector_amount[sector][i]
        if total and total > 0 and amount is not None and amount > 0:
            shares.append(amount / total)
    if len(shares) < max(10, window // 4):
        return None
    current = shares[-1]
    return sum(1 for v in shares if v <= current) / len(shares)


def score_sectors(sector_index, sector_amount, market_index, market_amount,
                  cut, p):
    market_mom = momentum(market_index[:cut], p["lookback"])
    if market_mom is None:
        return []
    raw = {}
    for sector in SECTOR_POOLS:
        series = sector_index[sector][:cut]
        mom = momentum(series, p["lookback"])
        if mom is None:
            continue
        ma = mean_of_last(series, p["trendWindow"])
        if ma is None or ma <= 0:
            continue
        crowd = crowding_pct(sector_amount, market_amount, sector, cut, p["crowdWindow"])
        if crowd is None:
            continue
        raw[sector] = {"momentum": mom, "relative": mom - market_mom,
                       "trend": series[-1] / ma - 1.0, "lowcrowd": -crowd}
    if not raw:
        return []
    rk = {f: rank({k: v[f] for k, v in raw.items()})
          for f in ("momentum", "relative", "trend", "lowcrowd")}
    out = []
    for sector in raw:
        score = (p["wMomentum"] * rk["momentum"][sector]
                 + p["wRelative"] * rk["relative"][sector]
                 + p["wTrend"] * rk["trend"][sector]
                 + p["wLowCrowd"] * rk["lowcrowd"][sector])
        out.append({"sector": sector, "score": score,
                    "relative_strength": raw[sector]["relative"]})
    out.sort(key=lambda x: (x["score"], x["sector"]))
    return out


def smooth(scored, state, window):
    if window <= 1:
        return scored
    alpha = 2.0 / (window + 1.0)
    current = {i["sector"]: i["score"] for i in scored}
    for s, v in current.items():
        state[s] = alpha * v + (1 - alpha) * state[s] if s in state else v
    for s in list(state):
        if s not in current:
            del state[s]
    out = []
    for item in scored:
        c = dict(item)
        c["score"] = state[item["sector"]]
        out.append(c)
    out.sort(key=lambda x: (x["score"], x["sector"]))
    return out


def market_broken(market_index, cut, window, band, prev):
    series = market_index[:cut]
    if len(series) < window:
        return None
    ma = sum(series[-window:]) / window
    last = series[-1]
    if prev is None:
        return last < ma
    if prev:
        return not (last > ma * (1.0 + band))
    return last < ma * (1.0 - band)


def excess_drawdown(sector_index, market_index, sector, cut, entry_cut):
    series = sector_index[sector][entry_cut:cut]
    mseries = market_index[entry_cut:cut]
    n = min(len(series), len(mseries))
    if n < 1 or series[0] <= 0 or mseries[0] <= 0:
        return None
    rel = []
    for i in range(n):
        if mseries[i] <= 0:
            return None
        rel.append((series[i] / series[0]) / (mseries[i] / mseries[0]))
    peak = max([1.0] + rel)
    if rel[-1] <= 0 or peak <= 0:
        return None
    return rel[-1] / peak - 1.0


def decide(scored, held, sector_index, market_index, cut, p, broken, blocked):
    if broken:
        return [], {}, []
    rank_of = {i["sector"]: pos + 1 for pos, i in enumerate(scored)}
    kept, stopped = {}, []
    min_hold = p["minHoldDays"]
    for sector, entry in held.items():
        held_days = cut - entry["cut"]
        prot = min_hold > 0 and held_days < min_hold
        dd = excess_drawdown(sector_index, market_index, sector, cut, entry["cut"])
        if (not prot) and dd is not None and dd <= -p["stopLoss"]:
            stopped.append(sector)
            continue
        kept[sector] = entry
    survivors = {}
    for sector, entry in kept.items():
        r = rank_of.get(sector)
        held_days = cut - entry["cut"]
        prot = min_hold > 0 and held_days < min_hold
        if prot or (r is not None and r <= p["bufferOut"]):
            survivors[sector] = entry
    selected = list(survivors)
    for item in scored:
        if len(selected) >= p["topN"]:
            break
        s = item["sector"]
        if s in selected or item["relative_strength"] <= 0:
            continue
        if s in blocked or rank_of[s] > p["bufferIn"]:
            continue
        selected.append(s)
    if len(selected) < p["topN"]:
        for item in scored:
            if len(selected) >= p["topN"]:
                break
            s = item["sector"]
            if s in selected or item["relative_strength"] <= 0:
                continue
            if s in blocked or rank_of[s] > p["topN"]:
                continue
            selected.append(s)
    selected.sort(key=lambda s: rank_of.get(s, 999))
    final = {}
    for s in selected:
        if s in survivors:
            final[s] = survivors[s]
        else:
            ser = sector_index[s][:cut]
            final[s] = {"cut": cut, "level": ser[-1] if ser else 1.0}
    return selected, final, stopped


# ------------------------------------------------------------------- 回测
def run_backtest(sector_index, sector_amount, market_index, market_amount,
                  dates, p, use_timing=True, use_factors=True):
    """按周频调仓模拟持仓，返回净值序列与统计。"""
    idx = {d: i for i, d in enumerate(dates)}
    bt_dates = [d for d in dates if d >= BACKTEST_START]
    rebalance_dates = [d for d in bt_dates if d.weekday() == 4]
    if not rebalance_dates:
        rebalance_dates = bt_dates[:1]
    elif bt_dates and bt_dates[0] != rebalance_dates[0]:
        rebalance_dates.insert(0, bt_dates[0])

    held, cooldown_left, score_state = {}, {}, {}
    prev_broken = None
    plan = {}
    for day in rebalance_dates:
        cut = idx[day]
        if use_factors:
            scored = score_sectors(sector_index, sector_amount, market_index,
                                   market_amount, cut, p)
            if scored:
                scored = smooth(scored, score_state, p["scoreSmooth"])
        else:
            # 消融因子：纯动量排名
            mom = {}
            for sector in SECTOR_POOLS:
                m = momentum(sector_index[sector][:cut], p["lookback"])
                if m is not None:
                    mom[sector] = m
            scored = [{"sector": s, "score": r, "relative_strength": mom[s]}
                      for s, r in rank(mom).items()]
            scored.sort(key=lambda x: (x["score"], x["sector"]))
        if not scored:
            plan[day] = []
            continue
        broken = None
        if use_timing:
            broken = market_broken(market_index, cut, p["maWindow"],
                                   p["marketBand"], prev_broken)
            if broken is None:
                plan[day] = []
                continue
            prev_broken = broken
        blocked = set(cooldown_left)
        selected, held, stopped = decide(scored, held, sector_index, market_index,
                                         cut, p, bool(broken), blocked)
        for s in list(cooldown_left):
            cooldown_left[s] -= 1
            if cooldown_left[s] <= 0:
                del cooldown_left[s]
        for s in stopped:
            if p["stopCooldown"] > 0:
                cooldown_left[s] = p["stopCooldown"]
        plan[day] = selected

    # 逐日盯市：持仓行业等权，行业内代表股等权
    nav = []
    value = CAPITAL
    prev_sector_ret = {}
    pos_sectors = []
    plan_by_date = plan
    for day in dates:
        if day < BACKTEST_START:
            continue
        # 到期调仓日：换仓
        if day in plan_by_date:
            target = plan_by_date[day]
            turnover = 0.0
            for _sec in set(pos_sectors) - set(target):
                turnover += 1.0 / max(len(pos_sectors), 1)
            for _sec in set(target) - set(pos_sectors):
                turnover += 1.0 / max(len(target), 1)
            value *= (1.0 - turnover * COST_RATE)
            pos_sectors = list(target)
        # 当日收益（等权行业组合）
        if pos_sectors:
            rets = []
            for s in pos_sectors:
                ser = sector_index[s]
                i = idx[day]
                if i > 0 and ser[i-1] > 0:
                    rets.append(ser[i] / ser[i-1] - 1.0)
            if rets:
                value *= (1.0 + sum(rets) / len(rets))
        nav.append((day, value / CAPITAL, len(pos_sectors)))
    return nav


def stats(nav):
    if not nav:
        return {}
    rets = []
    for i in range(1, len(nav)):
        rets.append(nav[i][1] / nav[i - 1][1] - 1.0)
    total = nav[-1][1] - 1.0
    years = len(nav) / 252.0
    cagr = (nav[-1][1] ** (1 / years) - 1.0) if years > 0 and nav[-1][1] > 0 else 0
    vol = statistics.pstdev(rets) * math.sqrt(252) if len(rets) > 1 else 0
    sharpe = (cagr / vol) if vol > 0 else 0
    peak, mdd = nav[0][1], 0.0
    for _, v, _ in nav:
        peak = max(peak, v)
        mdd = min(mdd, v / peak - 1.0)
    avg_pos = sum(n for _, _, n in nav) / len(nav)
    return {"total": total, "cagr": cagr, "vol": vol, "sharpe": sharpe,
            "mdd": mdd, "avg_pos": avg_pos,
            "flat_ratio": sum(1 for _, _, n in nav if n == 0) / len(nav)}


DEFAULT = dict(lookback=60, trendWindow=60, crowdWindow=120, topN=4,
               bufferIn=3, bufferOut=8, maWindow=120, stopLoss=0.08,
               minHoldDays=10, marketBand=0.02, stopCooldown=2, scoreSmooth=1,
               wMomentum=0.30, wRelative=0.25, wTrend=0.25, wLowCrowd=0.20)


def main():
    ap = argparse.ArgumentParser(description="申万31行业多因子 v6ctl 消融实验")
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--user", default="default")
    ap.add_argument("--password", default="123456")
    args = ap.parse_args()

    client = Client(host=args.host, port=args.port, user=args.user,
                    password=args.password, database="default", connect_timeout=10)
    syms = {m for v in SECTOR_POOLS.values() for m in v}
    print("[ablate] 拉取面板 ...")
    closes, amounts, dates = load_panel(client, syms)
    client.disconnect()
    si, sa, mi, ma = build_indices(closes, amounts, dates)
    print(f"[ablate] 交易日 {len(dates)}: {dates[0]} ~ {dates[-1]}")

    experiments = [
        ("基线(v6ctl 全量)", {}),
        ("关大盘择时", {"use_timing": False}),
        ("关止损", {"stopLoss": 0.99}),
        ("关缓冲区(bufferOut=31)", {"bufferOut": 31}),
        ("只留动量因子", {"use_factors": False}),
        ("无因子只等权持4行业", {"use_factors": False, "use_timing": False}),
    ]

    print("\n" + "=" * 104)
    print(f"{'场景':<26}{'总收益':>10}{'年化':>9}{'波动':>9}{'夏普':>8}"
          f"{'回撤':>9}{'平均持仓行业':>13}{'空仓占比':>10}")
    print("=" * 104)
    for label, override in experiments:
        p = dict(DEFAULT)
        kwargs = {}
        for k, v in override.items():
            if k in p:
                p[k] = v
            else:
                kwargs[k] = v
        nav = run_backtest(si, sa, mi, ma, dates, p, **kwargs)
        s = stats(nav)
        print(f"{label:<26}{s['total']*100:>9.1f}%{s['cagr']*100:>8.1f}%"
              f"{s['vol']*100:>8.1f}%{s['sharpe']:>8.2f}{s['mdd']*100:>8.1f}%"
              f"{s['avg_pos']:>13.2f}{s['flat_ratio']*100:>9.1f}%")


if __name__ == "__main__":
    main()
