#!/usr/bin/env python3
"""申万二级行业拥挤度策略回测：对比「追高 / 追低 / 低拥挤+高动量」三种方向。

复刻 QWeSDK/example/sw_l2_congestion_pe_v1.py 的核心逻辑，直接用 stockdata
的 ClickHouse 真实数据回测，避免依赖 QWeSDK 的 TraderV2 运行环境：

  股票池   沪深300 当前成分（stock_index, index_code='000300'）
  信号     T 日申万二级拥挤度 score = (换手率分位 + 成交额拥挤分位)/2
  选行业   T 日按 score 排序取前 10 个二级行业（方向不同，排序方向不同）
  选股     每个入选行业在池内选 PE 最低的一只（PE = T 日 raw 收盘 / 当时可见 EPS）
  成交     T+1 日 raw 开盘价，先卖后买，100 股整数倍，每只固定预算 = 初始资金*10%
  成本     佣金 max(成交额*0.01%, 5元) + 印花税(卖出 0.1%) + 过户费 0.002%
           + 滑点(raw 价单边 0.01 元)
  估值     全程后复权口径，净值连续

三种方向（--mode）：
  high    现策略：选拥挤度「最高」的 10 个行业
  low     方向①：选拥挤度「最低」的 10 个行业（本次核心验证目标）
  low_mom 方向②：低拥挤度 + 高 60 日动量组合打分
  all     三个都跑（默认）

用法：
  cd /Users/nan/git/stockdata/backend
  ./venv/bin/python ../research/backtest_congestion_reversal.py --mode all

只读取数，不写库。回测输出净值明细 CSV 到 research/backtest_output/。
"""

from __future__ import annotations

import argparse
import math
from bisect import bisect_right
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd
from clickhouse_driver import Client

# ---- 回测参数（与策略保持一致） ----
CAPITAL = 10_000_000.0      # 初始资金
TOP_N = 10                  # 入选行业数
TARGET_W = 0.10             # 每只股票固定仓位预算
COMM_RATE = 0.0001          # 佣金费率
MIN_COMM = 5.0              # 最低佣金
STAMP_DUTY = 0.001          # 印花税（卖出）
TRANSFER = 0.00002          # 过户费
SLIP = 0.01                 # 滑点（元，raw 价基准）
LOT = 100                   # 一手
START = "2019-01-01"        # 回测起点（拥挤度与财务数据均从更早开始）
OUTPUT_DIR = Path(__file__).resolve().parent / "backtest_output"

CH_ARGS = dict(host="localhost", port=9000, user="default",
               password="123456", database="default", connect_timeout=10)


def ds(x) -> str:
    return x.strftime("%Y-%m-%d")


# ---------------------------------------------------------------- 数据加载
def load_data():
    c = Client(**CH_ARGS)
    print("[data] 连接 ClickHouse ...")

    hs = tuple(r[0] for r in c.execute(
        "SELECT DISTINCT code FROM stock_index "
        "WHERE index_code='000300' AND length(code)=6 ORDER BY code"))

    industry = dict(c.execute(
        "SELECT code, sw_second_level FROM sw_industry_stocks "
        "WHERE length(code)=6 AND sw_second_level!='' AND code IN %(hs)s", {"hs": hs}))

    cong_rows = c.execute(
        "SELECT date, IndustryName, "
        "(turnoverRateFQuantile + amountCongestionQuantile)/2 AS score "
        "FROM sw_congestion WHERE IndustryLevel='2' AND date>=%(s)s", {"s": START})

    # raw open / 后复权 open,close / 复权因子
    px_rows = c.execute(
        "SELECT code, date, open, close, hfq FROM stock_daily_hfq_v "
        "WHERE code IN %(hs)s AND date>=%(s)s ORDER BY code, date",
        {"hs": hs, "s": START})

    # 财务：可见 EPS（CM_BEPS = 基本每股收益），visible_date 控制 PIT
    fin_rows = c.execute(
        "SELECT code, visible_date, date, CM_BEPS FROM stock_fin "
        "WHERE length(code)=6 AND CM_BEPS>0 AND code IN %(hs)s", {"hs": hs})
    c.disconnect()

    # 拥挤度：date -> {industry: score}
    cong = defaultdict(dict)
    for d, name, score in cong_rows:
        if score is None or not math.isfinite(float(score)):
            continue
        cong[ds(d)][str(name)] = float(score)
    signal_dates = sorted(cong)

    # 行情面板
    px = pd.DataFrame(px_rows, columns=["code", "date", "open_fq", "close_fq", "hfq"])
    px["date"] = px["date"].map(ds)
    px["raw_open"] = px["open_fq"] / px["hfq"]
    px["raw_close"] = px["close_fq"] / px["hfq"]
    all_dates = sorted(px["date"].unique())
    codes = sorted(px["code"].unique())
    date_pos = {d: i for i, d in enumerate(all_dates)}
    code_pos = {code: j for j, code in enumerate(codes)}

    def pivot(col):
        m = px.pivot(index="date", columns="code", values=col).reindex(index=all_dates, columns=codes)
        return m

    close_arr = pivot("close_fq").values.astype(float)   # 后复权收盘（估值）
    openfq_arr = pivot("open_fq").values.astype(float)   # 后复权开盘（成交价基准）
    rawopen_arr = pivot("raw_open").values.astype(float) # raw 开盘（滑点基准）
    rawclose_arr = pivot("raw_close").values.astype(float) # raw 收盘（算 PE）

    # 行业 -> 池内成分股
    ind_groups = defaultdict(list)
    for code, ind in industry.items():
        if code in code_pos:
            ind_groups[ind].append(code)

    # EPS as-of：code -> (visible_dates[], eps[])，按 visible_date 排序
    eps_map = defaultdict(lambda: {"vd": [], "eps": []})
    for code, vd, rd, eps in fin_rows:
        if code not in code_pos:
            continue
        eps_map[code]["vd"].append(ds(vd))
        eps_map[code]["eps"].append(float(eps))
    for code in eps_map:
        order = sorted(range(len(eps_map[code]["vd"])),
                       key=lambda i: (eps_map[code]["vd"][i],))
        eps_map[code]["vd"] = [eps_map[code]["vd"][i] for i in order]
        eps_map[code]["eps"] = [eps_map[code]["eps"][i] for i in order]

    # 行业 60 日动量（后复权，等权成分股）
    close_df = pd.DataFrame(close_arr, index=all_dates, columns=codes)
    mom = {}
    for ind, members in ind_groups.items():
        cols = [s for s in members if s in code_pos]
        if len(cols) < 2:
            continue
        sub = close_df[cols]
        r60 = sub / sub.shift(60) - 1.0
        mom[ind] = r60.mean(axis=1).to_dict()

    print(f"[data] 池={len(codes)} 行业={len(ind_groups)} "
          f"信号日={len(signal_dates)}({signal_dates[0]}~{signal_dates[-1]}) "
          f"行情日={len(all_dates)}")

    return dict(
        cong=cong, signal_dates=signal_dates, all_dates=all_dates,
        date_pos=date_pos, code_pos=code_pos, codes=codes,
        close=close_arr, openfq=openfq_arr, rawopen=rawopen_arr,
        rawclose=rawclose_arr, ind_groups=ind_groups, eps_map=eps_map, mom=mom,
    )


def visible_eps(D, code, day):
    e = D["eps_map"].get(code)
    if not e or not e["vd"]:
        return None
    i = bisect_right(e["vd"], day) - 1
    return e["eps"][i] if i >= 0 else None


def cell(arr, D, day, code):
    i, j = D["date_pos"].get(day), D["code_pos"].get(code)
    if i is None or j is None:
        return float("nan")
    return arr[i, j]


# ---------------------------------------------------------------- 回测引擎
def run_backtest(mode: str, D, buffer: int = 0, rebalance_every: int = 1):
    """回测单次运行。

    buffer           换手缓冲带：已持有行业排名跌出前 TOP_N 但只要仍在
                     前 TOP_N+buffer 内就不卖出（降低换手）。
    rebalance_every  调仓间隔（交易日）：1=每日，5=每周，20=每月。非调仓日
                     只估值不换仓。
    """
    cong, dates = D["cong"], D["signal_dates"]
    cash = CAPITAL
    holdings = {}          # code -> {"ind": 行业, "shares": 股数}
    nav = {}               # date -> 净值
    trade_log = []         # (date, code, side, amount)
    held_inds = set()      # 当前实际持有的行业（由持仓推导，避免"买入失败仍记为已换"）
    turnover_notional = 0.0

    def pick_stock(ind, day):
        """行业内选当时可见 PE 最低的股票。"""
        best = None
        for code in D["ind_groups"].get(ind, ()):
            rc = cell(D["rawclose"], D, day, code)
            eps = visible_eps(D, code, day)
            if not (np.isfinite(rc) and rc > 0) or not eps or eps <= 0:
                continue
            pe = rc / eps
            if not math.isfinite(pe) or pe <= 0:
                continue
            if best is None or pe < best[1] or (pe == best[1] and code < best[0]):
                best = (code, pe)
        return best[0] if best else None

    def rank_industries(day):
        scores = cong.get(day, {})
        def key(ind):
            sc = scores[ind]
            if mode == "high":
                return -sc                       # 拥挤度越高越靠前
            if mode == "low":
                return sc                        # 拥挤度越低越靠前
            # low_mom：低拥挤 + 高动量
            mo = D["mom"].get(ind, {}).get(day) or 0.0
            return sc - mo * 100.0
        return sorted(scores, key=lambda ind: (key(ind), ind))  # 完整排名

    for idx in range(len(dates) - 1):
        day = dates[idx]
        exday = dates[idx + 1]                    # T+1 执行日

        # 估值（每天都记）
        nav[day] = cash + sum(pos["shares"] * cell(D["close"], D, day, c)
                              for c, pos in holdings.items())

        # 非调仓日：只估值不换仓
        if idx % rebalance_every != 0:
            continue

        ranking = rank_industries(day)
        if not ranking:
            continue
        target = set(ranking[:TOP_N])                          # 目标持仓行业
        keep_zone = set(ranking[:TOP_N + buffer])              # 缓冲带：持有且仍在带内则保留
        held_inds = {pos["ind"] for pos in holdings.values()}

        # 卖出：实际持有、但已跌出缓冲带的行业
        exited = [ind for ind in held_inds if ind not in keep_zone]
        # 买入：目标行业内、当前未持有的（持有且在缓冲带内但非目标的，不重复买）
        entered = [ind for ind in ranking[:TOP_N] if ind not in held_inds]

        # ---- 先卖：跌出榜单的行业持仓，按 T+1 raw open 卖出 ----
        for code, pos in list(holdings.items()):
            if pos["ind"] not in exited:
                continue
            raw = cell(D["rawopen"], D, exday, code)
            if not (np.isfinite(raw) and raw > 0):
                continue                          # 停牌则顺延
            exec_price = max(raw - SLIP, 0.01) * cell(
                D["openfq"], D, exday, code) / raw  # 后复权成交价（含滑点）
            amount = exec_price * pos["shares"]
            commission = max(amount * COMM_RATE, MIN_COMM)
            stamp = amount * STAMP_DUTY
            transfer = amount * TRANSFER
            cash += amount - commission - stamp - transfer
            turnover_notional += amount
            trade_log.append((exday, code, "SELL", round(amount, 2)))
            del holdings[code]

        # ---- 后买：新进入行业选 PE 最低一只，固定预算 ----
        budget = CAPITAL * TARGET_W
        for ind in entered:
            code = pick_stock(ind, day)
            if not code or code in holdings:
                continue
            raw = cell(D["rawopen"], D, exday, code)
            hfq = cell(D["openfq"], D, exday, code)
            if not (np.isfinite(raw) and raw > 0 and np.isfinite(hfq) and hfq > 0):
                continue
            exec_price = (raw + SLIP) / raw * hfq  # 后复权成交价（含滑点）
            cap = min(cash, budget)
            vol = int(cap / (exec_price * LOT)) * LOT
            while vol > 0:
                amount = exec_price * vol
                commission = max(amount * COMM_RATE, MIN_COMM)
                transfer = amount * TRANSFER
                if amount + commission + transfer <= cap:
                    break
                vol -= LOT
            if vol <= 0:
                continue
            amount = exec_price * vol
            commission = max(amount * COMM_RATE, MIN_COMM)
            transfer = amount * TRANSFER
            cash -= amount + commission + transfer
            turnover_notional += amount
            holdings[code] = {"ind": ind, "shares": vol}
            trade_log.append((exday, code, "BUY", round(amount, 2)))

    # 最后一天收盘估值
    lastday = dates[-1]
    nav[lastday] = cash + sum(pos["shares"] * cell(D["close"], D, lastday, c)
                              for c, pos in holdings.items())
    return dict(nav=nav, trades=trade_log, final_cash=cash,
                turnover=turnover_notional, holdings=holdings)


# ---------------------------------------------------------------- 绩效指标
def metrics(nav: dict, years: float):
    s = pd.Series(nav).sort_index()
    ret = s / CAPITAL - 1.0
    daily = s.pct_change().dropna()
    total = float(ret.iloc[-1])
    cagr = (s.iloc[-1] / CAPITAL) ** (1.0 / years) - 1.0 if years > 0 else 0.0
    vol = float(daily.std() * math.sqrt(252)) if len(daily) > 1 else 0.0
    sharpe = (float(daily.mean()) * 252 / vol) if vol > 0 else 0.0
    peak = s.cummax()
    mdd = float(((s - peak) / peak).min())
    calmar = cagr / abs(mdd) if mdd < 0 else float("nan")
    return dict(total=total, cagr=cagr, vol=vol, sharpe=sharpe, mdd=mdd, calmar=calmar)


def yearly_returns(nav: dict):
    s = pd.Series(nav).sort_index()
    s.index = pd.to_datetime(s.index)
    by_year = {}
    for y, g in s.groupby(s.index.year):
        by_year[y] = float(g.iloc[-1] / g.iloc[0] - 1.0)
    return by_year


# ---------------------------------------------------------------- main
# 场景 = (名称, mode, buffer, 调仓间隔交易日)
DEFAULT_SCENARIOS = [
    ("现策略(追高·日频)",        "high",    0,  1),
    ("方向①追低(裸反转·日频)",   "low",     0,  1),
    ("方向①追低+缓冲5",          "low",     5,  1),
    ("方向①追低+缓冲5+周频",     "low",     5,  5),
    ("方向②低拥挤高动量+缓冲5",  "low_mom", 5,  1),
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["high", "low", "low_mom", "all"], default="all",
                    help="all=跑全部对比场景；单个=只跑该方向的三种换手配置")
    ap.add_argument("--buffer", type=int, default=None, help="覆盖缓冲带大小")
    ap.add_argument("--every", type=int, default=None, help="覆盖调仓间隔(交易日)")
    args = ap.parse_args()

    D = load_data()
    dates = D["signal_dates"]
    years = (pd.Timestamp(dates[-1]) - pd.Timestamp(dates[0])).days / 365.25

    if args.mode == "all":
        scenarios = DEFAULT_SCENARIOS
    else:
        scenarios = [
            (f"{args.mode}(裸反转·日频)", args.mode, 0, 1),
            (f"{args.mode}+缓冲5", args.mode, 5, 1),
            (f"{args.mode}+缓冲5+周频", args.mode, 5, 5),
        ]
    if args.buffer is not None or args.every is not None:
        scenarios = [(scenarios[0][0], scenarios[0][1],
                      args.buffer if args.buffer is not None else scenarios[0][2],
                      args.every if args.every is not None else scenarios[0][3])]

    results = {}
    for label, mode, buf, every in scenarios:
        r = run_backtest(mode, D, buffer=buf, rebalance_every=every)
        results[label] = (r, metrics(r["nav"], years), mode, buf, every)

    labels = [s[0] for s in scenarios]
    print("\n" + "=" * 108)
    print(f"回测区间 {dates[0]} ~ {dates[-1]}（{years:.1f}年）  初始资金 {CAPITAL:,.0f}  "
          f"沪深300池  含佣金/印花税/过户费/滑点")
    print("=" * 108)
    print(f"{'场景':<26}{'总收益':>10}{'年化':>9}{'波动':>9}{'夏普':>8}{'最大回撤':>10}{'Calmar':>8}{'交易数':>8}")
    print("-" * 108)
    for label in labels:
        r, m, *_ = results[label]
        print(f"{label:<26}{m['total']*100:>9.1f}%{m['cagr']*100:>8.1f}%"
              f"{m['vol']*100:>8.1f}%{m['sharpe']:>8.2f}{m['mdd']*100:>9.1f}%"
              f"{m['calmar']:>8.2f}{len(r['trades']):>8}")
    print("=" * 108)

    # 年度收益
    yr_data = {label: yearly_returns(results[label][0]["nav"]) for label in labels}
    yrs = sorted(set().union(*[set(v) for v in yr_data.values()]))
    print(f"\n{'年份':<8}" + "".join(f"{label:>26}" for label in labels))
    print("-" * (8 + 26 * len(labels)))
    for y in yrs:
        print(f"{y:<8}" + "".join(f"{yr_data[label].get(y, 0)*100:>25.1f}%" for label in labels))

    # 输出净值 CSV
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True) if not OUTPUT_DIR.exists() else None
    nav_df = pd.DataFrame({label: pd.Series(results[label][0]["nav"]) for label in labels})
    nav_df.index.name = "date"
    out = OUTPUT_DIR / "nav_comparison.csv"
    nav_df.to_csv(out, encoding="utf-8-sig")
    print(f"\n净值明细已写入: {out}")

    base = results[labels[0]][1]
    print("\n相对现策略(追高·日频)的改善:")
    for label in labels[1:]:
        m = results[label][1]
        print(f"  {label:<26} 总收益 {((m['total']-base['total'])*100):+7.1f}pct  "
              f"年化 {((m['cagr']-base['cagr'])*100):+6.1f}pct  "
              f"交易数 {len(results[label][0]['trades'])}")


if __name__ == "__main__":
    main()
