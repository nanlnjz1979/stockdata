#!/usr/bin/env python3
"""方向⑦实验台（独立副本，不依赖 backtest_common）。

为什么是独立副本
----------------
backtest_common.py 在 2026-11-17 20:38~20:41 期间被另一个并发会话修改
（加入个股动量因子 GCP_TORGR/GCP_GRNPAPC/total_shares、stock_mom 矩阵、
mom_w/mom_period 选股权重）。若方向⑦实验继续依赖该文件，对方下一次保存就会
覆盖方向⑦的改动，实验结论无法复现。因此本文件是独立快照副本，
方向⑦/⑧ 的全部实验只跑这里。

相对原版的改动
--------------
1. load_data 支持股票池参数 index_code / index_codes（方向⑦主变量）。
2. 每日实际敞口 / 持仓只数 / 持仓市值诊断（exposure_series 等）。
3. sizing_mode="nav_weight"：按**当前净值**等权定权重 + 定期再平衡补仓，
   解决 legacy 模式"预算锚定初始资金 → 净值上涨后仓位被摊薄"的缺陷
   （实测 legacy 长期只有 36%~58% 敞口，2019 年仅 30.7%）。
4. 收盘价前向填充：停牌/数据缺口当天持仓收盘缺失会让 NAV 变成 NaN
   （实测 1909 个交易日里有 20 天 NaN，被收益序列静默丢掉，污染夏普与回撤）。
   ffill 不回填，上市前空值仍是 NaN，不引入前视。
5. 修掉切块时丢失的 trade_log.append（legacy 交易数曾对半）。

原始模块说明（来自 backtest_common.py 快照）
------------------------------------------
申万二级行业拥挤度策略回测公共模块。

四个方向脚本（d1_reversal / d2_dual_factor / d3_turnover / d4_walkforward）
共用本模块的数据加载、成交撮合与绩效计算，保证口径完全一致、结果可比。

口径（与 QWeSDK/example/sw_l2_congestion_pe_v1.py 对齐）：
  股票池   沪深300 当前成分（stock_index, index_code='000300'）
  信号     T 日申万二级拥挤度 score = (换手率分位 + 成交额拥挤分位)/2
  选行业   T 日按 score 排序取前 TOP_N 个二级行业（方向决定排序方向）
  选股     每个入选行业在池内选 PE 最低的一只（PE = T 日 raw 收盘 / 当时可见 EPS）
  成交     T+1 日 raw 开盘价，先卖后买，100 股整数倍，每只固定预算 = 初始资金*10%
  成本     佣金 max(成交额*0.01%, 5元) + 印花税(卖出 0.1%) + 过户费 0.002%
           + 滑点(raw 价单边 0.01 元)
  估值     全程后复权口径，净值连续

只读数据，不写库。所有财务字段按 visible_date 做 PIT 控制，避免未来函数。
"""

from __future__ import annotations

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
def load_data(index_code: str = "000300", index_codes=None) -> dict:
    """一次性从 ClickHouse 加载回测所需全部面板数据。

    index_code / index_codes  股票池来源指数，默认沪深300（保持既有脚本行为不变）。
    方向⑦：申万二级行业有 131 个，但沪深300 只覆盖其中 80 个，top-15 低拥挤行业
    平均有 5.89 个在池内无成分股 → 实际持仓只有 9.11 只、长期约 61% 仓位。
    扩大股票池是本轮实验的主要变量。
    """
    c = Client(**CH_ARGS)
    print("[data] 连接 ClickHouse ...")

    if index_codes:
        idx = tuple(index_codes)
        hs = tuple(r[0] for r in c.execute(
            "SELECT DISTINCT code FROM stock_index "
            "WHERE index_code IN %(idx)s AND length(code)=6 ORDER BY code",
            {"idx": idx}))
    else:
        hs = tuple(r[0] for r in c.execute(
            "SELECT DISTINCT code FROM stock_index "
            "WHERE index_code=%(i)s AND length(code)=6 ORDER BY code",
            {"i": index_code}))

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

    # 财务：按 visible_date 控制 PIT 可见性。EPS 用于算 PE，ROE 用于质量过滤。
    # 注意：同一 visible_date 可能对应多个报告期（如年报修订），必须把报告期 date
    # 一起取回并作为次级排序键，否则 ClickHouse 返回顺序不稳定会导致每次回测
    # 取到不同的 EPS、选股不同、收益漂移（实测同口径可从 -39% 漂到 -49%）。
    fin_rows = c.execute(
        "SELECT code, visible_date, date, CM_BEPS, CM_ROE, CM_NOCF, CM_GM, CM_NPM, "
        "GCP_TORGR, GCP_GRNPAPC, total_shares "
        "FROM stock_fin WHERE length(code)=6 AND CM_BEPS>0 AND code IN %(hs)s", {"hs": hs})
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
        return px.pivot(index="date", columns="code", values=col).reindex(
            index=all_dates, columns=codes)

    close_arr = pivot("close_fq").values.astype(float)     # 后复权收盘（估值）
    openfq_arr = pivot("open_fq").values.astype(float)     # 后复权开盘（成交价基准）
    rawopen_arr = pivot("raw_open").values.astype(float)   # raw 开盘（滑点基准）
    rawclose_arr = pivot("raw_close").values.astype(float)  # raw 收盘（算 PE）

    # 前向填充：停牌/数据缺口当天没有收盘价。持仓股票的收盘价缺失会让
    # 「持仓市值 = 股数 × 收盘」变成 NaN，把当天净值算崩（实测 1909 个交易日里有
    # 20 天 NAV=NaN，这些天会被收益序列静默丢掉，污染夏普与回撤）。
    # 停牌不改变持仓市值，用最近一个有效收盘价估值；ffill 不回填，
    # 上市前的空值仍是 NaN，因此不引入前视。
    close_arr = pd.DataFrame(close_arr).ffill().to_numpy()
    rawclose_arr = pd.DataFrame(rawclose_arr).ffill().to_numpy()

    # 行业 -> 池内成分股
    ind_groups = defaultdict(list)
    for code, ind in industry.items():
        if code in code_pos:
            ind_groups[ind].append(code)

    # 财务 as-of：code -> field -> (visible_dates[], report_dates[], values[])
    fin_fields = ("CM_BEPS", "CM_ROE", "CM_NOCF", "CM_GM", "CM_NPM",
                  "GCP_TORGR", "GCP_GRNPAPC", "total_shares")
    fin_map = defaultdict(lambda: {f: {"vd": [], "rd": [], "v": []} for f in fin_fields})
    for code, vd, rd, eps, roe, nocf, gm, npm, torgr, grnp, shares in fin_rows:
        if code not in code_pos:
            continue
        for field, val in (("CM_BEPS", eps), ("CM_ROE", roe), ("CM_NOCF", nocf),
                           ("CM_GM", gm), ("CM_NPM", npm), ("GCP_TORGR", torgr),
                           ("GCP_GRNPAPC", grnp), ("total_shares", shares)):
            fin_map[code][field]["vd"].append(ds(vd))
            fin_map[code][field]["rd"].append(ds(rd))
            fin_map[code][field]["v"].append(float(val) if val is not None else float("nan"))
    for code in fin_map:
        for field in fin_map[code]:
            e = fin_map[code][field]
            # 次级键用报告期：同一天可见的多份财报取最新报告期，保证结果可复现
            order = sorted(range(len(e["vd"])), key=lambda i: (e["vd"][i], e["rd"][i]))
            e["vd"] = [e["vd"][i] for i in order]
            e["rd"] = [e["rd"][i] for i in order]
            e["v"] = [e["v"][i] for i in order]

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

    # 市场趋势代理：池内等权后复权收盘均值 + 均线（用于趋势止损/动态仓位）
    mkt_close = np.nanmean(close_arr, axis=1)
    mkt_ma = {
        n: pd.Series(mkt_close).rolling(n, min_periods=n).mean().to_numpy()
        for n in (20, 60, 120, 250)
    }
    # 市场已实现波动率（20日日收益标准差年化，只用 T 日及之前数据，无前视）
    with np.errstate(all="ignore"):
        mkt_logret = np.diff(np.log(np.where(mkt_close > 0, mkt_close, np.nan)))
    mkt_vol = np.full(len(mkt_close), np.nan)
    mrv = pd.Series(mkt_logret).rolling(20, min_periods=15).std().to_numpy() * math.sqrt(252)
    mkt_vol[1:] = mrv
    # 市场距 250 日高点的回撤（用于回撤自适应仓位）
    mkt_dd = np.full(len(mkt_close), np.nan)
    roll_max = pd.Series(mkt_close).rolling(250, min_periods=120).max().to_numpy()
    with np.errstate(all="ignore"):
        mkt_dd = mkt_close / roll_max - 1.0

    # 个股均线（用于个股级趋势止损）
    stock_ma = {}
    for n in (10, 20, 60):
        arr = np.full(close_arr.shape, np.nan)
        for j in range(close_arr.shape[1]):
            series = pd.Series(close_arr[:, j])
            arr[:, j] = series.rolling(n, min_periods=n).mean().to_numpy()
        stock_ma[n] = arr

    # 个股已实现波动率（60日日收益标准差年化，只用 T 日及之前数据，无前视）
    # 用于波动率倒数仓位：低波动票多配、高波动票少配，等风险贡献降回撤。
    with np.errstate(all="ignore"):
        logret = np.diff(np.log(np.where(close_arr > 0, close_arr, np.nan)), axis=0)
    vol_arr = np.full(close_arr.shape, np.nan)
    vol_60 = pd.DataFrame(logret).rolling(60, min_periods=40).std().to_numpy() * math.sqrt(252)
    vol_arr[1:, :] = vol_60   # vol_arr[0] 无历史，保持 NaN

    # 个股动量矩阵（后复权，只用 T 日及之前价格，无前视）。
    # IC 诊断：行业内 20日动量 IC=+0.024(t3.8)、60日 +0.021(t2.9) 显著为正，
    # 120日与波动调整动量不显著，故只提供 20/60 两个周期。
    with np.errstate(all="ignore"):
        stock_mom = {
            n: close_arr / np.roll(close_arr, n, axis=0) - 1.0
            for n in (20, 60)
        }
        # 滚动窗口起始处 np.roll 会绕回未来值，置 NaN 避免前视
        for n, arr in stock_mom.items():
            arr[:n, :] = np.nan

    return dict(
        cong=cong, signal_dates=signal_dates, all_dates=all_dates,
        date_pos=date_pos, code_pos=code_pos, codes=codes,
        close=close_arr, openfq=openfq_arr, rawopen=rawopen_arr,
        rawclose=rawclose_arr, ind_groups=ind_groups, fin_map=fin_map, mom=mom,
        mkt_close=mkt_close, mkt_ma=mkt_ma, stock_ma=stock_ma, stock_vol=vol_arr,
        mkt_vol=mkt_vol, mkt_dd=mkt_dd, stock_mom=stock_mom,
    )


def visible_fin(D: dict, code: str, day: str, field: str):
    """取 code 在 day 当天可见的最新财务值（按 visible_date，避免未来函数）。"""
    e = D["fin_map"].get(code, {}).get(field)
    if not e or not e["vd"]:
        return None
    i = bisect_right(e["vd"], day) - 1
    return e["v"][i] if i >= 0 else None


def cell(arr, D: dict, day: str, code: str) -> float:
    i, j = D["date_pos"].get(day), D["code_pos"].get(code)
    if i is None or j is None:
        return float("nan")
    return arr[i, j]


# ---------------------------------------------------------------- 行业排序
def rank_industries(D: dict, day: str, mode: str, mom_weight: float = 100.0):
    """返回当日行业完整排名（最优在前）。

    mode:
      high    追高（现策略）：拥挤度越高越靠前
      low     追低（方向①）：拥挤度越低越靠前
      low_mom 低拥挤+高动量（方向②）：score - 动量*mom_weight，越小越靠前
    """
    scores = D["cong"].get(day, {})

    def key(ind):
        sc = scores[ind]
        if mode == "high":
            return -sc
        if mode == "low":
            return sc
        # low_mom：动量单独无效，但与拥挤度互补（截面 IC 由 -0.135 翻正到 +0.089）
        mo = D["mom"].get(ind, {}).get(day) or 0.0
        return sc - mo * mom_weight

    return sorted(scores, key=lambda ind: (key(ind), ind))


# ---------------------------------------------------------------- 回测引擎
def run_backtest(mode: str, D: dict, buffer: int = 0, rebalance_every: int = 1,
                 quality: bool = False, top_n: int = TOP_N,
                 mom_weight: float = 100.0, cong=None,
                 overheat_pct: float | None = None,
                 overheat_top: int | None = None,
                 heat_delta: float | None = None,
                 heat_delta_days: int = 5,
                 market_heat: float | None = None,
                 market_ma_exit: int | None = None,
                 stock_ma_exit: int | None = None,
                 stock_ma_cooldown: int = 4,
                 target_w: float | None = None,
                 ind_mom_exit: float | None = None,
                 vol_weight: float = 0.0,
                 vol_cap: float = 1.5,
                 quality_mode: str = "none",
                 quality_w: float = 1.0,
                 mom_w: float = 0.0,
                 mom_period: int = 20,
                 mom_w2: float = 0.0,
                 mom_period2: int = 60,
                 pos_mode: str = "none",
                 pos_floor: float = 0.3,
                 pos_trend_ma: int = 250,
                 pos_vol_target: float = 0.18,
                 pos_dd_full: float = -0.05,
                 pos_dd_floor: float = -0.25,
                 pos_delay: int = 1,
                 sizing_mode: str = "legacy",
                 exposure_target: float = 0.90,
                 equal_hold_buffer: bool = True) -> dict:
    """回测单次运行。

    buffer           换手缓冲带：已持有行业排名跌出前 top_n 但只要仍在
                     前 top_n+buffer 内就不卖出（降低换手）。
    rebalance_every  调仓间隔（交易日）：1=每日，5=每周，20=每月。
    quality          True 时行业内选股额外要求 ROE>0，避开低 PE 价值陷阱。
    cong             可选的信号覆盖字典：date -> {industry: score}。方向④构造
                     前视偏差对照时传入"未来某日"的拥挤度，其余逻辑不变。
    overheat_pct     过热绝对阈值：持有行业 T 日拥挤度 >= 该分位数时强制卖出，
                     即使它仍在缓冲带内。None 表示不启用。例：90 表示 score>=90。
    overheat_top     过热截面阈值：持有行业 T 日拥挤度排名位于全市场最热
                     top K 名时强制卖出，即使它仍在缓冲带内。None 表示不启用。
    heat_delta       相对过热阈值：持有行业拥挤度在 heat_delta_days 个交易日内
                     上升幅度 >= 该值时强制卖出。捕捉「由冷快速变热」的持仓。
    heat_delta_days  相对过热回看交易日数，默认 5。
    market_heat      市场级过热阈值：T 日全市场拥挤度中位数 >= 该值时清仓且
                     不开新仓（系统性风险保护）。None 表示不启用。
    market_ma_exit   市场趋势止损：池内等权指数跌破 N 日均线时清仓且不开新仓。
                     与 market_heat 是两种不同的「过热/转弱」判据，用于对照。
    stock_ma_exit    个股趋势止损：持仓个股跌破 N 日均线时卖出其所属行业，
                     且该行业在 stock_ma_cooldown 次调仓内不再买入（防反复打脸）。
    stock_ma_cooldown 个股止损后的行业冷静期（调仓次数），默认 4（约 1 个月）。
    target_w      单只股票预算占总资金比例，None 表示用模块常量 TARGET_W。
                  增加行业数时相应降低该值可控制总仓位、降低回撤。
    ind_mom_exit  行业价格过热止盈：持有行业 60 日动量 >= 该值时卖出，
                  与拥挤度过热是两种不同的「过热」判据。
    vol_weight    波动率倒数仓位强度：0=关闭（等预算），>0 时对低波动个股加大
                  预算、高波动减小，使单票风险贡献更均衡。1.0=完全按 1/vol 倾斜。
    vol_cap       单票预算相对基准预算的放大上限（下限为 1/vol_cap），防止极端集中。
    quality_mode  行业内选股口径：
                   none   纯 PE 最低（默认，v1-v3 口径）
                   roe    PE 最低但要求 ROE>0（等价旧 quality=True）
                   score  复合打分 = -PE分位 + quality_w*(ROE + 经营现金流正 + 毛利率)
                          在行业内选综合分最高者，避开"低PE价值陷阱"。
    quality_w     复合打分里质量项的相对权重。
    mom_w         行业内选股的个股动量权重（需 quality_mode='score'），0=关闭。
                  动量 = 后复权价 mom_period 日收益，行业内横截面 Z-score，
                  只用 T 日及之前价格无前视。用于提高上行捕获。
    mom_period    个股动量回看交易日数，20 或 60（IC 诊断仅这两个显著）。
    mom_w2/mom_period2 第二路动量（双周期组合用），同上口径。两路权重相加。
    pos_mode      动态仓位模式（本轮新增，解决"下跌趋势仍满仓"）：
                   none    满仓（默认，v1-v4 口径）
                   trend   趋势档位：市场在 pos_trend_ma 均线上满仓，跌破后按
                           偏离档位减到 0.85/0.6，深跌到 pos_floor 底仓（不清仓）
                   vol     波动率目标：仓位 = clip(pos_vol_target/市场已实现波动,
                           pos_floor, 1)，市场越动荡仓位越低
                   dd      市场回撤自适应：距 250 日高点回撤从 pos_dd_full 线性
                           降到 pos_dd_floor 时，仓位从满仓降到 pos_floor
    pos_floor     最低仓位底仓（默认 0.3，不清仓——之前清仓失败就是卖在底部）
    pos_trend_ma  trend 模式用的均线周期（默认 250）
    pos_vol_target  vol 模式目标年化波动（默认 0.18）
    pos_dd_full / pos_dd_floor  dd 模式回撤映射的两个端点
    pos_delay     仓位信号延迟交易日数（1=T日信号T日调仓，无前视）
    仓位系数同时作用于：新买入预算缩放 + 已有持仓按比例减仓。
    多个过热条件任一命中即卖出。
    sizing_mode   仓位模式（方向⑦）：
                   legacy   每只股票固定预算 = 初始资金 * target_w（v1-v5 口径）。
                            缺陷：预算锚定**初始资金**，净值上涨后老仓位被摊薄，
                            实测长期只有 36%~58% 敞口在运行。
                   nav_weight 按**当前净值**给目标组合定权重：每个持仓等权 =
                            净值 * exposure_target * scale / 持仓数，并在每次调仓
                            再平衡（超配减仓、不足补仓），敞口回到目标值。
    exposure_target nav_weight 模式的目标总敞口（0~1）。
    equal_hold_buffer nav_weight 模式下，缓冲带内但已跌出 top_n 的持仓是否也按
                    等权补仓。False 表示这类持仓保持原股数不动（只买新行业时
                    仍不摊薄它们）。
    """
    cong = D["cong"] if cong is None else cong
    dates = D["signal_dates"]
    cash = CAPITAL
    holdings = {}          # code -> {"ind": 行业, "shares": 股数}
    nav = {}               # date -> 净值
    trade_log = []         # (date, code, side, amount)
    turnover_notional = 0.0
    exposure_series = []        # 每日实际敞口（持仓市值/净值），诊断用
    positions_series = []       # 每日持仓只数
    stockval_series = []        # 每日持仓市值
    overheat_exits = 0          # 因过热而提前卖出的行业次数（不含正常跌出缓冲带）
    banned_inds = {}            # 个股止损后的行业冷静期：行业 -> 解禁时的 idx

    # ---- 动态仓位系数：返回 [pos_floor, 1.0] ----
    def target_scale(day):
        if pos_mode == "none":
            return 1.0
        p = D["date_pos"].get(day)
        if p is None or p < pos_delay:
            return 1.0
        sp = p - pos_delay                      # 信号取自 T-pos_delay，避免前视
        if pos_mode == "trend":
            ma_series = D["mkt_ma"].get(pos_trend_ma)
            if ma_series is None or sp >= len(ma_series):
                return 1.0
            ma = ma_series[sp]
            px = D["mkt_close"][sp]
            if not (np.isfinite(ma) and np.isfinite(px)):
                return 1.0
            if px >= ma:
                return 1.0
            dev = px / ma - 1.0                 # 跌破均线的偏离（负数）
            if dev >= -0.05:
                return 0.85
            if dev >= -0.12:
                return 0.60
            return pos_floor
        if pos_mode == "vol":
            v = D["mkt_vol"][sp]
            if not (np.isfinite(v) and v > 0):
                return 1.0
            return float(np.clip(pos_vol_target / v, pos_floor, 1.0))
        if pos_mode == "dd":
            d = D["mkt_dd"][sp]
            if not np.isfinite(d):
                return 1.0
            # d 从 pos_dd_full(浅) 到 pos_dd_floor(深) 线性映射 1 -> pos_floor
            if d >= pos_dd_full:
                return 1.0
            if d <= pos_dd_floor:
                return pos_floor
            frac = (d - pos_dd_full) / (pos_dd_floor - pos_dd_full)
            return float(1.0 + frac * (pos_floor - 1.0))
        return 1.0

    # 用覆盖后的信号做排序：临时替换 D["cong"] 的引用，函数返回前还原
    orig_cong = D["cong"]
    try:
        D["cong"] = cong

        def pick_stock(ind, day):
            """行业内选股：纯PE最低 / ROE过滤 / 复合质量打分（口径见 quality_mode）。"""
            members = D["ind_groups"].get(ind, ())
            if quality_mode == "none" and not quality:
                best = None
                for code in members:
                    rc = cell(D["rawclose"], D, day, code)
                    eps = visible_fin(D, code, day, "CM_BEPS")
                    if not (np.isfinite(rc) and rc > 0) or not eps or eps <= 0:
                        continue
                    pe = rc / eps
                    if not math.isfinite(pe) or pe <= 0:
                        continue
                    if best is None or pe < best[1] or (pe == best[1] and code < best[0]):
                        best = (code, pe)
                return best[0] if best else None

            # 需要质量数据：先收集行业内所有有效候选的 PE 与各质量因子
            cands = []
            for code in members:
                rc = cell(D["rawclose"], D, day, code)
                eps = visible_fin(D, code, day, "CM_BEPS")
                if not (np.isfinite(rc) and rc > 0) or not eps or eps <= 0:
                    continue
                pe = rc / eps
                if not math.isfinite(pe) or pe <= 0:
                    continue
                roe = visible_fin(D, code, day, "CM_ROE")
                if quality or quality_mode == "roe":
                    if roe is None or not np.isfinite(roe) or roe <= 0:
                        continue
                cands.append((code, pe, roe))

            if quality_mode in ("none", "roe"):  # 旧 ROE 过滤口径：仍按 PE 最低
                if not cands:
                    return None
                best = min(cands, key=lambda t: (t[1], t[0]))
                return best[0]

            # 复合打分：行业内对 PE/ROE/现金流/毛利率做横截面标准化(Z-score)后加权。
            # 只用行业内当天的候选做标准化，天然行业中性；所有字段 PIT 可见。
            if len(cands) < 2:
                return cands[0][0] if cands else None
            rows = []
            p = D["date_pos"][day]
            mom_arr = D["stock_mom"][mom_period] if mom_w > 0 else None
            mom_arr2 = D["stock_mom"][mom_period2] if mom_w2 > 0 else None
            for code, pe, roe in cands:
                nocf = visible_fin(D, code, day, "CM_NOCF")
                gm = visible_fin(D, code, day, "CM_GM")
                j = D["code_pos"][code]
                mval = float(mom_arr[p, j]) if mom_arr is not None else np.nan
                mval2 = float(mom_arr2[p, j]) if mom_arr2 is not None else np.nan
                rows.append({
                    "code": code,
                    "pe": pe,
                    "roe": roe if (roe is not None and np.isfinite(roe)) else np.nan,
                    "nocf": 1.0 if (nocf is not None and np.isfinite(nocf) and nocf > 0) else 0.0,
                    "gm": gm if (gm is not None and np.isfinite(gm)) else np.nan,
                    "mom": mval if np.isfinite(mval) else np.nan,
                    "mom2": mval2 if np.isfinite(mval2) else np.nan,
                })
            df = pd.DataFrame(rows)

            def zscore(s):
                sd = s.std(ddof=0)
                return (s - s.mean()) / sd if (sd is not None and sd > 0) else s * 0.0

            # PE 越低越好 → 取负；缺失质量值填行业中位（不加分不减分）
            df["z_pe"] = -zscore(df["pe"].rank(pct=True))
            for f in ("roe", "gm"):
                med = df[f].median()
                filled = df[f].fillna(med if np.isfinite(med) else 0.0)
                df["z_" + f] = zscore(filled)
            df["z_nocf"] = zscore(df["nocf"])
            df["score"] = df["z_pe"] + quality_w * (
                df["z_roe"] + df["z_nocf"] + df["z_gm"])
            if mom_w > 0:
                med_m = df["mom"].median()
                filled_m = df["mom"].fillna(med_m if np.isfinite(med_m) else 0.0)
                df["score"] = df["score"] + mom_w * zscore(filled_m)
            if mom_w2 > 0:
                med_m2 = df["mom2"].median()
                filled_m2 = df["mom2"].fillna(med_m2 if np.isfinite(med_m2) else 0.0)
                df["score"] = df["score"] + mom_w2 * zscore(filled_m2)
            winner = df.sort_values(["score", "code"], ascending=[False, True],
                                    kind="mergesort").iloc[0]
            return str(winner["code"])

        for idx in range(len(dates) - 1):
            day = dates[idx]
            exday = dates[idx + 1]                    # T+1 执行日

            # 估值（每天都记）
            stock_val = sum(pos["shares"] * cell(D["close"], D, day, c)
                            for c, pos in holdings.items())
            nav[day] = cash + stock_val
            # 实际敞口诊断：总仓位/净值。方向⑦用它证明"策略长期只有约 61% 仓位"。
            exposure_series.append(stock_val / nav[day] if nav[day] > 0 else 0.0)
            positions_series.append(len(holdings))
            stockval_series.append(stock_val)

            # 非调仓日：只估值不换仓
            if idx % rebalance_every != 0:
                continue

            ranking = rank_industries(D, day, mode, mom_weight)
            if not ranking:
                continue
            target = set(ranking[:top_n])
            keep_zone = set(ranking[:top_n + buffer])
            held_inds = {pos["ind"] for pos in holdings.values()}

            # 卖出：实际持有、但已跌出缓冲带的行业
            exited = [ind for ind in held_inds if ind not in keep_zone]

            # 过热强制卖出：拥挤度过高时不再享受缓冲带保护，先落袋为安。
            # overheat_pct  绝对阈值（score >= 阈值）
            # overheat_top  截面阈值（全市场最热 top K 名）
            hot_inds = set()
            day_scores = cong.get(day, {})
            if overheat_pct is not None:
                hot_inds |= {
                    ind for ind, sc in day_scores.items()
                    if math.isfinite(float(sc)) and float(sc) >= overheat_pct
                }
            if overheat_top:
                hot_inds |= set(sorted(
                    day_scores, key=lambda ind: (-float(day_scores[ind]), ind)
                )[:overheat_top])
            # 相对过热：拥挤度短时间内快速抬升（由冷变热），同样不享受缓冲带保护
            if heat_delta is not None and idx >= heat_delta_days:
                prev_scores = cong.get(dates[idx - heat_delta_days], {})
                for ind in held_inds:
                    cur, old = day_scores.get(ind), prev_scores.get(ind)
                    if cur is None or old is None:
                        continue
                    if float(cur) - float(old) >= heat_delta:
                        hot_inds.add(ind)
            # 价格过热止盈：行业 60 日涨幅过高时先卖出（与拥挤度过热对照）
            if ind_mom_exit is not None:
                for ind in held_inds:
                    mom_val = D["mom"].get(ind, {}).get(day)
                    if mom_val is not None and np.isfinite(mom_val) and mom_val >= ind_mom_exit:
                        hot_inds.add(ind)

            # 市场级过热：全市场拥挤度中位数过高，清仓且暂停开新仓
            market_hot = False
            if market_heat is not None:
                valid_scores = [
                    float(v) for v in day_scores.values()
                    if v is not None and math.isfinite(float(v))
                ]
                if valid_scores and float(np.median(valid_scores)) >= market_heat:
                    market_hot = True
                    hot_inds |= held_inds
            # 市场趋势止损：等权指数跌破 N 日均线，同样清仓且暂停开新仓
            if market_ma_exit is not None:
                mpos = D["date_pos"].get(day)
                ma_series = D["mkt_ma"].get(market_ma_exit)
                if mpos is not None and ma_series is not None and mpos < len(ma_series):
                    ma_val = ma_series[mpos]
                    if (ma_val is not None and np.isfinite(ma_val)
                            and D["mkt_close"][mpos] < ma_val):
                        market_hot = True
                        hot_inds |= held_inds

            forced = [ind for ind in held_inds if ind in hot_inds]
            exited = list(dict.fromkeys(exited + forced))
            overheat_exits += len([ind for ind in forced if ind in keep_zone])

            # ---- 动态仓位：目标股票市值 = NAV * scale；超出则按比例减仓 ----
            # scale 回升时不主动加仓，靠正常换手自然恢复，避免在反弹初期追高。
            scale = target_scale(day)
            reduce_ratio = 1.0
            if pos_mode != "none" and holdings and scale < 1.0:
                nav_today = nav[day]
                stock_val = sum(pos["shares"] * cell(D["close"], D, day, c)
                                for c, pos in holdings.items())
                target_val = nav_today * scale
                if stock_val > 0 and target_val < stock_val:
                    reduce_ratio = max(0.0, target_val / stock_val)

            # 买入：目标行业内、当前未持有的（持有且在缓冲带内但非目标的，不重复买）
            # 过热行业即便仍在目标内也不买回，避免同一天卖出又买回；
            # 市场级过热时完全空仓，等热度回落后才重新建仓。
            entered = [] if market_hot else [
                ind for ind in ranking[:top_n]
                if ind not in held_inds and ind not in hot_inds
                and idx >= banned_inds.get(ind, -1)
            ]

            # 个股趋势止损：持仓个股跌破均线时卖出，并冻结其所属行业若干次调仓
            stop_codes = set()
            if stock_ma_exit is not None:
                ma_arr = D["stock_ma"].get(stock_ma_exit)
                mpos = D["date_pos"].get(day)
                if ma_arr is not None and mpos is not None:
                    for code, pos in holdings.items():
                        j = D["code_pos"].get(code)
                        if j is None:
                            continue
                        ma_val, px = ma_arr[mpos, j], D["close"][mpos, j]
                        if (np.isfinite(ma_val) and np.isfinite(px)
                                and px < ma_val):
                            stop_codes.add(code)
                            banned_inds[pos["ind"]] = idx + stock_ma_cooldown
                            overheat_exits += 1

            if sizing_mode == "legacy":
                # ---- 先卖：按 T+1 raw open 成交，滑点只影响 raw 基准 ----
                for code, pos in list(holdings.items()):
                    full_exit = pos["ind"] in exited or code in stop_codes
                    is_reduce = (not full_exit) and reduce_ratio < 1.0
                    if not full_exit and not is_reduce:
                        continue
                    raw = cell(D["rawopen"], D, exday, code)
                    if not (np.isfinite(raw) and raw > 0):
                        continue                          # 停牌则顺延
                    exec_price = max(raw - SLIP, 0.01) * cell(
                        D["openfq"], D, exday, code) / raw  # 后复权成交价（含滑点）
                    if full_exit:
                        shares = pos["shares"]
                    else:
                        # 部分减仓：按比例减到100股整数倍，至少留100股（不完全清）
                        target_shares = int(pos["shares"] * reduce_ratio // LOT) * LOT
                        shares = pos["shares"] - min(target_shares, pos["shares"])
                        if shares < LOT:
                            continue
                    amount = exec_price * shares
                    commission = max(amount * COMM_RATE, MIN_COMM)
                    stamp = amount * STAMP_DUTY
                    transfer = amount * TRANSFER
                    cash += amount - commission - stamp - transfer
                    turnover_notional += amount
                    trade_log.append((exday, code, "SELL", round(amount, 2)))
                    if full_exit or shares >= pos["shares"]:
                        del holdings[code]
                    else:
                        pos["shares"] -= shares

                # ---- 后买：新进入行业选 PE 最低一只（预算按仓位系数缩放）----
                base_budget = CAPITAL * (TARGET_W if target_w is None else target_w) * scale
                # 风险预算（vol_weight>0）：先收集候选股波动率，算基准；低波动多配、
                # 高波动少配，预算 = 基准 * (基准vol/个股vol)^vol_weight，clamp 到上下限。
                vol_map = {}
                median_vol = None
                if vol_weight > 0 and entered:
                    mpos = D["date_pos"].get(day)
                    for ind in entered:
                        c = pick_stock(ind, day)
                        if not c:
                            continue
                        j = D["code_pos"].get(c)
                        v = D["stock_vol"][mpos, j] if (mpos is not None and j is not None) else np.nan
                        if np.isfinite(v) and v > 0:
                            vol_map[c] = float(v)
                    vols = list(vol_map.values())
                    if vols:
                        median_vol = float(np.median(vols))

                for ind in entered:
                    code = pick_stock(ind, day)
                    if not code or code in holdings:
                        continue
                    raw = cell(D["rawopen"], D, exday, code)
                    hfq = cell(D["openfq"], D, exday, code)
                    if not (np.isfinite(raw) and raw > 0 and np.isfinite(hfq) and hfq > 0):
                        continue
                    exec_price = (raw + SLIP) / raw * hfq
                    budget = base_budget
                    if median_vol is not None and code in vol_map:
                        ratio = (median_vol / vol_map[code]) ** vol_weight
                        budget = base_budget * min(max(ratio, 1.0 / vol_cap), vol_cap)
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

            else:
                # ---- nav_weight：按当前净值等权定权重 + 定期再平衡 ----
                # 目标组合 = 持有且仍在缓冲带内(未过热、未被个股止损)的持仓
                #          + 本轮新进入 top_n 的行业
                plan = {}
                for c, pos in holdings.items():
                    if (pos["ind"] in keep_zone and pos["ind"] not in hot_inds
                            and c not in stop_codes):
                        plan[c] = pos["ind"]
                for ind in entered:
                    c = pick_stock(ind, day)
                    if c and c not in plan and c not in holdings:
                        plan[c] = ind
                n_plan = len(plan)
                target_val = (nav[day] * exposure_target * scale / n_plan) if n_plan else 0.0
                if not np.isfinite(target_val):
                    pass
                desired = {}
                for c in plan:
                    px = cell(D["close"], D, day, c)
                    if not (np.isfinite(px) and px > 0):
                        continue
                    in_top = plan[c] in set(ranking[:top_n])
                    if not in_top and not equal_hold_buffer:
                        # 缓冲带留存的老持仓保持原股数，不参与等权再分配
                        desired[c] = holdings[c]["shares"] if c in holdings else 0
                    else:
                        desired[c] = int(target_val / (px * LOT)) * LOT

                # 先卖：超配部分与清仓都按 T+1 raw open 成交
                for c, pos in list(holdings.items()):
                    want = desired.get(c, 0)
                    cur = pos["shares"]
                    if want >= cur:
                        continue
                    raw = cell(D["rawopen"], D, exday, c)
                    if not (np.isfinite(raw) and raw > 0):
                        continue                      # 停牌则顺延
                    exec_price = max(raw - SLIP, 0.01) * cell(
                        D["openfq"], D, exday, c) / raw
                    shares = cur - want
                    if want > 0 and shares < LOT:
                        shares = min(cur, LOT)          # 至少留一手，避免碎股
                    if shares <= 0:
                        continue
                    amount = exec_price * shares
                    commission = max(amount * COMM_RATE, MIN_COMM)
                    stamp = amount * STAMP_DUTY
                    transfer = amount * TRANSFER
                    cash += amount - commission - stamp - transfer
                    turnover_notional += amount
                    trade_log.append((exday, c, "SELL", round(amount, 2)))
                    if shares >= cur:
                        del holdings[c]
                    else:
                        pos["shares"] -= shares

                # 后买：不足部分补仓 + 新建（预算受现金上限约束）
                for c in sorted(desired):
                    want = desired[c]
                    cur = holdings.get(c, {}).get("shares", 0)
                    if want <= cur:
                        continue
                    raw = cell(D["rawopen"], D, exday, c)
                    hfq = cell(D["openfq"], D, exday, c)
                    if not (np.isfinite(raw) and raw > 0 and np.isfinite(hfq) and hfq > 0):
                        continue
                    exec_price = (raw + SLIP) / raw * hfq
                    cap = min(cash, (want - cur) * exec_price)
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
                    trade_log.append((exday, c, "BUY", round(amount, 2)))
                    if c in holdings:
                        holdings[c]["shares"] += vol
                    else:
                        holdings[c] = {"ind": plan[c], "shares": vol}

        # 最后一天收盘估值
        lastday = dates[-1]
        nav[lastday] = cash + sum(pos["shares"] * cell(D["close"], D, lastday, c)
                                  for c, pos in holdings.items())
    finally:
        D["cong"] = orig_cong

    return dict(nav=nav, trades=trade_log, final_cash=cash,
                turnover=turnover_notional, holdings=holdings,
                overheat_exits=overheat_exits,
                exposure_avg=float(np.mean(exposure_series)) if exposure_series else 0.0,
                exposure_max=float(np.max(exposure_series)) if exposure_series else 0.0,
                exposure_series=exposure_series,
                positions_series=positions_series,
                stockval_series=stockval_series,
                signal_dates=dates)


# ---------------------------------------------------------------- 绩效指标
def metrics(nav: dict, years: float) -> dict:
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


def yearly_returns(nav: dict) -> dict:
    s = pd.Series(nav).sort_index()
    s.index = pd.to_datetime(s.index)
    return {int(y): float(g.iloc[-1] / g.iloc[0] - 1.0) for y, g in s.groupby(s.index.year)}


def years_of(D: dict) -> float:
    dates = D["signal_dates"]
    return (pd.Timestamp(dates[-1]) - pd.Timestamp(dates[0])).days / 365.25


def print_table(rows: list, title: str = ""):
    """rows: [(label, result, metrics)]，统一打印绩效对比表。"""
    print("\n" + "=" * 112)
    if title:
        print(title)
    print(f"{'场景':<30}{'总收益':>10}{'年化':>9}{'波动':>9}{'夏普':>8}"
          f"{'最大回撤':>10}{'Calmar':>8}{'交易数':>8}{'换手(千万)':>12}")
    print("-" * 112)
    for label, r, m in rows:
        print(f"{label:<30}{m['total']*100:>9.1f}%{m['cagr']*100:>8.1f}%"
              f"{m['vol']*100:>8.1f}%{m['sharpe']:>8.2f}{m['mdd']*100:>9.1f}%"
              f"{m['calmar']:>8.2f}{len(r['trades']):>8}{r.get('turnover', 0)/1e7:>12.1f}")
    print("=" * 112)


def save_nav(results: dict, filename: str) -> Path:
    """保存净值明细 CSV（utf-8-sig，Excel 可直接打开）。"""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    nav_df = pd.DataFrame({k: pd.Series(v["nav"]) for k, v in results.items()})
    nav_df.index.name = "date"
    out = OUTPUT_DIR / filename
    nav_df.to_csv(out, encoding="utf-8-sig")
    print(f"\n净值明细已写入: {out}")
    return out
