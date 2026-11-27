#!/usr/bin/env python3
"""量化「全样本分位（旧口径）」相对「as-of 分位（当前口径）」的前视偏差代价。

背景：生产表 ``sw_congestion`` 里的 ``turnoverRateFQuantile`` /
``amountCongestionQuantile`` 已经是被 as-of 口径重算过的结果，所以直接拿表里
的值和现场重算的 as-of 值对比，两者本来就是同一个东西，测不出任何差异。

旧口径是「把整段历史（2010 起）排序后回头给每一天打分」，因此某一天的分位
包含了它之后才出现的信息。本脚本用表里的**原始列** ``turnoverRate`` /
``amountRatio`` 重建旧口径的全样本分位，再与当前 as-of 口径跑同一套回测，
量化前视偏差对策略净值的实际贡献。

口径与 research/backtest_common.py 一致：
  策略参数复刻 QWeSDK/example/sw_l2_congestion_pe_v4_quality.py
  （TOP15 / 缓冲15 / 周频 / 过热50 / 复合质量），股票池沪深300，
  2019-01 起，含佣金、印花税、过户费、滑点。

三种信号：
  stored  直接读表里的分位列（= 当前 as-of 口径，验证生产表已重算）
  as-of   用原始列现场重算扩张窗口分位（与 stored 应完全一致）
  legacy  用原始列重建全样本分位（旧口径，含前视）

只读脚本：不写 sw_congestion，也不改任何数据。

2026-11-18 实测（沪深300，v4 参数，2019-01-02 ~ 2026-11-18）：
  stored（表内=as-of）  总收益 87.3%  年化 8.3%  夏普 1.03  回撤 -9.5%  交易 1951
  as-of（当前口径）    总收益 87.3%  年化 8.3%  夏普 1.03  回撤 -9.5%  交易 1951
  legacy（旧口径/前视） 总收益 103.2% 年化 9.4%  夏普 1.24  回撤 -9.1%  交易 2113
即旧口径的「前视」虚增了约 15.9pct 总收益、1.1pct 年化、0.20 夏普。
注意：生产表已被 as-of 口径重算过，所以 stored 与 as-of 完全一致是**预期**的；
真正体现口径差异的是 legacy 一列。
"""

from __future__ import annotations

import argparse
import sys
from bisect import bisect_left, bisect_right
from collections import defaultdict
from pathlib import Path

import pandas as pd
from clickhouse_driver import Client

sys.path.insert(0, str(Path(__file__).resolve().parent))
import backtest_common as B


def expanding_percentiles(values):
    """扩张窗口平均秩百分位；与 stocks.sw_congestion.expanding_percentiles 一致。"""
    if len(values) == 0:
        return []
    ordered = sorted(set(values))
    rank_of = {value: index for index, value in enumerate(ordered)}
    tree = [0] * (len(ordered) + 1)

    def add(index):
        index += 1
        while index < len(tree):
            tree[index] += 1
            index += index & -index

    def prefix(index):
        total = 0
        while index > 0:
            total += tree[index]
            index -= index & -index
        return total

    result = []
    for position, value in enumerate(values):
        rank = rank_of[value]
        less = prefix(rank)
        equal_prior = prefix(rank + 1) - less
        result.append(100.0 * (less + (equal_prior + 2) / 2.0) / (position + 1))
        add(rank)
    return result


def full_sample_percentiles(values):
    """全样本分位：每个值在**整段**序列里的平均秩百分位（旧口径，含前视）。

    与 stocks.sw_congestion.percentile 的口径完全一致（名次区间取中点），
    参照系是整段序列而不是前缀。
    """
    if len(values) == 0:
        return []
    ordered = sorted(values)
    total = len(ordered)
    result = []
    for value in values:
        less = bisect_left(ordered, value)
        equal = bisect_right(ordered, value) - less
        average_rank = (2 * less + equal + 1) / 2.0
        result.append(100.0 * average_rank / total)
    return result


def load_raw_congestion(host, port, user, password):
    """从 sw_congestion 读原始列，返回 (frame, stored_cong)。

    frame 列：date / name / turnover / amount / stored_turn_q / stored_amount_q
    stored_cong：直接用表里的分位列算出的复合分数（生产口径）。
    """
    client = Client(host=host, port=port, user=user, password=password,
                    database="default", connect_timeout=10)
    rows = client.execute(
        "SELECT date, IndustryName, turnoverRate, amountRatio, "
        "turnoverRateFQuantile, amountCongestionQuantile "
        "FROM sw_congestion WHERE IndustryLevel='2' ORDER BY IndustryName, date"
    )
    client.disconnect()

    frame = pd.DataFrame(rows, columns=["date", "name", "turnover", "amount",
                                         "stored_turn_q", "stored_amount_q"])
    frame["date"] = pd.to_datetime(frame["date"]).dt.date

    stored = defaultdict(dict)
    for day, name, tq, aq in zip(frame["date"], frame["name"],
                                  frame["stored_turn_q"], frame["stored_amount_q"]):
        if tq is None or aq is None:
            continue
        stored[day.isoformat()][str(name)] = (float(tq) + float(aq)) / 2.0
    return frame, stored


def build_signal(frame, quantile_fn):
    """按给定分位函数重建复合拥挤度信号：date -> {行业名: score}。"""
    signal = defaultdict(dict)
    for name, group in frame.groupby("name", sort=False):
        group = group.sort_values("date")
        turn_q = quantile_fn(group["turnover"].to_numpy(float))
        amount_q = quantile_fn(group["amount"].to_numpy(float))
        for day, q_turn, q_amount in zip(group["date"], turn_q, amount_q):
            signal[day.isoformat()][str(name)] = (q_turn + q_amount) / 2.0
    return signal


def v4_config(cong=None):
    """复刻 v4 的行业/选股/成本参数；cong=None 时用 D['cong']（存储口径）。"""
    return dict(
        mode="low",
        buffer=15,
        rebalance_every=5,
        top_n=15,
        quality_mode="score",
        quality_w=0.5,
        overheat_pct=50.0,
        target_w=0.067,
        cong=cong,
    )


def max_abs_diff(a, b):
    """两个信号字典的最大绝对差（比较行业名/日期完全一致的部分）。"""
    worst = 0.0
    for day, industries in a.items():
        other = b.get(day)
        if not other:
            continue
        for name, score in industries.items():
            if name in other:
                worst = max(worst, abs(score - other[name]))
    return worst


def main():
    parser = argparse.ArgumentParser(
        description="对比全样本分位（旧口径）与 as-of 分位（当前口径）的策略影响")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--user", default="default")
    parser.add_argument("--password", default="123456")
    parser.add_argument("--index", default="000300", help="股票池指数，默认沪深300")
    args = parser.parse_args()

    B.CH_ARGS.update(host=args.host, port=args.port, user=args.user,
                     password=args.password)
    print(f"[compare] 读取行情与财务 ... (ClickHouse {args.host}:{args.port})")
    data = B.load_data(index_code=args.index)
    years = B.years_of(data)

    print("[compare] 读取拥挤度原始列 ...")
    frame, stored = load_raw_congestion(args.host, args.port, args.user, args.password)

    print("[compare] 重建 as-of / legacy 两种分位 ...")
    asof = build_signal(frame, expanding_percentiles)
    legacy = build_signal(frame, full_sample_percentiles)

    # 一致性校验：生产表应当已经是 as-of 口径，重算结果应与表里几乎完全一致
    print(f"[compare] 校验：stored vs as-of 最大差 {max_abs_diff(stored, asof):.4f}，"
          f"stored vs legacy 最大差 {max_abs_diff(stored, legacy):.4f}")

    results, rows = {}, []
    for label, cong in (("stored（表内=as-of）", None),
                        ("as-of（当前口径）", asof),
                        ("legacy（旧口径/前视）", legacy)):
        config = v4_config(cong)
        mode = config.pop("mode")
        result = B.run_backtest(mode, data, **config)
        results[label] = result
        rows.append((label, result, B.metrics(result["nav"], years)))

    B.print_table(rows, f"拥挤度分位口径对照（v4 参数）  {data['signal_dates'][0]} ~ {data['signal_dates'][-1]}")
    base = rows[0][2]
    for label, _, metric in rows[1:]:
        print(f"\n{label} 相对 stored："
              f"总收益 {(metric['total'] - base['total']) * 100:+.1f}pct，"
              f"年化 {(metric['cagr'] - base['cagr']) * 100:+.1f}pct，"
              f"夏普 {metric['sharpe'] - base['sharpe']:+.2f}，"
              f"回撤 {(metric['mdd'] - base['mdd']) * 100:+.1f}pct")


if __name__ == "__main__":
    main()
