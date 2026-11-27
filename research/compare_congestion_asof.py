"""【已废弃】请改用 compare_congestion_lookahead.py。

本脚本只对比「表内分位」与「现场重算的 as-of 分位」。但生产表 sw_congestion
已经被 as-of 口径重算过，两者本来就是同一个东西，脚本必然输出零差异，
测不出任何东西。真正要量化前视偏差，需要用原始列重建「全样本分位」旧口径
再对比——那在 compare_congestion_lookahead.py 里（legacy 一列）。

保留本文件仅作历史留档。
"""
from __future__ import annotations

import argparse
import sys
from collections import defaultdict
from pathlib import Path

import pandas as pd
from clickhouse_driver import Client

sys.path.insert(0, str(Path(__file__).resolve().parent))
import backtest_common as B


def expanding_percentiles(values):
    """扩张窗口平均秩百分位；与 stocks.sw_congestion.expanding_percentiles 一致。

    研究脚本单独实现，避免 import Django 设置；口径改动时两处要同步
    （后端已有回归测试，改错会在测试里暴露）。
    """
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


def load_asof_congestion(host, port, user, password):
    """从 sw_congestion 原始值重算 as-of 复合分数：date -> {行业名: score}。"""
    client = Client(host=host, port=port, user=user, password=password,
                    database="default", connect_timeout=10)
    rows = client.execute(
        "SELECT date, IndustryName, turnoverRate, amountRatio "
        "FROM sw_congestion WHERE IndustryLevel='2' ORDER BY IndustryName, date"
    )
    client.disconnect()

    frame = pd.DataFrame(rows, columns=["date", "name", "turnover", "amount"])
    frame["date"] = pd.to_datetime(frame["date"]).dt.date
    congestion = defaultdict(dict)
    for name, group in frame.groupby("name", sort=False):
        group = group.sort_values("date")
        turnover_q = expanding_percentiles(group["turnover"].to_numpy(float))
        amount_q = expanding_percentiles(group["amount"].to_numpy(float))
        for day, q_turn, q_amount in zip(group["date"], turnover_q, amount_q):
            congestion[day.isoformat()][str(name)] = (q_turn + q_amount) / 2.0
    return congestion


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


def main():
    parser = argparse.ArgumentParser(description="对比拥挤度存储分位与 as-of 分位的策略影响")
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

    print("[compare] 重算 as-of 分位 ...")
    asof = load_asof_congestion(args.host, args.port, args.user, args.password)

    results, rows = {}, []
    for label, cong in (("stored（旧口径）", None), ("as-of（新口径）", asof)):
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
