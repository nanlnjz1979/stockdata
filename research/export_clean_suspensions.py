#!/usr/bin/env python3
"""导出「干净的停牌事实表」并与现有 stock_suspension 对账（只读，不改任何代码/数据）。

产出 **一个 CSV**：一行 = 一只股票某一个交易日的权威停牌事实，
即期望中的「000001, 2025-12-03 停牌 -> 一条」形态；同时附带与本地库的对账标记。

2026-11-08 晚：该 CSV 已成为 ``manage.py backfill_suspensions --csv`` 的填库
数据源。末尾 ``db_status / db_source / db_evidence`` 是导出当时与**旧库**的对账
结果，导入时会被忽略，且现在已过时，不要再据此判断当前库状态。

数据源
------
1. 权威停复牌事件：akshare.stock_tfp_em（东方财富数据中心）。
   实测 date='20100101' 可拿到底层全表 4310 行、最早 2012-02-22；
   date 参数并非「查那一天」，而是影响在册事件集合，故用一次调用取全量。
2. 交易日历：ClickHouse cn_trade_calendar（market='CN_A' AND is_open=1）。
3. 本地对账：SQLite backend/db.sqlite3 的 stock_suspension（只读打开）。

运行
----
    cd /Users/nan/git/stockdata/backend
    ./venv/bin/python ../research/export_clean_suspensions.py

可选参数见 --help。依赖：akshare / pandas / clickhouse_driver（项目 venv 已具备）。
"""

from __future__ import annotations

import argparse
import csv
import json
import sqlite3
import sys
from collections import Counter
from datetime import date, datetime
from pathlib import Path

import pandas as pd

BACKEND = Path(__file__).resolve().parent.parent / "backend"
DEFAULT_DB = BACKEND / "db.sqlite3"
DEFAULT_OUT = Path(__file__).resolve().parent.parent / "docs" / "stock_suspension_clean_reconcile.csv"

STRONG_SOURCES = {"sina_spot", "inferred_no_trade", "manual"}

CSV_COLUMNS = [
    "trade_date",
    "code",
    "name",
    "market",
    "suspend_start",
    "suspend_end",
    "expanded_until",
    "suspend_kind",
    "suspend_reason",
    "expected_resume",
    "evidence_source",
    "db_status",
    "db_source",
    "db_evidence",
]


def _as_date(value) -> date | None:
    """把 pandas Timestamp / date / 字符串统一成 date，无法解析返回 None。"""
    if value is None or value is pd.NaT:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return pd.to_datetime(value).date()
    except Exception:
        return None


def fetch_events(query_date: str) -> pd.DataFrame:
    """取东财停复牌事件表。失败直接抛错，不写半份结果。"""
    import akshare as ak

    df = ak.stock_tfp_em(date=query_date)
    if df is None or df.empty:
        raise RuntimeError(f"东财停复牌接口返回空表 (date={query_date})")
    required = {"代码", "名称", "停牌时间", "停牌截止时间", "停牌期限", "停牌原因", "所属市场", "预计复牌时间"}
    missing = required - set(df.columns)
    if missing:
        raise RuntimeError(f"东财接口字段变化，缺少: {sorted(missing)}")
    return df


def fetch_trading_days(start: date, end: date) -> list[date]:
    """从 ClickHouse 取 CN_A 开市日（升序）。"""
    import json as _json
    from clickhouse_driver import Client

    cfg = _json.loads((BACKEND / "global_config" / "config.json").read_text(encoding="utf-8"))["database"]
    client = Client(
        host=cfg.get("host", "localhost"),
        port=int(cfg.get("port", 9000)),
        user=cfg.get("user", "default"),
        password=cfg.get("password", ""),
        database=cfg.get("database", "default"),
        connect_timeout=5,
    )
    rows = client.execute(
        "SELECT DISTINCT date FROM cn_trade_calendar "
        "WHERE market='CN_A' AND is_open=1 AND date >= %(s)s AND date <= %(e)s ORDER BY date",
        {"s": start, "e": end},
    )
    days = [r[0] for r in rows]
    if not days:
        raise RuntimeError("交易日历为空，拒绝用工作日近似展开（避免脏数据）")
    return days


def load_local_rows(db_path: Path, start: date) -> dict[tuple[str, str], dict]:
    """只读加载本地表中指定起点之后的记录，键为 (trade_date, code)。"""
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        rows = con.execute(
            "SELECT trade_date, code, source, evidence FROM stock_suspension WHERE trade_date >= ?",
            (start.isoformat(),),
        ).fetchall()
    finally:
        con.close()
    return {
        (str(d), str(c)): {"source": str(s or ""), "evidence": str(e or "")}
        for d, c, s, e in rows
    }


def classify(local: dict | None) -> tuple[str, str, str]:
    """对账结论：confirmed / inferred_gap / other / missing。"""
    if local is None:
        return "missing", "", ""
    src = local["source"]
    if src in STRONG_SOURCES:
        return "confirmed", src, local["evidence"]
    if src == "inferred_gap":
        return "inferred_gap", src, local["evidence"]
    return "other", src, local["evidence"]


def expand_events(
    events: pd.DataFrame,
    trading_days: list[date],
    window_start: date,
    window_end: date,
    max_span: int,
) -> tuple[list[dict], Counter, dict]:
    """把事件区间按交易日历展开成日粒度事实，并打上本地对账标记。

    返回 (记录列表, 统计计数器, 本地表快照)。同一 (trade_date, code) 只保留一条。
    """
    local = load_local_rows(DEFAULT_DB, min(trading_days))
    day_list = [d for d in trading_days if window_start <= d <= window_end]
    # 用有序列表做区间切片，避免对 1.3 万个交易日逐事件全量扫描
    import bisect

    iso_list = [d.isoformat() for d in day_list]
    stats: Counter = Counter()

    seen: dict[tuple[str, str], dict] = {}

    for _, row in events.iterrows():
        code = str(row["代码"] or "").strip()
        start = _as_date(row["停牌时间"])
        if not code or start is None:
            stats["skipped_bad_event"] += 1
            continue
        end_raw = _as_date(row["停牌截止时间"]) or _as_date(row["预计复牌时间"]) or start
        if end_raw < start:
            end_raw = start
        # suspend_end 保留原始申报值；展开时另用 end 截断到导出窗口
        # （今天是 2026-11-08，个别事件截止到 11-13，未来日期不产出）
        end = min(end_raw, window_end)
        if end < window_start or start > window_end:
            stats["skipped_out_of_window"] += 1
            continue

        lo = bisect.bisect_left(iso_list, start.isoformat())
        hi = bisect.bisect_right(iso_list, end.isoformat())
        days = day_list[lo:hi]
        if not days:
            # 停牌起点本身是非交易日（例如公告落在周末），取之后第一个交易日
            days = day_list[lo:lo + 1]
        if len(days) > max_span:
            stats["truncated_events"] += 1
            days = days[:max_span]

        kind = str(row["停牌期限"] or "").strip()
        reason = str(row["停牌原因"] or "").strip()
        name = str(row["名称"] or "").strip()
        market = str(row["所属市场"] or "").strip()
        resume = _as_date(row["预计复牌时间"])
        stats["events_used"] += 1
        stats[f"kind:{kind or '未知'}"] += 1

        for day in days:
            key = (day.isoformat(), code)
            if key in seen:
                stats["duplicate_day_code"] += 1
                continue
            status, db_source, db_evidence = classify(local.get(key))
            seen[key] = {
                "trade_date": day.isoformat(),
                "code": code,
                "name": name,
                "market": market,
                "suspend_start": start.isoformat(),
                "suspend_end": end_raw.isoformat(),
                "expanded_until": days[-1].isoformat() if days else "",
                "suspend_kind": kind,
                "suspend_reason": reason,
                "expected_resume": resume.isoformat() if resume else "",
                "evidence_source": "eastmoney_tfp",
                "db_status": status,
                "db_source": db_source,
                "db_evidence": db_evidence[:300],
            }
            stats[f"db:{status}"] += 1

    records = sorted(seen.values(), key=lambda r: (r["trade_date"], r["code"]), reverse=True)
    return records, stats, local


def write_csv(records: list[dict], out: Path) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    # utf-8-sig 让 Excel 直接打开不乱码
    with out.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(records)


def main() -> int:
    parser = argparse.ArgumentParser(description="导出干净停牌事实表并与本地库对账（只读）")
    parser.add_argument("--query-date", default="20100101", help="东财查询参数，实测 20100101 可取到底层全表")
    parser.add_argument("--start", default="2012-01-01", help="导出区间起点")
    parser.add_argument("--end", default=date.today().isoformat(), help="导出区间终点，默认今天")
    parser.add_argument("--max-span", type=int, default=400, help="单个事件最多展开的交易日数，防超长停牌爆炸")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help="CSV 输出路径")
    args = parser.parse_args()

    window_start = date.fromisoformat(args.start)
    window_end = date.fromisoformat(args.end)

    print(f"[1/4] 拉取东财停复牌事件 date={args.query_date} ...", flush=True)
    events = fetch_events(args.query_date)
    print(f"      事件数 {len(events)}，停牌时间 {events['停牌时间'].min()} ~ {events['停牌时间'].max()}", flush=True)

    print("[2/4] 读取交易日历 ...", flush=True)
    days = fetch_trading_days(date(1990, 12, 19), date(2026, 12, 31))
    print(f"      开市日 {len(days)} 天（{days[0]} ~ {days[-1]}）", flush=True)

    print("[3/4] 展开日粒度事实 + 与 stock_suspension 对账 ...", flush=True)
    records, stats, local = expand_events(events, days, window_start, window_end, args.max_span)

    print("[4/4] 写 CSV ...", flush=True)
    write_csv(records, args.out)

    # ---- 统计摘要 ----
    total = len(records)
    print("\n===== 结果摘要 =====")
    print(f"CSV: {args.out}")
    print(f"权威事件使用数: {stats['events_used']}  展开后日粒度事实: {total} 行")
    print(f"截断的超长事件: {stats['truncated_events']}  重复 (日期,代码) 合并: {stats['duplicate_day_code']}")
    print("\n[与本地库对账]")
    for k in ("db:confirmed", "db:inferred_gap", "db:missing", "db:other"):
        n = stats.get(k, 0)
        print(f"  {k[3:]:14s} {n:7d}  ({n / total * 100:5.2f}%)" if total else f"  {k[3:]}: 0")
    print("\n[按停牌期限（事件数）]")
    for k, n in sorted(((k[5:], v) for k, v in stats.items() if k.startswith("kind:")), key=lambda x: -x[1]):
        print(f"  {k or '未知':14s} {n:7d}")
    print("\n[反向覆盖率：本地表在权威源可覆盖区间内，有多少能被解释]")
    # 只统计 window_start 之后的本地行，避免把权威源根本覆盖不到的早期年份算进分母
    in_window = [(k, v) for k, v in local.items() if k[0] >= window_start.isoformat()]
    gap_total = sum(1 for _, v in in_window if v["source"] == "inferred_gap")
    local_total = len(in_window)
    hit = sum(1 for r in records if r["db_status"] == "inferred_gap")
    print(f"  本地表 {window_start} 起总行数: {local_total}")
    print(f"  其中 inferred_gap: {gap_total}")
    print(f"  被权威停牌事件命中的 inferred_gap: {hit}")
    if gap_total:
        print(f"  占该区间 inferred_gap 的 {hit / gap_total * 100:.2f}%")
    if local_total:
        print(f"  权威事件总覆盖本地行: {total - stats.get('db:missing', 0)} / {local_total} "
              f"= {(total - stats.get('db:missing', 0)) / local_total * 100:.2f}%")
    print("  注：东财权威源仅 4310 个事件、起点 2012-02-22，1990-2011 无法验证；"
          "未命中不等于一定不是停牌，只表示这份权威表里没有。")
    print("\n[年份分布（导出行数 top 8）]")
    year_counts = Counter(r["trade_date"][:4] for r in records)
    for y, n in sorted(year_counts.items(), reverse=True)[:8]:
        print(f"  {y}: {n}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"\n失败：{type(exc).__name__}: {exc}", file=sys.stderr)
        sys.exit(1)
