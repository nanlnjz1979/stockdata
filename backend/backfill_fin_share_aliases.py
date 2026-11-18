"""一次性回填：金融行业（银行/保险/券商）股本与归母权益别名。

背景：这些行业的资产负债表用「股本」「归属于母公司股东的权益」等科目，
而非工商企业口径的「实收资本(或股本)」「归属于母公司股东权益合计」，
导致 total_shares / raw_equity_parent 长期为 NULL。别名已在
SINA_ITEM_TO_COLUMN 中补齐；本脚本对仍完全缺失 total_shares 的代码做一次
全量重抓并写入 stock_fin（ReplacingMergeTree 按 (code,date) 取最新版本）。
"""

import json
import os
import time

import django
import pandas as pd
import requests

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "stockserver.settings")
django.setup()

import logging

logging.disable(logging.CRITICAL)

from stocks.csv_contract import get_restore_columns
from stocks.financial_fetcher import fetch_many

CH_URL = "http://127.0.0.1:8123/"
CH_AUTH = {"user": "default", "password": "123456", "database": "default"}
COLUMNS = list(get_restore_columns("stock_fin"))
FIN_DIR = os.path.join("data", "financial_data")


def ch(query):
    response = requests.post(CH_URL, params={"query": query, **CH_AUTH}, timeout=300)
    response.raise_for_status()
    return response.text


def _fmt(column, value):
    if pd.isna(value):
        return "NULL"
    if column in ("date", "visible_date", "source_publish_date"):
        return "'" + str(value)[:10] + "'"
    if column in ("pit_status", "source_updated_at"):
        return "'" + str(value) + "'"
    return str(float(value))


def insert_csv(code):
    path = os.path.join(FIN_DIR, code + ".csv")
    if not os.path.exists(path):
        return 0
    frame = pd.read_csv(path).reindex(columns=COLUMNS)
    rows = [
        "(" + ",".join(_fmt(c, r[c]) for c in COLUMNS) + ")"
        for _, r in frame.iterrows()
    ]
    for i in range(0, len(rows), 20):
        ch("INSERT INTO stock_fin (" + ",".join(COLUMNS) + ") VALUES " + ",".join(rows[i:i + 20]))
    return len(rows)


codes = [
    line.strip()
    for line in ch(
        "SELECT code FROM stock_fin GROUP BY code "
        "HAVING countIf(total_shares IS NOT NULL)=0 ORDER BY code FORMAT TSV"
    ).splitlines()
    if line.strip()
]
print("codes to fetch:", len(codes), flush=True)

started = time.time()
report = fetch_many(codes, "full")
print("fetch ok:", report.ok, "failed:", report.failed, flush=True)

total = 0
for index, code in enumerate(codes, 1):
    try:
        total += insert_csv(code)
    except Exception as exc:  # noqa: BLE001
        print("INSERT FAIL", code, str(exc)[:150], flush=True)
    if index % 10 == 0:
        print("progress:", index, "/", len(codes), "rows:", total, flush=True)

print("DONE rows:", total, "elapsed_s:", round(time.time() - started, 1), flush=True)
