"""Immutable AkShare index constituent snapshots stored by stockdata."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import date, datetime

from global_config.utils import make_symbol


# 指数成分股不可变快照表：只追加，不更新/删除；同一批内容以 batch_id 归组。
TABLE = "default.stock_index_constituent_snapshots"
# 各指数成分股的预期数量，用于拒绝残缺快照（数据源偶发只返回部分成分）
EXPECTED_INDEX_COMPONENTS = {"000300": 300, "000016": 50, "000905": 500, "000852": 1000}
SUPPORTED_INDEX_CODES = frozenset(EXPECTED_INDEX_COMPONENTS)


def build_snapshot_rows(index_code, index_name, constituents, *, snapshot_date=None, captured_at=None, expected_count=None):
    """Validate a complete constituent response and give the batch a stable identity.

    校验：指数代码须为受支持的 6 位数字、成分股代码合法且不重复、数量须与预期
    一致，任一不满足即抛 ValueError（残缺快照拒绝落库）。
    batch_id 取规范化成员列表的 sha256 前段：内容相同则 batch_id 相同，便于幂等归组。
    """
    if not isinstance(index_code, str) or not re.fullmatch(r"\d{6}", index_code):
        raise ValueError("index code must contain six digits")
    expected_count = expected_count or EXPECTED_INDEX_COMPONENTS.get(index_code)
    if not expected_count:
        raise ValueError("index is not enabled for constituent snapshots")
    day = snapshot_date or date.today()
    if isinstance(day, str):
        day = date.fromisoformat(day)
    if not isinstance(day, date):
        raise ValueError("snapshot date is invalid")
    if not isinstance(constituents, list) or not constituents:
        raise ValueError("constituent snapshot cannot be empty")

    members = {}
    for item in constituents:
        code = str((item or {}).get("code", "")).strip()
        name = str((item or {}).get("name", code)).strip() or code
        if not re.fullmatch(r"\d{6}", code):
            raise ValueError("constituent code is invalid")
        symbol = make_symbol(code)
        if symbol in members:
            raise ValueError("constituent snapshot contains duplicate codes")
        members[symbol] = name
    if len(members) != expected_count:
        raise ValueError(f"incomplete index constituent snapshot: expected {expected_count}, received {len(members)}")

    captured = captured_at or datetime.now().astimezone()
    canonical = json.dumps(
        {"indexCode": index_code, "snapshotDate": day.isoformat(), "members": sorted(members.items())},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    digest = "sha256:" + hashlib.sha256(canonical).hexdigest()
    batch_id = digest.removeprefix("sha256:")
    return [
        (index_code, index_name, day, code, name, captured, batch_id, digest)
        for code, name in sorted(members.items())
    ]


def insert_snapshot(conn, rows):
    """追加写入快照行，返回写入行数（空输入不写库）。表只追加，不做去重。"""
    if not rows:
        return 0
    conn.execute(
        f"INSERT INTO {TABLE} (index_code, index_name, snapshot_date, code, name, captured_at, batch_id, snapshot_hash) VALUES",
        rows,
    )
    return len(rows)


def select_snapshot_indices(indices):
    """从指数列表中筛出受支持的指数（其余不生成快照）。"""
    return [item for item in indices if item.get("code") in SUPPORTED_INDEX_CODES]
