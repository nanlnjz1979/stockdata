"""ClickHouse 查询片段构造。

项目里有几处要按代码列表过滤（风格指数白名单、ETF 复权、越界价修复）。原先每处
自己拼 ``", ".join(f"'{c}'" for c in codes)``：写法重复、有的地方做了白名单校验、
有的没做。统一到这里，并强制校验标识符——拼进 SQL 的字符串必须只含数字/字母/
下划线/点/横线，避免某个调用方把外部输入直接传进来。
"""

import re

# 允许出现在 IN 列表里的字符。股票/指数/ETF 代码、带 .SI 后缀的行业代码都在此范围内。
_SAFE_TOKEN = re.compile(r"^[0-9A-Za-z_.\-]{1,32}$")


def sql_in_list(values):
    """把值列表拼成 ``'a', 'b'`` 形式的 IN 片段。

    空列表返回 ``""``（调用方应自行跳过查询）；遇到非法标识符抛 ``ValueError``，
    宁可报错也不把可疑字符串拼进 SQL。
    """
    items = []
    for value in values:
        text = str(value).strip()
        if not _SAFE_TOKEN.match(text):
            raise ValueError(f"非法标识符，拒绝拼入 SQL: {value!r}")
        items.append(f"'{text}'")
    return ", ".join(items)


# 单个 INSERT 块最多跨越多少个分区（月）。ClickHouse 默认
# max_partitions_per_insert_block=100，留一半余量。
MAX_PARTITIONS_PER_INSERT = 60


def chunk_rows_by_month(rows, date_index=1, limit=MAX_PARTITIONS_PER_INSERT):
    """按日期列把行切成若干块，每块跨越的月份数不超过 ``limit``。

    为什么要切：``etf_daily`` / ``etf_fq_factor`` 都按 ``toYYYYMM(date)`` 分区，
    而 ClickHouse 拒绝「单个 INSERT 块跨 100 个以上分区」（Code 252）。全量回填
    十年 = 120 个分区，整块写入必失败——2026-10-21 实测：上市早于 2018 年年中的
    ETF 一只都写不进去，回填永远只剩最近 96 个月以内的那批。

    返回按日期升序排列的块列表；空输入返回空列表。``date_index`` 是行里日期列的
    下标（不同表列序不同）。
    """
    if not rows:
        return []
    ordered = sorted(rows, key=lambda row: row[date_index])
    chunks = []
    current = []
    months = 0
    last_key = None
    for row in ordered:
        day = row[date_index]
        key = (getattr(day, "year", None), getattr(day, "month", None))
        if key != last_key:
            if months >= limit:
                chunks.append(current)
                current = []
                months = 0
            months += 1
            last_key = key
        current.append(row)
    if current:
        chunks.append(current)
    return chunks
