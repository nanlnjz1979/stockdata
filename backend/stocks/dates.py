"""日期解析的唯一实现。

接口参数、采集任务、管理命令里到处需要「把 YYYY-MM-DD / YYYYMMDD / datetime
统一成 date」。原先 etf_update、etf_factors、sw_akshare_update、data.daily 各写了
一份，其中只有一份认紧凑格式——改动时很容易只修一处，另一条链路继续报 400 或
静默丢日期。统一放这里，两档语义：

- ``to_date``：宽松，解析不了返回 ``None``，用于清洗外部数据；
- ``parse_date_param``：严格，解析不了抛 ``ValueError``，用于接口参数校验
  （调用方据此返回 400）。
"""

from datetime import date, datetime

# 接受的字符串格式。紧凑格式在前：akshare 的下载参数多用它，接口的老调用方也用。
DATE_FORMATS = ("%Y%m%d", "%Y-%m-%d")


def to_date(value):
    """把 date/datetime/字符串统一成 date；无法解析返回 None。

    字符串里带时间的（``2026-01-05 00:00:00``、ISO 的 ``T`` 分隔）只取日期部分。
    """
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text:
        return None
    text = text.split()[0].split("T")[0]
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def parse_date_param(value):
    """严格解析：接受 YYYYMMDD 与 YYYY-MM-DD，不合法抛 ValueError。"""
    parsed = to_date(value)
    if parsed is None:
        raise ValueError(f"无法解析日期: {value!r}")
    return parsed
