"""ETF 相关表的 TTL 不得短于历史跨度。

2026-11-18 实测：``etf_daily`` 与 ``etf_fq_factor`` 的 TTL 写的是 10 年，而
ETF 行情起点是 2016-11-21。TTL 边界 = 今天减 10 年 ≈ 2016-11-18，ClickHouse
每天都会把最早的 ETF 分区当过期数据合并掉——历史行情被静默删除，而且没有任何
报错。实测库里 min(date) 已经只剩 2016-11-21，而本地 CSV 归档里还躺着
2015-01-05 的数据。

``stock_daily`` / ``fq_factor`` 用 40 年，ETF 同样是行情数据、没有「10 年后就没
意义」的业务理由，删掉的是不可再生的历史。这里把 TTL 锁住，防止再写回 10 年。
"""

import re
from pathlib import Path

from django.test import SimpleTestCase

SQL_DIR = Path(__file__).resolve().parents[2] / "db" / "sql"

# 行情表统一保留 40 年：覆盖到 2066 年，任何现实的回测窗口都在里面。
EXPECTED_TTL_YEARS = 40


def _ttl_years(sql_text: str):
    """从建表语句里取出 TTL 年数；没有 TTL 或不是按年算时返回 None。"""
    match = re.search(
        r"TTL\s+\w+\s*\+\s*"
        r"(?:INTERVAL\s*\(?\s*(\d+)\s*\)?\s*YEAR|toIntervalYear\(\s*(\d+)\s*\))",
        sql_text,
        re.IGNORECASE,
    )
    if not match:
        return None
    return int(match.group(1) or match.group(2))


class EtfTtlTests(SimpleTestCase):
    def test_etf_daily_ttl_is_not_shorter_than_history(self):
        sql = (SQL_DIR / "etf_daily.sql").read_text(encoding="utf-8")
        years = _ttl_years(sql)
        self.assertIsNotNone(years, "etf_daily 必须显式声明 TTL")
        self.assertGreaterEqual(
            years, EXPECTED_TTL_YEARS,
            f"etf_daily TTL 只有 {years} 年：ETF 行情始于 2016-11-21，"
            "10 年 TTL 会让 ClickHouse 每天删掉最早的历史分区",
        )

    def test_etf_factor_ttl_is_not_shorter_than_history(self):
        sql = (SQL_DIR / "etf_fq_factor.sql").read_text(encoding="utf-8")
        years = _ttl_years(sql)
        self.assertIsNotNone(years, "etf_fq_factor 必须显式声明 TTL")
        self.assertGreaterEqual(
            years, EXPECTED_TTL_YEARS,
            f"etf_fq_factor TTL 只有 {years} 年：复权因子与日线同寿命，"
            "短 TTL 会让复权视图在历史区间缺键",
        )

    def test_stock_daily_ttl_is_reference_value(self):
        """stock_daily 是参照：ETF 表不应比它更短。"""
        sql = (SQL_DIR / "stock_daily.sql").read_text(encoding="utf-8")
        years = _ttl_years(sql)
        self.assertIsNotNone(years)
        self.assertGreaterEqual(years, EXPECTED_TTL_YEARS)
