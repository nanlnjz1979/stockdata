"""ETF 数据集的 coverage.start 必须和真实数据起点相容。

2026-11-09 的自动发布（任务 #549）被 `coverage_start_gap` 阻断：
配置写 2016-10-31，而 etf_daily 及三张复权视图的 min(date) 都是
2016-11-10，相差 10 个自然日 > 质量门禁的 7 天容差。这里把契约锁住，
防止有人再把起点改回比数据早很多的日子。
"""

from datetime import date, timedelta

from django.test import SimpleTestCase

from stocks.dataset_auto_publish import (
    AUTO_PUBLISH_DATASETS,
    ETF_COVERAGE_START,
    ETF_DATASET_ID,
)
from stocks.dataset_quality import _START_TOLERANCE_DAYS

# 2026-11-09 实测：etf_daily / etf_daily_v / etf_daily_qfq_v / etf_daily_hfq_v
# 四张表 min(date) 均为 2016-11-10。
OBSERVED_ETF_EARLIEST = date(2016, 11, 10)

# 当天已通过质量门禁的验证版本 cn-etf-daily@2026-11-06-verify 用的起点，
# 新配置与它一致才不会在同一业务日声明两套覆盖范围。
VERIFIED_VERSION_START = date(2016, 11, 9)


class EtfCoverageStartTests(SimpleTestCase):
    def test_start_is_within_quality_tolerance_of_real_data(self):
        gap = OBSERVED_ETF_EARLIEST - ETF_COVERAGE_START
        self.assertGreaterEqual(gap, timedelta(days=0), '起点不能晚于真实数据')
        self.assertLessEqual(
            gap, timedelta(days=_START_TOLERANCE_DAYS),
            f'起点比真实数据早 {gap.days} 天，超过 {_START_TOLERANCE_DAYS} 天容差会阻断发布',
        )

    def test_start_matches_already_verified_version(self):
        self.assertEqual(ETF_COVERAGE_START, VERIFIED_VERSION_START)

    def test_auto_publish_config_uses_the_same_start(self):
        etf_specs = [
            spec for spec in AUTO_PUBLISH_DATASETS
            if spec.get('dataset_id') == ETF_DATASET_ID
        ]
        self.assertEqual(len(etf_specs), 1)
        self.assertEqual(etf_specs[0]['coverage_start'], ETF_COVERAGE_START)
