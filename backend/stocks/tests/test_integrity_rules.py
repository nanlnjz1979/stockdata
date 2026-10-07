"""共享检查规则测试。

锁死阈值与 builder 契约：两个数据源（ClickHouse / CSV）都调这里，改阈值只应
改一处，避免两套结论打架。
"""

from datetime import date

from django.test import SimpleTestCase

from stocks import integrity_rules as rules


class BuilderTests(SimpleTestCase):
    def test_pass_when_no_counts(self):
        r = rules.accuracy_result()
        self.assertEqual(r['status'], rules.STATUS_PASS)
        self.assertEqual(r['issues'], [])

    def test_accuracy_issues_and_details(self):
        r = rules.accuracy_result(bad_price_count=2, out_of_range_count=1, negative_volume_count=3)
        self.assertEqual(r['status'], rules.STATUS_FAIL)
        self.assertEqual(r['details']['invalid_price_count'], 2)
        self.assertEqual(r['details']['out_of_range_price_count'], 1)
        self.assertEqual(r['details']['negative_volume_count'], 3)
        self.assertEqual(len(r['issues']), 3)

    def test_logical_issues(self):
        r = rules.logical_result(price_range_count=2, pct_change_count=1)
        self.assertEqual(r['status'], rules.STATUS_FAIL)
        self.assertIn('price_range_count', r['details'])
        self.assertIn('huge_fluctuation_count', r['details'])

    def test_format_issues(self):
        r = rules.format_result(missing_count=1, non_numeric_count=2, invalid_date_count=3)
        self.assertEqual(r['status'], rules.STATUS_FAIL)
        self.assertEqual(r['details']['missing_required_count'], 1)
        self.assertEqual(r['details']['non_numeric_count'], 2)
        self.assertEqual(r['details']['invalid_date_count'], 3)

    def test_suspension_is_warn_not_fail(self):
        r = rules.suspension_result(suspension_days=['2026-09-29'], suspicious_days=[{'date': 'x'}])
        self.assertEqual(r['status'], rules.STATUS_WARN)
        self.assertEqual(len(r['details']['suspension_days']), 1)

    def test_suspension_clean_is_pass(self):
        self.assertEqual(rules.suspension_result()['status'], rules.STATUS_PASS)


class ThresholdTests(SimpleTestCase):
    """阈值是唯一定义处，改这里两个数据源同时生效。"""

    def test_thresholds_present(self):
        self.assertEqual(rules.PRICE_MIN, 0.0)
        self.assertEqual(rules.PRICE_MAX, 10000.0)
        self.assertEqual(rules.PCT_CHANGE_MAX, 0.2)


class FindSuspensionDaysTests(SimpleTestCase):
    """停牌日判定：优先权威日历，日历缺失才降级为工作日近似。"""

    def test_uses_calendar(self):
        # 9/28(一) 与 10/9(五) 有数据；日历判 9/29、9/30 开市 -> 应报停牌
        trading = {date(2026, 9, 28), date(2026, 10, 9)}
        cal = {date(2026, 9, 29): True, date(2026, 9, 30): True}
        self.assertEqual(
            rules.find_suspension_days(trading, cal),
            ["2026-09-29", "2026-09-30"],
        )

    def test_calendar_closed_days_not_reported(self):
        trading = {date(2026, 9, 28), date(2026, 10, 9)}
        cal = {date(2026, 9, 29): False, date(2026, 9, 30): False}   # 休市
        self.assertEqual(rules.find_suspension_days(trading, cal), [])

    def test_fallback_weekday_when_no_calendar(self):
        # 无日历时降级：9/4(五) 与 9/8(二) 之间，9/7(一) 是工作日 -> 报停牌
        trading = {date(2026, 9, 4), date(2026, 9, 8)}
        self.assertEqual(rules.find_suspension_days(trading, None), ["2026-09-07"])

    def test_single_day_returns_empty(self):
        self.assertEqual(rules.find_suspension_days({date(2026, 9, 1)}, None), [])


class NormalizeDaysTests(SimpleTestCase):
    def test_mixed_types_sorted_dedup(self):
        from datetime import datetime
        rows = [(datetime(2026, 9, 30),), ("2026-09-28",), (date(2026, 9, 30),)]
        self.assertEqual(rules.normalize_days(rows),
                         [date(2026, 9, 28), date(2026, 9, 30)])

    def test_skips_unparsable(self):
        self.assertEqual(rules.normalize_days([("bad",)]), [])

    def test_empty(self):
        self.assertEqual(rules.normalize_days(None), [])
