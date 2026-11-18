from datetime import date, datetime

from django.test import SimpleTestCase

from stocks.financial_pit import (
    BATCH_IMPORT_TIMESTAMP,
    compute_visible_date,
    next_trading_day,
    repair_year_offset,
    statutory_deadline,
    visible_date_for,
)


class StatutoryDeadlineTests(SimpleTestCase):
    def test_q1_deadline_is_30_days_after_period_end(self):
        self.assertEqual(statutory_deadline(date(2026, 3, 31)), date(2026, 4, 30))

    def test_q2_deadline_is_60_days_after_period_end(self):
        self.assertEqual(statutory_deadline(date(2026, 6, 30)), date(2026, 8, 31))

    def test_q3_deadline_is_30_days_after_period_end(self):
        self.assertEqual(statutory_deadline(date(2026, 9, 30)), date(2026, 10, 31))

    def test_q4_deadline_is_120_days_after_period_end(self):
        self.assertEqual(statutory_deadline(date(2025, 12, 31)), date(2026, 4, 30))

    def test_non_quarter_end_falls_back_to_period_end(self):
        self.assertEqual(statutory_deadline(date(2026, 5, 20)), date(2026, 5, 20))


class RepairYearOffsetTests(SimpleTestCase):
    def test_picks_entry_with_smallest_year_gap(self):
        series = {
            "09": [
                (date(2026, 9, 30), datetime(2026, 10, 30, 10, 40)),
                (date(2025, 9, 30), datetime(2026, 10, 30, 13, 10)),
                (date(2024, 9, 30), datetime(2024, 10, 25, 10, 7)),
            ]
        }
        repaired = repair_year_offset(series)
        self.assertEqual(repaired[date(2025, 9, 30)], date(2025, 10, 30))
        self.assertEqual(repaired[date(2024, 9, 30)], date(2024, 10, 25))

    def test_returns_empty_mapping_for_empty_series(self):
        self.assertEqual(repair_year_offset({}), {})


class ComputeVisibleDateTests(SimpleTestCase):
    def test_takes_earlier_of_statutory_and_repaired(self):
        visible, status = compute_visible_date(
            report_period=date(2025, 9, 30),
            candidates=[date(2025, 10, 30), date(2025, 10, 31)],
        )
        self.assertEqual(visible, date(2025, 10, 30))
        self.assertEqual(status, "verified")

    def test_falls_back_to_statutory_when_candidates_out_of_range(self):
        visible, status = compute_visible_date(
            report_period=date(2025, 9, 30),
            candidates=[date(2026, 10, 30)],
        )
        self.assertEqual(visible, date(2025, 10, 31))
        self.assertEqual(status, "approx")

    def test_rejects_candidate_before_report_period(self):
        visible, status = compute_visible_date(
            report_period=date(2025, 9, 30),
            candidates=[date(2025, 9, 1)],
        )
        self.assertEqual(visible, date(2025, 10, 31))
        self.assertEqual(status, "approx")

    def test_marks_batch_import_timestamps_unverifiable(self):
        visible, status = compute_visible_date(
            report_period=date(2010, 9, 30),
            candidates=[date(2020, 3, 13)],
        )
        self.assertEqual(status, "unverifiable")
        self.assertEqual(visible, date(2020, 3, 13))


class VisibleDateForTests(SimpleTestCase):
    def test_uses_update_time_when_in_valid_range(self):
        visible, status = visible_date_for(
            report_period=date(2026, 6, 30),
            update_time=datetime(2026, 8, 14, 12, 50),
            quarterly_series={},
        )
        self.assertEqual(visible, date(2026, 8, 14))
        self.assertEqual(status, "verified")

    def test_batch_import_timestamp_is_unverifiable(self):
        visible, status = visible_date_for(
            report_period=date(2010, 6, 30),
            update_time=datetime(2020, 3, 13, 0, 0),
            quarterly_series={},
        )
        self.assertEqual(status, "unverifiable")

    def test_batch_import_timestamp_stays_unverifiable_with_quarter_series(self):
        visible, status = visible_date_for(
            report_period=date(2010, 6, 30),
            update_time=datetime(2020, 3, 13, 0, 0),
            quarterly_series={"2": [(date(2010, 6, 30), datetime(2020, 3, 13))]},
        )
        self.assertEqual(visible, BATCH_IMPORT_TIMESTAMP)
        self.assertEqual(status, "unverifiable")

    def test_missing_update_time_uses_statutory_window(self):
        visible, status = visible_date_for(
            report_period=date(2026, 6, 30),
            update_time=None,
            quarterly_series={},
        )
        self.assertEqual(visible, date(2026, 8, 31))
        self.assertEqual(status, "approx")


class NextTradingDayTests(SimpleTestCase):
    def test_skips_weekend_when_calendar_is_unavailable(self):
        self.assertEqual(
            next_trading_day(date(2026, 8, 14)),
            date(2026, 8, 17),
        )

    def test_uses_published_calendar_and_skips_holiday(self):
        trading_days = {
            date(2026, 10, 30),
            date(2026, 11, 2),
            date(2026, 11, 3),
        }
        self.assertEqual(
            next_trading_day(date(2026, 10, 30), trading_days),
            date(2026, 11, 2),
        )

    def test_falls_back_to_weekday_outside_calendar_coverage(self):
        self.assertEqual(
            next_trading_day(date(1990, 6, 29), {date(2026, 11, 2)}),
            date(1990, 7, 2),
        )


class StockFinSchemaTests(SimpleTestCase):
    def test_metric_columns_are_nullable_and_pit_columns_exist(self):
        from pathlib import Path

        ddl = (
            Path(__file__).resolve().parents[2] / "db" / "sql" / "stock_fin.sql"
        ).read_text(encoding="utf-8")

        self.assertIn("`CM_TOR` Nullable(Float64)", ddl)
        self.assertIn("`CM_ROE` Nullable(Float64)", ddl)
        self.assertIn("`visible_date` Nullable(Date)", ddl)
        self.assertIn("`pit_status` LowCardinality(String)", ddl)
        self.assertIn("`source_updated_at` Nullable(DateTime)", ddl)
        self.assertIn("`source_publish_date` Nullable(Date)", ddl)
        self.assertNotIn("`CM_TOR` Float64", ddl)
