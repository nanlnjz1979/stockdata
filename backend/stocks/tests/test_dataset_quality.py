"""数据集质量检查测试。

覆盖四类检查（空表、缺字段、未来数据、复权覆盖）与三级判定，
以及交付给 Helix 时的状态映射（failed 必须映射为 blocked）。
"""

from datetime import date, datetime

from django.test import SimpleTestCase

from stocks.dataset_quality import (
    FAILED,
    PASSED,
    WARNING,
    QualityCheckError,
    _as_date,
    assert_publishable,
    check_dataset_quality,
    to_helix_quality_status,
)

START = date(2024, 1, 1)
END = date(2024, 12, 31)

TABLES = {
    "none": "stock_daily",
    "qfq": "stock_daily_qfq_v",
    "hfq": "stock_daily_hfq_v",
}

FULL_COLUMNS = ["code", "date", "open", "high", "low", "close", "volume"]


class FakeConn:
    """按 SQL 形态返回预置结果。

    tables: 表名 -> {"count": int, "min": date|None, "max": date|None,
                      "columns": [str]}
    """

    def __init__(self, tables):
        self.tables = tables

    def execute(self, sql, *args, **kwargs):
        # 三种 SQL 形态：SELECT ... FROM db.t / DESCRIBE TABLE db.t
        if "FROM" in sql:
            target = sql.split("FROM")[-1].strip()
        else:
            target = sql.split()[-1]
        table = target.split(".")[-1]
        spec = self.tables.get(table)
        if spec is None:
            raise RuntimeError(f"Table {table} doesn't exist")
        if sql.startswith("SELECT count()"):
            return [(spec.get("count", 0),)]
        if sql.startswith("SELECT min(date)"):
            return [(spec.get("min"), spec.get("max"))]
        if sql.startswith("DESCRIBE"):
            return [(c,) for c in spec.get("columns", FULL_COLUMNS)]
        raise RuntimeError(f"unexpected SQL: {sql}")


def healthy_tables(**overrides):
    spec = {
        "stock_daily": {"count": 100, "min": START, "max": END, "columns": FULL_COLUMNS},
        "stock_daily_qfq_v": {"count": 100, "min": START, "max": END, "columns": FULL_COLUMNS},
        "stock_daily_hfq_v": {"count": 100, "min": START, "max": END, "columns": FULL_COLUMNS},
    }
    for key, value in overrides.items():
        spec[key] = {**spec[key], **value}
    return spec


def run_check(spec, **kwargs):
    return check_dataset_quality(FakeConn(spec), TABLES, START, END, **kwargs)


class HealthyDatasetTests(SimpleTestCase):
    def test_clean_dataset_passes(self):
        report = run_check(healthy_tables())
        self.assertEqual(report.status, PASSED)
        self.assertEqual(report.issues, [])
        self.assertEqual(report.row_counts["stock_daily"], 100)
        self.assertEqual(report.date_ranges["stock_daily"], {
            "start": "2024-01-01", "end": "2024-12-31"})

    def test_report_serialises(self):
        payload = run_check(healthy_tables()).as_dict()
        self.assertEqual(payload["status"], PASSED)
        self.assertEqual(payload["issues"], [])
        self.assertIn("rowCounts", payload)
        self.assertIn("dateRanges", payload)


class BlockingIssueTests(SimpleTestCase):
    def test_empty_table_blocks(self):
        report = run_check(healthy_tables(stock_daily={"count": 0}))
        self.assertEqual(report.status, FAILED)
        codes = [i.code for i in report.blocking_issues]
        self.assertIn("empty_table", codes)

    def test_missing_column_blocks(self):
        cols = [c for c in FULL_COLUMNS if c != "volume"]
        report = run_check(healthy_tables(stock_daily={"columns": cols}))
        self.assertEqual(report.status, FAILED)
        issue = next(i for i in report.blocking_issues if i.code == "missing_columns")
        self.assertIn("volume", issue.message)

    def test_future_data_blocks(self):
        report = run_check(healthy_tables(stock_daily={"max": date(2025, 6, 1)}))
        self.assertEqual(report.status, FAILED)
        codes = [i.code for i in report.blocking_issues]
        self.assertIn("future_data", codes)

    def test_data_exactly_at_coverage_end_is_allowed(self):
        report = run_check(healthy_tables(stock_daily={"max": END}))
        self.assertEqual(report.status, PASSED)


class WarningIssueTests(SimpleTestCase):
    def test_coverage_start_gap_warns_but_does_not_block(self):
        report = run_check(healthy_tables(stock_daily={"min": date(2024, 3, 1)}))
        self.assertEqual(report.status, WARNING)
        self.assertEqual(report.blocking_issues, [])
        self.assertIn("coverage_start_gap", [i.code for i in report.warning_issues])

    def test_adjustment_view_shorter_than_coverage_end_blocks(self):
        # 复权视图没覆盖到声明终点，下游按 qfq/hfq 取数会缺一段，必须拒绝发布
        report = run_check(healthy_tables(
            stock_daily_qfq_v={"max": date(2024, 6, 30)}))
        self.assertEqual(report.status, FAILED)
        self.assertIn("coverage_end_gap",
                      [i.code for i in report.blocking_issues])

    def test_data_before_coverage_end_blocks(self):
        report = run_check(healthy_tables(stock_daily={"max": date(2024, 6, 30)}))
        self.assertEqual(report.status, FAILED)
        self.assertIn("coverage_end_gap",
                      [i.code for i in report.blocking_issues])

    def test_warning_and_blocking_together_is_failed(self):
        report = run_check(healthy_tables(
            stock_daily={"min": date(2024, 3, 1)},
            stock_daily_qfq_v={"count": 0}))
        self.assertEqual(report.status, FAILED)


class StatusMappingTests(SimpleTestCase):
    """交付给 Helix 的映射：failed 不在 Helix 接受列表，必须映射为 blocked。"""

    def test_mapping(self):
        self.assertEqual(to_helix_quality_status(PASSED), "passed")
        self.assertEqual(to_helix_quality_status(WARNING), "passed_with_warnings")
        self.assertEqual(to_helix_quality_status(FAILED), "blocked")

    def test_unknown_status_rejected(self):
        with self.assertRaises(QualityCheckError):
            to_helix_quality_status("failed_with_style")

    def test_mapped_values_are_helix_accepted(self):
        # Helix normalizeQualityStatus 接受这四种输入
        accepted = {"passed", "ready", "passed_with_warnings", "warning", "blocked"}
        for internal in (PASSED, WARNING, FAILED):
            self.assertIn(to_helix_quality_status(internal), accepted)


class AssertPublishableTests(SimpleTestCase):
    def test_passes_through_when_healthy(self):
        assert_publishable(run_check(healthy_tables()))

    def test_warning_is_publishable(self):
        assert_publishable(run_check(healthy_tables(stock_daily={"min": date(2024, 3, 1)})))

    def test_failed_is_blocked_by_default(self):
        report = run_check(healthy_tables(stock_daily={"count": 0}))
        with self.assertRaises(QualityCheckError):
            assert_publishable(report)

    def test_failed_can_be_forced(self):
        report = run_check(healthy_tables(stock_daily={"count": 0}))
        assert_publishable(report, allow_failed=True)


class GuardTests(SimpleTestCase):
    def test_empty_tables_rejected(self):
        with self.assertRaises(QualityCheckError):
            check_dataset_quality(FakeConn({}), {}, START, END)

    def test_inverted_coverage_rejected(self):
        with self.assertRaises(QualityCheckError):
            check_dataset_quality(FakeConn(healthy_tables()), TABLES, END, START)

    def test_unsafe_table_name_rejected(self):
        with self.assertRaises(QualityCheckError):
            check_dataset_quality(
                FakeConn(healthy_tables()),
                {"none": "x; DROP TABLE y", "qfq": "a", "hfq": "b"},
                START, END)

    def test_unsafe_mode_key_rejected(self):
        with self.assertRaises(QualityCheckError):
            check_dataset_quality(
                FakeConn(healthy_tables()),
                {"no ne": "stock_daily"}, START, END)

    def test_require_columns_can_be_disabled(self):
        cols = ["code", "date"]
        report = run_check(healthy_tables(stock_daily={"columns": cols}),
                           require_columns=False)
        self.assertEqual(report.status, PASSED)


class AsDateTests(SimpleTestCase):
    """ClickHouse 的 DateTime 列返回 datetime，必须先归一为 date。"""

    def test_datetime_is_normalized(self):
        self.assertEqual(_as_date(datetime(2024, 1, 2, 15, 30)), date(2024, 1, 2))

    def test_date_passthrough(self):
        self.assertEqual(_as_date(date(2024, 1, 2)), date(2024, 1, 2))

    def test_none(self):
        self.assertIsNone(_as_date(None))

    def test_string_parsed(self):
        self.assertEqual(_as_date("2024-01-02 00:00:00"), date(2024, 1, 2))


class DatetimeRangeTests(SimpleTestCase):
    def test_datetime_date_range_does_not_raise(self):
        # 真实 stock_daily.date 是 DateTime，min/max 返回 datetime；
        # 与声明为 date 的 coverage_end 比较时不得抛 TypeError。
        report = run_check(healthy_tables(
            stock_daily={"min": datetime(2024, 1, 1, 9, 30),
                         "max": datetime(2024, 12, 31, 15, 0)}))
        self.assertEqual(report.status, PASSED)
        self.assertEqual(report.date_ranges["stock_daily"],
                         {"start": "2024-01-01", "end": "2024-12-31"})
