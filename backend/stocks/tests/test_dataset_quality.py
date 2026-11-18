"""数据集质量检查测试。

覆盖四类检查（空表、缺字段、未来数据、复权覆盖）与三级判定，
以及交付给 Helix 时的状态映射（failed 必须映射为 blocked）。
"""

import re
from datetime import date, datetime
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase

from stocks.dataset_quality import (
    FAILED,
    PASSED,
    WARNING,
    QualityCheckError,
    QualityReport,
    _as_date,
    assert_publishable,
    check_catalog_component_quality,
    check_dataset_quality,
    load_confirmed_suspension_pairs,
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
        if "FROM system.tables" in sql:
            rows = []
            for table, spec in sorted(self.tables.items()):
                is_view = table.endswith("_v")
                engine = "View" if is_view else "ReplacingMergeTree"
                total_rows = None if is_view else spec.get("count", 0)
                ddl = (
                    f"CREATE VIEW default.{table} AS SELECT * FROM default.stock_daily"
                    if is_view else
                    f"CREATE TABLE default.{table} (code String) "
                    "ENGINE = ReplacingMergeTree ORDER BY code"
                )
                rows.append((table, engine, total_rows, ddl))
            return rows
        if "LEFT ANTI JOIN" in sql:
            match = re.search(
                r"FROM\s+\w+\.(\w+).*LEFT ANTI JOIN\s+\(SELECT .* FROM\s+\w+\.(\w+)",
                sql,
            )
            if not match:
                raise RuntimeError(f"unexpected anti-join SQL: {sql}")
            adjusted_table = match.group(2)
            spec = self.tables.get(adjusted_table)
            if spec is None:
                raise RuntimeError(f"Table {adjusted_table} doesn't exist")
            limit_match = re.search(r"LIMIT\s+(\d+)", sql)
            limit = int(limit_match.group(1)) if limit_match else 5
            return list(spec.get("recent_missing_keys", []))[:limit]
        if "AS probe_bucket" in sql:
            match = re.search(r"\bFROM\s+\w+\.(\w+)", sql)
            if not match:
                raise RuntimeError(f"unexpected probe SQL: {sql}")
            spec = self.tables.get(match.group(1))
            if spec is None:
                raise RuntimeError(f"Table {match.group(1)} doesn't exist")
            minimum, maximum = spec.get("min"), spec.get("max")
            if minimum is None or maximum is None:
                return []
            minimum_date = minimum.date() if isinstance(minimum, datetime) else minimum
            maximum_date = maximum.date() if isinstance(maximum, datetime) else maximum
            rows = []
            if minimum_date <= START.replace(day=31):
                rows.append(("start", minimum, minimum))
            if maximum_date >= END.replace(day=2):
                clipped = min(maximum_date, END)
                rows.append(("end", clipped, clipped))
            if maximum_date > END:
                rows.append(("future", maximum, maximum))
            return rows
        # 三种 SQL 形态：SELECT ... FROM db.t ... / DESCRIBE TABLE db.t
        if "FROM" in sql:
            match = re.search(r"\bFROM\s+\w+\.(\w+)", sql)
            if not match:
                raise RuntimeError(f"unexpected FROM SQL: {sql}")
            table = match.group(1)
        else:
            table = sql.split()[-1].split(".")[-1]
        spec = self.tables.get(table)
        if spec is None:
            raise RuntimeError(f"Table {table} doesn't exist")
        if sql.startswith("SELECT 1 FROM"):
            return [(1,)] if spec.get("count", 0) else []
        if sql.startswith("SELECT date FROM"):
            maximum = spec.get("max")
            maximum_date = maximum.date() if isinstance(maximum, datetime) else maximum
            return [(maximum,)] if maximum_date and maximum_date > END else []
        if sql.startswith("SELECT min(date)"):
            window_start, window_end = re.findall(r"toDate\('([^']+)'\)", sql)
            minimum, maximum = spec.get("min"), spec.get("max")
            if minimum is None or maximum is None:
                return [(None, None)]
            if window_start == START.isoformat():
                start_value = minimum.date() if isinstance(minimum, datetime) else minimum
                return [(minimum, minimum)] if start_value <= date.fromisoformat(window_end) else [(None, None)]
            end_value = maximum.date() if isinstance(maximum, datetime) else maximum
            return [(maximum, maximum)] if end_value >= date.fromisoformat(window_start) else [(None, None)]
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
    def test_coverage_start_gap_blocks(self):
        report = run_check(healthy_tables(stock_daily={"min": date(2024, 3, 1)}))
        self.assertEqual(report.status, FAILED)
        self.assertIn("coverage_start_gap", [i.code for i in report.blocking_issues])

    def test_missing_adjustment_key_blocks_and_names_sample(self):
        missing = [("158078", date(2024, 12, 31))]
        report = run_check(healthy_tables(
            stock_daily_qfq_v={
                "count": 99,
                "recent_missing_keys": missing,
            },
        ))
        self.assertEqual(report.status, FAILED)
        issue = next(
            i for i in report.blocking_issues
            if i.code == "adjustment_key_coverage"
        )
        self.assertIn(
            "在最近 31 天缺少 raw stock_daily 的复权键",
            issue.message,
        )
        self.assertIn("158078@2024-12-31", issue.message)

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
        assert_publishable(QualityReport(status=WARNING, issues=[]))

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


class CatalogComponentQualityTests(SimpleTestCase):
    def test_all_non_empty_tables_pass(self):
        conn = FakeConn({
            "stock_info": {"count": 10},
            "stock_fin": {"count": 20},
        })
        report = check_catalog_component_quality(
            conn, ["stock_info", "stock_fin"],
        )
        self.assertEqual(report.status, PASSED)
        self.assertEqual(report.row_counts, {"stock_info": 10, "stock_fin": 20})
        self.assertEqual(report.date_ranges, {})

    def test_empty_table_blocks_catalog_dataset(self):
        conn = FakeConn({
            "stock_info": {"count": 10},
            "stock_fin": {"count": 0},
        })
        report = check_catalog_component_quality(
            conn, ["stock_info", "stock_fin"],
        )
        self.assertEqual(report.status, FAILED)
        self.assertIn("empty_table", [issue.code for issue in report.blocking_issues])

    def test_empty_or_unsafe_table_list_is_rejected(self):
        with self.assertRaises(QualityCheckError):
            check_catalog_component_quality(FakeConn({}), [])
        with self.assertRaises(QualityCheckError):
            check_catalog_component_quality(FakeConn({}), ["x; DROP TABLE y"])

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


class BoundedProbeConn:
    """模拟 ClickHouse 元数据与有界日线探针，拒绝全历史聚合。"""

    def __init__(self, *, start_span=None, end_span=None,
                 future_rows=None, recent_missing_keys=None):
        self.start_span = start_span
        self.end_span = end_span
        self.future_rows = list(future_rows or [])
        self.recent_missing_keys = list(recent_missing_keys or [])
        self.calls = []
        self.metadata = {
            "stock_daily": (
                "ReplacingMergeTree", 100,
                "CREATE TABLE default.stock_daily (code String, date DateTime)",
            ),
            "stock_daily_v": (
                "View", None,
                "CREATE VIEW default.stock_daily_v AS SELECT code, date "
                "FROM default.stock_daily GROUP BY code, date",
            ),
            "stock_daily_qfq_v": (
                "View", None,
                "CREATE VIEW default.stock_daily_qfq_v AS SELECT s.code, s.date "
                "FROM default.stock_daily AS s FINAL ASOF INNER JOIN "
                "default.fq_factor AS f ON s.code = f.code",
            ),
            "stock_daily_hfq_v": (
                "View", None,
                "CREATE VIEW default.stock_daily_hfq_v AS SELECT s.code, s.date "
                "FROM default.stock_daily AS s FINAL ASOF INNER JOIN "
                "default.fq_factor AS f ON s.code = f.code",
            ),
            "fq_factor": (
                "ReplacingMergeTree", 10,
                "CREATE TABLE default.fq_factor (code String, date DateTime)",
            ),
        }

    def execute(self, sql, *args, **kwargs):
        self.calls.append(sql)
        if "FROM system.tables" in sql:
            return [
                (name, *self.metadata[name])
                for name in sorted(self.metadata)
            ]
        if sql.startswith("DESCRIBE TABLE"):
            return [(column,) for column in FULL_COLUMNS]
        if "LEFT ANTI JOIN" in sql:
            return self.recent_missing_keys
        if sql.startswith("SELECT date FROM"):
            return self.future_rows
        if sql.startswith("SELECT 1 FROM"):
            return [(1,)]
        if "AS probe_bucket" in sql:
            rows = []
            if self.start_span is not None:
                rows.append(("start", *self.start_span))
            if self.end_span is not None:
                rows.append(("end", *self.end_span))
            if self.future_rows:
                rows.append((
                    "future",
                    min(row[0] for row in self.future_rows),
                    max(row[0] for row in self.future_rows),
                ))
            return rows
        if "min(date), max(date)" in sql and "WHERE date >=" in sql:
            if "toDate('2024-01-01')" in sql:
                return [self.start_span or (None, None)]
            return [self.end_span or (None, None)]

        # 这两个形态在真实视图上会触发全历史 GROUP BY/ASOF JOIN，必须消失。
        if re.match(r"SELECT count\(\) FROM", sql):
            raise AssertionError(f"unbounded row count issued: {sql}")
        if re.match(r"SELECT min\(date\), max\(date\) FROM", sql):
            raise AssertionError(f"unbounded date range issued: {sql}")
        raise AssertionError(f"unexpected SQL: {sql}")


class BoundedQualityProbeTests(SimpleTestCase):
    def test_each_table_uses_one_combined_date_probe_query(self):
        conn = BoundedProbeConn(
            start_span=(date(2024, 1, 2), date(2024, 1, 31)),
            end_span=(date(2024, 12, 2), date(2024, 12, 31)),
        )

        check_dataset_quality(conn, TABLES, START, END)

        combined = [sql for sql in conn.calls if "AS probe_bucket" in sql]
        self.assertEqual(len(combined), len(TABLES))

    def test_quality_uses_backing_row_scale_and_bounded_date_probes(self):
        conn = BoundedProbeConn(
            start_span=(date(2024, 1, 2), date(2024, 1, 31)),
            end_span=(date(2024, 12, 2), date(2024, 12, 31)),
        )

        report = check_dataset_quality(conn, TABLES, START, END)

        self.assertEqual(report.status, PASSED)
        self.assertEqual(report.row_counts, {
            "stock_daily": 100,
            "stock_daily_qfq_v": 100,
            "stock_daily_hfq_v": 100,
        })
        self.assertEqual(report.date_ranges["stock_daily_qfq_v"], {
            "start": "2024-01-02", "end": "2024-12-31",
        })
        self.assertTrue(any("LEFT ANTI JOIN" in sql for sql in conn.calls))

    def test_missing_start_window_blocks(self):
        conn = BoundedProbeConn(
            start_span=None,
            end_span=(date(2024, 12, 2), date(2024, 12, 31)),
        )

        report = check_dataset_quality(conn, TABLES, START, END)

        self.assertEqual(report.status, FAILED)
        self.assertIn(
            "coverage_start_gap",
            [issue.code for issue in report.blocking_issues],
        )

    def test_future_row_probe_blocks(self):
        conn = BoundedProbeConn(
            start_span=(date(2024, 1, 2), date(2024, 1, 31)),
            end_span=(date(2024, 12, 2), date(2024, 12, 31)),
            future_rows=[(datetime(2025, 1, 2),)],
        )

        report = check_dataset_quality(conn, TABLES, START, END)

        self.assertEqual(report.status, FAILED)
        self.assertIn("future_data", [issue.code for issue in report.blocking_issues])

    def test_recent_adjustment_gap_blocks(self):
        conn = BoundedProbeConn(
            start_span=(date(2024, 1, 2), date(2024, 1, 31)),
            end_span=(date(2024, 12, 2), date(2024, 12, 31)),
            recent_missing_keys=[("000001", datetime(2024, 12, 30))],
        )

        report = check_dataset_quality(conn, TABLES, START, END)

        self.assertEqual(report.status, FAILED)
        self.assertIn(
            "adjustment_key_coverage",
            [issue.code for issue in report.blocking_issues],
        )


class CatalogViewDependencyTests(SimpleTestCase):
    def test_cte_and_subquery_aliases_are_not_physical_table_dependencies(self):
        class CatalogConn:
            def execute(self, sql, *args, **kwargs):
                if "FROM system.tables" in sql:
                    return [
                        (
                            "stock_data", "View", None,
                            "CREATE VIEW default.stock_data AS "
                            "WITH latest_daily AS (SELECT code, close FROM default.stock_daily) "
                            "SELECT latest_daily.code FROM latest_daily AS industry "
                            "LEFT JOIN default.fq_factor AS factor ON industry.code = factor.code",
                        ),
                        ("stock_daily", "ReplacingMergeTree", 100, "CREATE TABLE"),
                        ("fq_factor", "ReplacingMergeTree", 10, "CREATE TABLE"),
                    ]
                if sql.startswith("SELECT 1 FROM default.stock_data"):
                    return [(1,)]
                raise RuntimeError(f"unexpected SQL: {sql}")

        report = check_catalog_component_quality(
            CatalogConn(), ["stock_data"], database="default",
        )

        self.assertEqual(report.status, PASSED)
        self.assertEqual(report.row_counts["stock_data"], 100)


class SuspensionAwareAdjustmentKeyTests(SimpleTestCase):
    """数据集发布按 (code, 交易日) 判复权键缺口时，必须先解释确认停牌日。

    全天停牌本就不该有成交/复权行，把它算成「缺数据」会误阻断整批发布；
    反过来，弱证据 StockDailyGap 绝不能当停牌事实放行真实漏洞。
    """

    DAY = date(2024, 12, 31)

    def _report(self, missing, suspension_pairs):
        return run_check(
            healthy_tables(stock_daily_qfq_v={
                "count": 99,
                "recent_missing_keys": missing,
            }),
            suspension_pairs=suspension_pairs,
        )

    def test_confirmed_suspension_day_does_not_block_publish(self):
        missing = [("158078", self.DAY)]
        report = self._report(missing, {("158078", self.DAY.isoformat())})
        self.assertNotIn(
            "adjustment_key_coverage", [i.code for i in report.issues],
        )
        self.assertEqual(report.status, PASSED)

    def test_unexplained_missing_key_still_blocks(self):
        missing = [("158078", self.DAY)]
        report = self._report(missing, {("600000", self.DAY.isoformat())})
        self.assertEqual(report.status, FAILED)
        issue = next(
            i for i in report.blocking_issues
            if i.code == "adjustment_key_coverage"
        )
        self.assertIn("158078@2024-12-31", issue.message)

    def test_explained_rows_do_not_hide_a_later_real_gap(self):
        # 旧实现 SQL LIMIT 5：若前 5 条都是停牌日，真实缺口会被藏起来。
        missing = [(f"{i:06d}", self.DAY) for i in range(6)]
        explained = {(f"{i:06d}", self.DAY.isoformat()) for i in range(5)}
        report = self._report(missing, explained)
        self.assertEqual(report.status, FAILED)
        issue = next(
            i for i in report.blocking_issues
            if i.code == "adjustment_key_coverage"
        )
        self.assertIn("000005@2024-12-31", issue.message)
        self.assertNotIn("000000@", issue.message)


class ConfirmedSuspensionPairLoaderTests(TestCase):
    """loader 只认 CONFIRMED_SOURCES，弱证据与 SQLite 故障都不改变语义。"""

    DAY = date(2026, 11, 5)

    def setUp(self):
        from stocks.models import StockDailyGap, StockSuspension

        StockSuspension.objects.all().delete()
        StockDailyGap.objects.all().delete()
        StockSuspension.objects.create(
            trade_date=self.DAY, market="sz", code="300237",
            name="停牌样本", source=StockSuspension.SOURCE_EASTMONEY_TFP,
        )
        StockDailyGap.objects.create(
            trade_date=self.DAY, market="sh", code="600000",
            evidence="弱证据样本",
        )

    def test_only_confirmed_facts_are_loaded(self):
        pairs = load_confirmed_suspension_pairs(self.DAY, self.DAY)
        self.assertIn(("300237", "2026-11-05"), pairs)
        self.assertNotIn(("600000", "2026-11-05"), pairs)

    def test_window_is_applied(self):
        other = date(2026, 11, 4)
        self.assertEqual(
            load_confirmed_suspension_pairs(other, other), set(),
        )

    def test_sqlite_failure_degrades_to_empty_set(self):
        from stocks.models import StockSuspension

        with patch.object(
            StockSuspension.objects, "filter",
            side_effect=RuntimeError("sqlite down"),
        ):
            self.assertEqual(
                load_confirmed_suspension_pairs(self.DAY, self.DAY), set(),
            )
