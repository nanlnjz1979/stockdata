"""Version-cutoff execution views for immutable dataset releases."""

import re

from django.test import SimpleTestCase

from stocks.dataset_versioned_views import (
    FixedViewError,
    create_fixed_execution_views,
    execution_source_cutoffs,
    execution_view_mappings,
)


STOCK_TABLES = {
    "none": "stock_daily_v",
    "qfq": "stock_daily_qfq_v",
    "hfq": "stock_daily_hfq_v",
}
CUTOFFS = {"fq_factor": "101", "stock_daily": "202"}


class FixedViewConnection:
    def __init__(self, existing=None):
        self.existing = dict(existing or {})
        self.created = {}
        self.queries = []

    def execute(self, sql, params=None):
        normalized = " ".join(sql.split())
        self.queries.append(normalized)
        if normalized.startswith("EXPLAIN SYNTAX "):
            syntax = normalized.removeprefix("EXPLAIN SYNTAX ")
            # Reproduce the stable differences ClickHouse introduces when it
            # renders an otherwise identical SELECT through SHOW CREATE.
            syntax = syntax.replace("OVER ( ", "OVER (")
            syntax = syntax.replace("FROM ( ", "FROM (")
            syntax = syntax.replace(
                "ON (s.code = f.code) AND (s.date >= f.date)",
                "ON s.code = f.code AND s.date >= f.date",
            )
            return [(syntax,)]
        if normalized.startswith("DESCRIBE TABLE default."):
            return [("code", "String"), ("_version", "UInt64")]
        match = re.search(r"FROM default\.([A-Za-z0-9_]+)$", normalized)
        if normalized.startswith("SELECT toString(max(_version))") and match:
            return [(CUTOFFS[match.group(1)],)]
        if normalized.startswith("SELECT as_select FROM system.tables"):
            name = re.search(r"name = '([^']+)'", normalized).group(1)
            value = self.existing.get(name)
            return [(value,)] if value is not None else []
        if normalized.startswith("CREATE VIEW default."):
            name = re.match(r"CREATE VIEW default\.([A-Za-z0-9_]+) AS", normalized).group(1)
            if name in self.existing:
                raise RuntimeError("already exists")
            self.created[name] = normalized.split(" AS ", 1)[1]
            self.existing[name] = self.created[name]
            return []
        raise RuntimeError(f"unexpected SQL: {sql}")


class VersionedViewTests(SimpleTestCase):
    def test_fixed_view_names_expose_dataset_release_and_business_role(self):
        stock = execution_view_mappings(
            dataset_id="cn-stock-daily",
            release_version="2026-10-29-v3",
            tables=STOCK_TABLES,
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=CUTOFFS,
        )["daily"]
        industry = execution_view_mappings(
            dataset_id="cn-sw-industry",
            release_version="2026-10-30-v2",
            tables=None,
            component_tables={"industry": (
                "sw_index_v", "sw_industry_data_v", "sw_industry_stocks_v",
            )},
            backtest_daily_execution=False,
            source_cutoffs={
                "sw_index": "301",
                "sw_industry_data": "302",
                "sw_industry_stocks": "303",
            },
        )["auxiliary"]

        self.assertRegex(stock["none"], r"^qv_cn_stock_daily_2026_10_29_v3_raw_[0-9a-f]{12}$")
        self.assertRegex(stock["qfq"], r"^qv_cn_stock_daily_2026_10_29_v3_qfq_[0-9a-f]{12}$")
        self.assertRegex(stock["hfq"], r"^qv_cn_stock_daily_2026_10_29_v3_hfq_[0-9a-f]{12}$")
        self.assertRegex(
            industry["industryConstituents"],
            r"^qv_cn_sw_industry_2026_10_30_v2_industry_constituents_[0-9a-f]{12}$",
        )
        self.assertRegex(
            industry["industryClassification"],
            r"^qv_cn_sw_industry_2026_10_30_v2_industry_classification_[0-9a-f]{12}$",
        )

    def test_collects_one_cutoff_per_versioned_physical_source(self):
        conn = FixedViewConnection()

        cutoffs = execution_source_cutoffs(
            conn,
            tables=STOCK_TABLES,
            component_tables=None,
            backtest_daily_execution=True,
        )

        self.assertEqual(cutoffs, CUTOFFS)

    def test_daily_views_apply_cutoff_before_deduplication(self):
        conn = FixedViewConnection()

        result = create_fixed_execution_views(
            conn,
            dataset_id="cn-stock-daily",
            release_version="2026-10-30",
            tables=STOCK_TABLES,
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=CUTOFFS,
        )

        self.assertEqual(set(result.execution_mappings["daily"]), {"none", "qfq", "hfq"})
        raw = conn.created[result.execution_mappings["daily"]["none"]]
        hfq = conn.created[result.execution_mappings["daily"]["hfq"]]
        self.assertIn("WHERE _version <= 202 GROUP BY code, date", raw)
        self.assertIn("WHERE _version <= 202 GROUP BY code, date", hfq)
        self.assertIn("WHERE _version <= 101 GROUP BY code, date", hfq)
        # ClickHouse resolves CTE aliases used after ASOF JOIN as database
        # tables (for example default.s). Derived tables keep the aliases in
        # query scope and are the form exercised against the real database.
        self.assertNotIn("WITH", hfq)
        self.assertIn("FROM ( SELECT code, date", hfq)
        self.assertIn(") AS s ASOF INNER JOIN ( SELECT code, date", hfq)
        self.assertIn(") AS f ON s.code = f.code", hfq)
        self.assertNotRegex(hfq, r"FINAL.*WHERE _version")

    def test_auxiliary_roles_use_fixed_tables_and_qwesdk_compatible_columns(self):
        conn = FixedViewConnection()
        components = {"industry": (
            "sw_index_v", "sw_industry_data_v", "sw_industry_stocks_v",
        )}
        cutoffs = {
            "sw_index": "301",
            "sw_industry_data": "302",
            "sw_industry_stocks": "303",
        }

        result = create_fixed_execution_views(
            conn,
            dataset_id="cn-sw-industry",
            release_version="2026-10-30",
            tables=None,
            component_tables=components,
            backtest_daily_execution=False,
            source_cutoffs=cutoffs,
        )

        self.assertEqual(set(result.execution_mappings["auxiliary"]), {
            "industryClassification", "industryConstituents", "industryIndex",
        })
        self.assertEqual(result.execution_mappings["daily"], {})
        index_view = result.execution_mappings["auxiliary"]["industryIndex"]
        self.assertIn("WHERE _version <= 301", conn.created[index_view])

    def test_market_index_view_adds_execution_amount_column(self):
        conn = FixedViewConnection()

        result = create_fixed_execution_views(
            conn,
            dataset_id="cn-index-daily",
            release_version="2026-10-30",
            tables=None,
            component_tables={"timeseries": ("index_daily",)},
            backtest_daily_execution=False,
            source_cutoffs={"index_daily": "401"},
        )

        view = result.execution_mappings["auxiliary"]["marketIndexDaily"]
        self.assertIn("toFloat64(0) AS amount", conn.created[view])

    def test_existing_identical_view_is_reused(self):
        source_cutoffs = {"stock_daily": "202", "fq_factor": "101"}
        mappings = execution_view_mappings(
            dataset_id="cn-stock-daily",
            release_version="2026-10-30",
            tables=STOCK_TABLES,
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=source_cutoffs,
        )
        probe = FixedViewConnection()
        first = create_fixed_execution_views(
            probe,
            dataset_id="cn-stock-daily",
            release_version="2026-10-30",
            tables=STOCK_TABLES,
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=source_cutoffs,
        )
        conn = FixedViewConnection(existing=probe.existing)

        second = create_fixed_execution_views(
            conn,
            dataset_id="cn-stock-daily",
            release_version="2026-10-30",
            tables=STOCK_TABLES,
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=source_cutoffs,
        )

        self.assertEqual(first.execution_mappings, second.execution_mappings)
        self.assertEqual(first.execution_mappings, mappings)
        self.assertEqual(conn.created, {})

    def test_existing_clickhouse_normalized_view_is_reused(self):
        source_cutoffs = {"stock_daily": "202", "fq_factor": "101"}
        probe = FixedViewConnection()
        first = create_fixed_execution_views(
            probe,
            dataset_id="cn-stock-daily",
            release_version="2026-10-30",
            tables=STOCK_TABLES,
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=source_cutoffs,
        )
        qfq_name = first.execution_mappings["daily"]["qfq"]
        generated = probe.created[qfq_name]
        clickhouse_rendered = (
            generated
            .replace("OVER\n    (\n", "OVER (\n")
            .replace("FROM (\n", "FROM (")
            .replace(
                ") AS s\nASOF INNER JOIN (\n",
                ") AS s ASOF INNER JOIN (",
            )
            .replace(
                "ON s.code = f.code AND s.date >= f.date",
                "ON (s.code = f.code) AND (s.date >= f.date)",
            )
        )
        existing = dict(probe.existing)
        existing[qfq_name] = clickhouse_rendered
        conn = FixedViewConnection(existing=existing)

        second = create_fixed_execution_views(
            conn,
            dataset_id="cn-stock-daily",
            release_version="2026-10-30",
            tables=STOCK_TABLES,
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=source_cutoffs,
        )

        self.assertEqual(first.execution_mappings, second.execution_mappings)
        self.assertEqual(conn.created, {})
        self.assertTrue(any(
            query.startswith("EXPLAIN SYNTAX SELECT")
            for query in conn.queries
        ))

    def test_existing_conflicting_view_fails_closed(self):
        name = execution_view_mappings(
            dataset_id="cn-stock-daily",
            release_version="2026-10-30",
            tables=STOCK_TABLES,
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=CUTOFFS,
        )["daily"]["none"]
        conn = FixedViewConnection(existing={name: "SELECT 1"})

        with self.assertRaises(FixedViewError):
            create_fixed_execution_views(
                conn,
                dataset_id="cn-stock-daily",
                release_version="2026-10-30",
                tables=STOCK_TABLES,
                component_tables=None,
                backtest_daily_execution=True,
                source_cutoffs=CUTOFFS,
            )

    def test_cutoff_change_creates_different_view_names(self):
        first = execution_view_mappings(
            dataset_id="cn-stock-daily",
            release_version="2026-10-30",
            tables=STOCK_TABLES,
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=CUTOFFS,
        )
        second = execution_view_mappings(
            dataset_id="cn-stock-daily",
            release_version="2026-10-30-v2",
            tables=STOCK_TABLES,
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs={"fq_factor": "101", "stock_daily": "203"},
        )

        self.assertTrue(set(first["daily"].values()).isdisjoint(second["daily"].values()))
