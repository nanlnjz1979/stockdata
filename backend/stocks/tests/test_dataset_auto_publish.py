"""数据集 Manifest 自动发布测试。

重点验证分类处理：依赖不可用与「已发布」应安静跳过（否则每日任务会产生
无意义的失败记录与告警噪音），而质量不达标必须抛错交由人工介入。
"""

import shutil
import tempfile
import threading
from datetime import date, datetime
from unittest.mock import patch

from django.test import SimpleTestCase

from stocks import dataset_auto_publish as auto_publish_module
from stocks.dataset_auto_publish import (
    AUTO_PUBLISH_DATASETS,
    DEFAULT_TABLES,
    ETF_TABLES,
    FINANCIAL_DATASET_ID,
    FINANCIAL_COVERAGE_TABLES,
    FINANCIAL_DATASET_TABLES,
    STOCK_DIMENSIONS_DATASET_ID,
    STOCK_DIMENSIONS_TABLES,
    _catalog_coverage_end,
    _content_fingerprint,
    _latest_complete_trading_date,
    _manifest_matches_release,
    _source_cutoffs_content_equivalent,
    auto_publish_all,
    auto_publish_dataset,
    auto_publish_job,
    published_dataset_catalog,
)
from stocks.dataset_bundle import REQUIRED_BUNDLE_MEMBERS
from stocks.dataset_manifest import DatasetSpec, build_manifest
from stocks.dataset_publish import (
    VersionAlreadyPublished,
    find_published,
    list_published,
    publish_manifest,
    read_published_bundle,
)
from stocks.dataset_publish_progress import (
    PublishProgressReporter,
    composite_progress_spec,
)
from stocks.dataset_quality import FAILED, PASSED, QualityCheckError, QualityReport
from stocks.manifest_hash import ManifestError
from stocks.tests.bundle_fixture import MEMBER_COVERAGE
from stocks.tests.manifest_fixture_conn import ManifestFixtureConn
from stocks.dataset_versioned_views import (
    base_adjustment_sources,
    base_execution_mappings,
)

LATEST = date(2026, 8, 11)
SOURCE_CUTOFFS = {"fq_factor": "100", "stock_daily": "200"}
ADJUSTMENT_SOURCES = base_adjustment_sources(DEFAULT_TABLES)


def _execution_mappings():
    return base_execution_mappings(
        tables=DEFAULT_TABLES,
        component_tables=None,
        backtest_daily_execution=True,
    )


def _execution_base_names(execution_mappings=None):
    mappings = execution_mappings or _execution_mappings()
    return {
        table
        for section in ("daily", "auxiliary")
        for table in mappings[section].values()
    }


def _structure_names_with_execution_bases(names, execution_mappings=None):
    names = set(names) | _execution_base_names(execution_mappings)
    for source in ADJUSTMENT_SOURCES.values():
        names.update(source.values())
    return sorted(names)


def _structure_objects(structure_names, *, ddl_overrides=None):
    overrides = ddl_overrides or {}
    return [
        {
            "name": name,
            "objectType": "table",
            "engine": "MergeTree",
            "columns": [],
            "ddl": overrides.get(name, f"CREATE TABLE default.{name} (id UInt64) ENGINE=MergeTree"),
            "ddlHash": f"sha256:{name}",
            "semanticRole": "test",
            "pointInTimeSafe": False,
            "limitations": [],
        }
        for name in sorted(structure_names)
    ]


def _structure_catalog(structure_names, *, ddl_overrides=None):
    return {
        "database": "default",
        "objects": _structure_objects(
            structure_names, ddl_overrides=ddl_overrides,
        ),
    }


CATALOG_END = date(2026, 8, 10)


def _catalog_release_manifest(*, source_cutoffs=None):
    cutoffs = dict(source_cutoffs or {"stock_fin": "300"})
    return {
        "schemaVersion": "v2",
        "datasetId": FINANCIAL_DATASET_ID,
        "releaseVersion": LATEST.isoformat(),
        "market": "CN_A_SHARE",
        "storageMode": "current_view",
        "coverage": {"start": "2010-01-01", "end": CATALOG_END.isoformat()},
        "capabilities": {
            "backtestDailyExecution": False,
            "catalogOnly": True,
        },
        "components": {
            "financial": {
                "database": "default",
                "tables": list(FINANCIAL_DATASET_TABLES),
            },
        },
        "executionMappings": {
            "daily": {},
            "auxiliary": {"financialMetrics": "stock_fin"},
        },
        "pointInTime": {
            "financials": False,
            "indexConstituents": False,
        },
        "structureCatalog": _structure_catalog([
            "stock_fin", "stock_fin_v",
        ]),
    }


def _release_manifest(*, release_version=LATEST.isoformat(), structure_names=None,
                      point_in_time=None, ddl_overrides=None,
                      include_execution_bases=True):
    mappings = _execution_mappings()
    names = structure_names or sorted(DEFAULT_TABLES.values())
    if include_execution_bases:
        names = _structure_names_with_execution_bases(names, mappings)
    return {
        "schemaVersion": "v2",
        "datasetId": "cn-stock-daily",
        "releaseVersion": release_version,
        "market": "CN_A_SHARE",
        "storageMode": "current_view",
        "coverage": {"start": "2010-01-01", "end": LATEST.isoformat()},
        "capabilities": {
            "backtestDailyExecution": True,
            "catalogOnly": False,
        },
        "components": {"daily": {"tables": DEFAULT_TABLES}},
        "executionMappings": mappings,
        "pointInTime": point_in_time or {
            "financials": False,
            "indexConstituents": False,
        },
        "structureCatalog": _structure_catalog(
            names, ddl_overrides=ddl_overrides,
        ),
}


class VersionedBaseFixtureMixin:
    """Replace ClickHouse introspection with a deterministic base-table fixture."""

    def setUp(self):
        super().setUp()
        catalog_patcher = patch(
            "stocks.dataset_auto_publish.collect_structure_catalog",
            return_value=_structure_catalog(
                _structure_names_with_execution_bases(DEFAULT_TABLES.values()),
            ),
        )
        catalog_patcher.start()
        self.addCleanup(catalog_patcher.stop)


def _patched(**overrides):
    """返回一组常用 patch，默认模拟正常可用环境。"""
    base = {
        "get_conn": patch("db.db_pool.get_conn", return_value=object()),
        "put_conn": patch("db.db_pool.put_conn"),
    }
    base.update(overrides)
    return base


class LatestCompleteTradingDateTests(SimpleTestCase):
    """取「最新完整交易日」须排除工作日投影区（数据源未覆盖、不可判定）。"""

    def test_excludes_projected_days(self):
        calendar = {date(2026, 9, 30): True, date(2026, 12, 31): True}
        with patch("stocks.trading_calendar.get_published_calendar",
                   return_value=calendar), \
             patch("stocks.trading_calendar.get_projected_days",
                   return_value={date(2026, 12, 31)}):
            self.assertEqual(_latest_complete_trading_date(None), date(2026, 9, 30))

    def test_none_when_only_projected_open_days(self):
        calendar = {date(2026, 12, 31): True}
        with patch("stocks.trading_calendar.get_published_calendar",
                   return_value=calendar), \
             patch("stocks.trading_calendar.get_projected_days",
                   return_value={date(2026, 12, 31)}):
            self.assertIsNone(_latest_complete_trading_date(None))

    def test_empty_calendar_returns_none(self):
        with patch("stocks.trading_calendar.get_published_calendar",
                   return_value={}):
            self.assertIsNone(_latest_complete_trading_date(None))

    def test_future_open_days_are_ignored(self):
        # akshare 年历含未来日期：版本号不能发成 2026-12-31
        calendar = {date(2026, 9, 30): True, date(2099, 12, 31): True}
        with patch("stocks.trading_calendar.get_published_calendar",
                   return_value=calendar), \
             patch("stocks.trading_calendar.get_projected_days", return_value=set()):
            self.assertEqual(_latest_complete_trading_date(None), date(2026, 9, 30))

    def test_partial_latest_market_day_falls_back_to_previous_complete_day(self):
        class Connection:
            def execute(self, sql, params=None):
                return [
                    (date(2026, 10, 29), 10),
                    (date(2026, 10, 28), 4953),
                    (date(2026, 10, 27), 4953),
                ]

        calendar = {date(2026, 10, 28): True, date(2026, 10, 29): True}
        with patch("stocks.trading_calendar.get_published_calendar",
                   return_value=calendar), \
             patch("stocks.trading_calendar.get_projected_days", return_value=set()):
            self.assertEqual(
                _latest_complete_trading_date(
                    Connection(), tables={"none": "stock_daily_v"}),
                date(2026, 10, 28),
            )


class CatalogCoverageEndTests(SimpleTestCase):
    """目录型数据集的 coverage.end 必须来自业务日期，而非交易日历投影。"""

    def test_uses_oldest_component_latest_date_as_common_end(self):
        class Connection:
            def execute(self, sql, params=None):
                if "stock_daily" in sql:
                    return [(date(2026, 10, 28),)]
                if "stock_fin" in sql:
                    return [(date(2026, 9, 30),)]
                return [(None,)]

        self.assertEqual(
            _catalog_coverage_end(
                Connection(), ("stock_daily", "stock_fin")),
            date(2026, 9, 30),
        )

    def test_rejects_empty_coverage_component(self):
        class Connection:
            def execute(self, sql, params=None):
                return [(None,)]

        with self.assertRaises(QualityCheckError):
            _catalog_coverage_end(Connection(), ("stock_fin",))

    def test_financial_coverage_can_use_visible_date_instead_of_report_period(self):
        """财务终点要看“最近一期从哪天起可用”，不能拿报告期冒充。"""
        class Connection:
            query = ""

            def execute(self, sql, params=None):
                self.query = sql
                return [(date(2026, 10, 30),)]

        connection = Connection()

        self.assertEqual(
            _catalog_coverage_end(
                connection, ("stock_fin",), column="visible_date"),
            date(2026, 10, 30),
        )
        self.assertIn("max(visible_date)", connection.query)


def _matches(manifest, *, current_structure_catalog=None,
             point_in_time=None):
    return _manifest_matches_release(
        manifest,
        current_structure_catalog=current_structure_catalog or manifest["structureCatalog"],
        dataset_id="cn-stock-daily",
        release_version=LATEST.isoformat(),
        tables=DEFAULT_TABLES,
        coverage_start=date(2010, 1, 1),
        coverage_end=LATEST,
        market="CN_A_SHARE",
        component_tables=None,
        backtest_daily_execution=True,
        execution_mappings=_execution_mappings(),
        point_in_time=point_in_time,
    )


class ManifestReuseTests(SimpleTestCase):
    def test_accepts_current_view_daily_manifest_without_versioned_base_sources(self):
        # adjustmentSources 是 versioned_base 专属字段。current_view 的执行映射
        # 已经指向滚动视图，不能因为这个可选字段缺失而每次重复发布 v2、v3……
        manifest = _release_manifest()
        self.assertNotIn("adjustmentSources", manifest)
        self.assertTrue(_matches(manifest))

    def test_accepts_full_structure_catalog_with_unowned_objects(self):
        manifest = _release_manifest(structure_names=[
            *DEFAULT_TABLES.values(), "stock_daily", "fq_factor", "stock_fin",
        ])
        self.assertTrue(_matches(manifest))

    def test_rejects_structure_catalog_missing_component(self):
        manifest = _release_manifest(structure_names=[
            "stock_daily_v", "stock_daily_qfq_v", "stock_daily", "fq_factor",
        ])
        self.assertFalse(_matches(manifest))

    def test_accepts_exact_structure_catalog(self):
        self.assertTrue(_matches(_release_manifest()))

    def test_rejects_manifest_with_stale_point_in_time_flags(self):
        manifest = _release_manifest(point_in_time={
            "financials": False,
            "indexConstituents": False,
        })
        self.assertFalse(_matches(
            manifest,
            point_in_time={"financials": True, "indexConstituents": False},
        ))

    def test_rejects_new_persistent_object_after_release(self):
        manifest = _release_manifest()
        current = _structure_catalog([
            *_structure_names_with_execution_bases(DEFAULT_TABLES.values()),
            "stock_fin",
        ])
        self.assertFalse(_matches(manifest, current_structure_catalog=current))

    def test_rejects_persistent_object_ddl_change(self):
        manifest = _release_manifest()
        current = _structure_catalog(
            _structure_names_with_execution_bases(DEFAULT_TABLES.values()),
            ddl_overrides={
                "stock_daily": "CREATE TABLE default.stock_daily (id String) ENGINE=MergeTree",
            },
        )
        self.assertFalse(_matches(manifest, current_structure_catalog=current))

    def test_ignores_unrelated_execution_view_churn_for_reuse(self):
        manifest = _release_manifest()
        current = _structure_catalog([
            *_structure_names_with_execution_bases(DEFAULT_TABLES.values()),
            "qv_abc_stock_daily_v",
            "qv_def_other_dataset",
        ])
        self.assertTrue(_matches(manifest, current_structure_catalog=current))

    def test_rejects_manifest_missing_an_execution_base_table(self):
        manifest = _release_manifest(
            structure_names=DEFAULT_TABLES.values(),
            include_execution_bases=False,
        )
        self.assertFalse(_matches(manifest))

    def test_rejects_current_catalog_missing_an_execution_base_table(self):
        manifest = _release_manifest()
        current = _structure_catalog([
            *DEFAULT_TABLES.values(),
            "stock_daily",
        ])
        self.assertFalse(_matches(manifest, current_structure_catalog=current))


class SourceContentEquivalenceTests(SimpleTestCase):
    class Connection:
        def __init__(self, responses):
            self.responses = iter(responses)
            self.queries = []

        def execute(self, sql, params=None):
            self.queries.append(sql)
            response = next(self.responses)
            if isinstance(response, Exception):
                raise response
            return response

    def test_same_fingerprint_at_different_cutoffs_is_equivalent(self):
        conn = self.Connection([[(2, "ABC")], [(2, "ABC")]])

        self.assertTrue(_source_cutoffs_content_equivalent(
            conn,
            {"stock_daily": "100"},
            {"stock_daily": "200"},
        ))

    def test_changed_fingerprint_at_different_cutoffs_is_not_equivalent(self):
        conn = self.Connection([[(2, "ABC")], [(2, "DEF")]])

        self.assertFalse(_source_cutoffs_content_equivalent(
            conn,
            {"stock_daily": "100"},
            {"stock_daily": "200"},
        ))

    def test_fingerprint_failure_is_not_equivalent(self):
        conn = self.Connection([[(2, "ABC")], RuntimeError("query failed")])

        self.assertFalse(_source_cutoffs_content_equivalent(
            conn,
            {"stock_daily": "100"},
            {"stock_daily": "200"},
        ))

    def test_empty_fingerprint_is_not_equivalent(self):
        conn = self.Connection([[(0, "ABC")], [(0, "ABC")]])

        self.assertFalse(_source_cutoffs_content_equivalent(
            conn,
            {"stock_daily": "100"},
            {"stock_daily": "200"},
        ))

    def test_any_changed_source_makes_the_release_different(self):
        conn = self.Connection([
            [(2, "DAILY")], [(2, "DAILY")],
            [(2, "FACTOR")], [(2, "CHANGED")],
        ])

        self.assertFalse(_source_cutoffs_content_equivalent(
            conn,
            {"fq_factor": "100", "stock_daily": "100"},
            {"fq_factor": "200", "stock_daily": "200"},
        ))

    def test_unknown_source_is_not_equivalent(self):
        conn = self.Connection([])

        self.assertFalse(_source_cutoffs_content_equivalent(
            conn,
            {"unknown_source": "100"},
            {"unknown_source": "200"},
        ))
        self.assertEqual(conn.queries, [])

    def test_industry_fingerprint_uses_execution_grouping_key(self):
        conn = self.Connection([[(1, "ABC")]])

        _content_fingerprint(conn, "sw_industry_data", "200")

        query = conn.queries[0]
        self.assertIn("LIMIT 1 BY `industry_code`", query)
        self.assertNotIn("LIMIT 1 BY `industry_code`, `timestamp`", query)


class SkipPathTests(VersionedBaseFixtureMixin, SimpleTestCase):
    """应安静跳过的情形——不抛异常。"""

    def test_clickhouse_unavailable_skips(self):
        with patch("db.db_pool.get_conn", side_effect=RuntimeError("CH down")):
            result = auto_publish_dataset()
        self.assertEqual(result["status"], "skipped")
        self.assertIn("无法连接", result["reason"])

    def test_calendar_unavailable_skips(self):
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   side_effect=RuntimeError("no calendar")):
            result = auto_publish_dataset()
        self.assertEqual(result["status"], "skipped")
        self.assertIn("交易日历", result["reason"])

    def test_empty_calendar_skips(self):
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=None):
            result = auto_publish_dataset()
        self.assertEqual(result["status"], "skipped")
        self.assertIn("无已发布快照", result["reason"])

    def test_already_published_continues_remote_sync(self):
        record = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11",
            "manifest_hash": "sha256:abc", "manifest_path": "/tmp/m.json",
        })()
        manifest = _release_manifest()
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.find_published", return_value=record), \
             patch("stocks.dataset_auto_publish.read_published_manifest", return_value=manifest), \
             patch("stocks.dataset_auto_publish.check_dataset_quality") as quality, \
             patch("stocks.dataset_auto_publish.publish_manifest") as publish, \
             patch("stocks.dataset_auto_publish.sync_manifest",
                   return_value={"status": "blocked", "reason": "no credentials"}) as sync:
            result = auto_publish_dataset()
        self.assertEqual(result["status"], "blocked")
        self.assertEqual(result["localStatus"], "published")
        self.assertEqual(result["version"], "2026-08-11")
        self.assertEqual(result["registration"]["status"], "blocked")
        sync.assert_called_once_with(manifest)
        quality.assert_not_called()
        publish.assert_not_called()

    def test_already_published_and_helix_ready_is_unchanged(self):
        record = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11",
            "manifest_hash": "sha256:abc", "manifest_path": "/tmp/m.json",
        })()
        manifest = _release_manifest()
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.find_published", return_value=record), \
             patch("stocks.dataset_auto_publish.read_published_manifest", return_value=manifest), \
             patch("stocks.dataset_auto_publish.check_dataset_quality") as quality, \
             patch("stocks.dataset_auto_publish.publish_manifest") as publish, \
             patch("stocks.dataset_auto_publish.sync_manifest",
                   return_value={"status": "already_published"}) as sync:
            result = auto_publish_dataset()

        self.assertEqual(result["status"], "unchanged")
        self.assertEqual(result["localStatus"], "published")
        sync.assert_called_once_with(manifest)
        quality.assert_not_called()
        publish.assert_not_called()

    def test_invalid_existing_manifest_does_not_block_next_revision(self):
        invalid = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11",
            "manifest_hash": "sha256:bad", "manifest_path": "/tmp/bad.json",
        })()
        revision = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11-v2",
            "manifest_hash": "sha256:v2", "manifest_path": "/tmp/v2.json",
        })()
        captured = {}

        def fake_build(conn, spec, **kwargs):
            captured["spec"] = spec
            return {"m": 2}

        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.find_published",
                   side_effect=[invalid, None]), \
             patch("stocks.dataset_auto_publish.read_published_manifest",
                   side_effect=[ManifestError("invalid old manifest"), {"m": 2}]), \
             patch("stocks.dataset_auto_publish.check_dataset_quality",
                   return_value=QualityReport(status=PASSED, issues=[])), \
             patch("stocks.dataset_auto_publish.build_manifest", side_effect=fake_build), \
             patch("stocks.dataset_auto_publish.publish_manifest", return_value=revision), \
             patch("stocks.dataset_auto_publish.sync_manifest",
                   return_value={"status": "blocked"}):
            result = auto_publish_dataset()

        self.assertEqual(captured["spec"].release_version, "2026-08-11-v2")
        self.assertEqual(result["version"], "2026-08-11-v2")

    def test_same_day_v1_is_migrated_to_new_v2_version(self):
        v1 = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11",
            "manifest_hash": "sha256:v1", "manifest_path": "/tmp/v1.json",
        })()
        v2 = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11-v2",
            "manifest_hash": "sha256:v2", "manifest_path": "/tmp/v2.json",
        })()
        captured = {}

        def fake_build(conn, spec, **kwargs):
            captured["spec"] = spec
            return {"m": 2}

        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.find_published",
                   side_effect=[v1, None]), \
             patch("stocks.dataset_auto_publish.read_published_manifest",
                   return_value={"schemaVersion": "v1"}), \
             patch("stocks.dataset_auto_publish.check_dataset_quality",
                   return_value=QualityReport(status=PASSED, issues=[])), \
             patch("stocks.dataset_auto_publish.build_manifest", side_effect=fake_build), \
             patch("stocks.dataset_auto_publish.publish_manifest", return_value=v2), \
             patch("stocks.dataset_auto_publish.sync_manifest",
                   return_value={"status": "blocked"}):
            result = auto_publish_dataset()

        self.assertEqual(captured["spec"].release_version, "2026-08-11-v2")
        self.assertEqual(result["version"], "2026-08-11-v2")

    def test_existing_same_day_v2_suffix_is_not_overwritten(self):
        v1 = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11",
            "manifest_hash": "sha256:v1", "manifest_path": "/tmp/v1.json",
        })()
        v2 = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11-v2",
            "manifest_hash": "sha256:v2", "manifest_path": "/tmp/v2.json",
        })()
        manifests = [
            {"schemaVersion": "v1"},
            _release_manifest(release_version="2026-08-11-v2"),
        ]
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.find_published",
                   side_effect=[v1, v2]), \
             patch("stocks.dataset_auto_publish.read_published_manifest",
                   side_effect=manifests), \
             patch("stocks.dataset_auto_publish.publish_manifest") as publish, \
             patch("stocks.dataset_auto_publish.sync_manifest",
                   return_value={"status": "blocked"}):
            result = auto_publish_dataset()

        self.assertEqual(result["version"], "2026-08-11-v2")
        self.assertEqual(result["manifestHash"], "sha256:v2")

    def test_stale_same_day_v2_is_migrated_to_v3(self):
        v1 = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11",
            "manifest_hash": "sha256:v1", "manifest_path": "/tmp/v1.json",
        })()
        stale_v2 = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11-v2",
            "manifest_hash": "sha256:v2", "manifest_path": "/tmp/v2.json",
        })()
        v3 = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11-v3",
            "manifest_hash": "sha256:v3", "manifest_path": "/tmp/v3.json",
        })()
        stale_manifest = {
            "schemaVersion": "v2",
            "datasetId": "cn-stock-daily",
            "releaseVersion": "2026-08-11-v2",
            "market": "CN_A_SHARE",
            "storageMode": "current_view",
            "coverage": {"start": "2010-01-01", "end": "2026-08-11"},
            "capabilities": {
                "backtestDailyExecution": True,
                "catalogOnly": False,
            },
            "components": {
                "daily": {
                    "tables": {
                        "none": "stock_daily",
                        "qfq": "stock_daily_qfq_v",
                        "hfq": "stock_daily_hfq_v",
                    },
                },
            },
        }
        captured = {}

        def fake_build(conn, spec, **kwargs):
            captured["spec"] = spec
            return {"m": 3}

        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.find_published",
                   side_effect=[v1, stale_v2, None]), \
             patch("stocks.dataset_auto_publish.read_published_manifest",
                   side_effect=[
                       {"schemaVersion": "v1"},
                       stale_manifest,
                       {"m": 3},
                   ]), \
             patch("stocks.dataset_auto_publish.check_dataset_quality",
                   return_value=QualityReport(status=PASSED, issues=[])), \
             patch("stocks.dataset_auto_publish.build_manifest", side_effect=fake_build), \
             patch("stocks.dataset_auto_publish.publish_manifest", return_value=v3), \
             patch("stocks.dataset_auto_publish.sync_manifest",
                   return_value={"status": "blocked"}):
            result = auto_publish_dataset()

        self.assertEqual(captured["spec"].release_version, "2026-08-11-v3")
        self.assertEqual(result["version"], "2026-08-11-v3")

    def test_concurrent_publish_skips(self):
        # 另一进程刚发布同版本 -> 视为跳过而非失败
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.check_dataset_quality",
                   return_value=QualityReport(status=PASSED, issues=[])), \
             patch("stocks.dataset_auto_publish.build_manifest", return_value={}), \
             patch("stocks.dataset_auto_publish.publish_manifest",
                   side_effect=VersionAlreadyPublished("已发布")), \
             patch("stocks.dataset_auto_publish.find_published",
                   side_effect=[None, type("R", (), {
                       "dataset_id": "cn-stock-daily", "version": "2026-08-11",
                       "manifest_hash": "sha256:abc", "manifest_path": "/tmp/m.json",
                   })()]), \
             patch("stocks.dataset_auto_publish.read_published_manifest", return_value={}), \
             patch("stocks.dataset_auto_publish.sync_manifest",
                   return_value={"status": "published"}):
            result = auto_publish_dataset()
        self.assertEqual(result["status"], "published")


class FailurePathTests(VersionedBaseFixtureMixin, SimpleTestCase):
    """质量不达标必须抛错——定时任务无人值守，坏数据不能进链路。"""

    def _run_with_quality(self, report):
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.find_published", return_value=None), \
             patch("stocks.dataset_auto_publish.check_dataset_quality",
                   return_value=report):
            return auto_publish_dataset()

    def test_failed_quality_raises(self):
        report = QualityReport(status=FAILED, issues=[], row_counts={}, date_ranges={})
        with self.assertRaises(QualityCheckError):
            self._run_with_quality(report)

    def test_no_force_publish_switch(self):
        # 自动发布不提供 allow_failed 之类的强制开关
        import inspect
        sig = inspect.signature(auto_publish_dataset)
        self.assertNotIn("allow_failed", sig.parameters)


class SuccessPathTests(VersionedBaseFixtureMixin, SimpleTestCase):
    def test_publish_is_not_blocked_by_missing_history_tables(self):
        """不再有「执行源不可重放」这道门禁。

        这道门禁要求每个 ReplacingMergeTree 源表配套 *_history 历史表与双写
        物化视图，而这套表从未建过（ClickHouse 0 张、建表脚本 0 处），结果
        6 个数据集全部 blocked、发布链路整条卡死。改为只记录表名、日期与 hash。
        """
        captured = {}

        def fake_build(conn, spec, **kwargs):
            captured["spec"] = spec
            return {"m": 1}

        record = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11",
            "manifest_hash": "sha256:abc", "manifest_path": "/tmp/m.json",
        })()
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.find_published", return_value=None), \
             patch("stocks.dataset_auto_publish.check_dataset_quality",
                   return_value=QualityReport(status=PASSED, issues=[])), \
             patch("stocks.dataset_auto_publish.build_manifest", side_effect=fake_build), \
             patch("stocks.dataset_auto_publish.publish_manifest", return_value=record), \
             patch("stocks.dataset_auto_publish.read_published_manifest",
                   return_value={"m": 1}), \
             patch("stocks.dataset_auto_publish.sync_manifest",
                   return_value={"status": "published"}):
            result = auto_publish_dataset()

        self.assertEqual(result["status"], "published")
        self.assertNotEqual(result["status"], "blocked")

    def test_new_release_maps_execution_roles_to_base_tables(self):
        """执行角色直接映射到物理基表，不再指向 *_history 表。

        不做版本冻结后，回测读当前滚动视图；executionMappings 只负责告诉
        Helix「哪个角色用哪张表」。
        """
        captured = {}

        def fake_build(conn, spec, **kwargs):
            captured["spec"] = spec
            return {"m": 1}

        record = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11",
            "manifest_hash": "sha256:abc", "manifest_path": "/tmp/m.json",
        })()
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.find_published", return_value=None), \
             patch("stocks.dataset_auto_publish.check_dataset_quality",
                   return_value=QualityReport(status=PASSED, issues=[])), \
             patch("stocks.dataset_auto_publish.build_manifest", side_effect=fake_build), \
             patch("stocks.dataset_auto_publish.publish_manifest", return_value=record), \
             patch("stocks.dataset_auto_publish.read_published_manifest",
                   return_value={"m": 1}), \
             patch("stocks.dataset_auto_publish.sync_manifest",
                   return_value={"status": "published"}):
            result = auto_publish_dataset()

        self.assertEqual(result["status"], "published")
        spec = captured["spec"]
        self.assertEqual(spec.storage_mode, "current_view")
        self.assertIsNone(spec.source_cutoffs)
        self.assertEqual(
            spec.execution_mappings,
            base_execution_mappings(
                tables=DEFAULT_TABLES,
                component_tables=None,
                backtest_daily_execution=True,
            ),
        )
        self.assertEqual(spec.adjustment_sources, ADJUSTMENT_SOURCES)

    def test_publishes_new_version(self):
        record = type("R", (), {
            "dataset_id": "cn-stock-daily", "version": "2026-08-11",
            "manifest_hash": "sha256:abc", "manifest_path": "/tmp/m.json",
        })()
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.find_published", return_value=None), \
             patch("stocks.dataset_auto_publish.check_dataset_quality",
                   return_value=QualityReport(status=PASSED, issues=[])), \
             patch("stocks.dataset_auto_publish.build_manifest", return_value={"m": 1}), \
             patch("stocks.dataset_auto_publish.publish_manifest", return_value=record), \
             patch("stocks.dataset_auto_publish.read_published_manifest", return_value={"m": 1}), \
             patch("stocks.dataset_auto_publish.sync_manifest",
                   return_value={"status": "published"}):
            result = auto_publish_dataset()

        self.assertEqual(result["status"], "published")
        self.assertEqual(result["version"], "2026-08-11")
        self.assertEqual(result["manifestHash"], "sha256:abc")
        self.assertEqual(result["registration"]["status"], "published")

    def test_uses_versioned_base_storage_mode_without_release_views(self):
        # 契约直接冻结物理基表；发布不应再生成或引用 qv_* 视图。
        captured = {}

        def fake_build(conn, spec, **kwargs):
            captured["spec"] = spec
            return {}

        record = type("R", (), {
            "dataset_id": "d", "version": "v",
            "manifest_hash": "sha256:x", "manifest_path": "/tmp/m.json",
        })()
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.find_published", return_value=None), \
             patch("stocks.dataset_auto_publish.check_dataset_quality",
                   return_value=QualityReport(status=PASSED, issues=[])), \
             patch("stocks.dataset_auto_publish.build_manifest", side_effect=fake_build), \
             patch("stocks.dataset_auto_publish.publish_manifest", return_value=record), \
             patch("stocks.dataset_auto_publish.read_published_manifest", return_value={}), \
             patch("stocks.dataset_auto_publish.sync_manifest", return_value={"status": "blocked"}):
            auto_publish_dataset()

        self.assertEqual(captured["spec"].storage_mode, "current_view")
        self.assertIsNone(captured["spec"].source_cutoffs)
        self.assertEqual(
            captured["spec"].execution_mappings,
            _execution_mappings(),
        )
        self.assertEqual(captured["spec"].adjustment_sources, ADJUSTMENT_SOURCES)
        self.assertFalse(any(
            table.startswith("qv_")
            for values in captured["spec"].execution_mappings.values()
            for table in values.values()
        ))
        self.assertEqual(captured["spec"].coverage_end, LATEST)
        self.assertEqual(captured["spec"].tables, DEFAULT_TABLES)

    def test_catalog_only_dataset_uses_catalog_quality_gate(self):
        captured = {}

        def fake_build(conn, spec, **kwargs):
            captured["spec"] = spec
            return {"m": 1}

        record = type("R", (), {
            "dataset_id": FINANCIAL_DATASET_ID, "version": "2026-08-11",
            "manifest_hash": "sha256:fin", "manifest_path": "/tmp/fin.json",
        })()
        report = QualityReport(status=PASSED, issues=[], row_counts={"stock_fin": 10})
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish._catalog_coverage_end",
                   return_value=date(2026, 8, 10)) as coverage_end, \
             patch("stocks.dataset_auto_publish.find_published", return_value=None), \
             patch("stocks.dataset_auto_publish.check_catalog_component_quality",
                   return_value=report) as quality, \
             patch("stocks.dataset_auto_publish.check_dataset_quality") as daily_quality, \
             patch("stocks.dataset_auto_publish.build_manifest", side_effect=fake_build), \
             patch("stocks.dataset_auto_publish.publish_manifest", return_value=record), \
             patch("stocks.dataset_auto_publish.read_published_manifest", return_value={"m": 1}), \
             patch("stocks.dataset_auto_publish.sync_manifest", return_value={"status": "published"}):
            result = auto_publish_dataset(
                dataset_id=FINANCIAL_DATASET_ID,
                component_tables={"financial": FINANCIAL_DATASET_TABLES},
                coverage_end_tables=FINANCIAL_COVERAGE_TABLES,
                backtest_daily_execution=False,
            )

        self.assertEqual(result["status"], "published")
        self.assertIsNone(captured["spec"].tables)
        self.assertEqual(captured["spec"].component_tables,
                         {"financial": FINANCIAL_DATASET_TABLES})
        self.assertEqual(captured["spec"].coverage_end, date(2026, 8, 10))
        self.assertFalse(captured["spec"].backtest_daily_execution)
        self.assertEqual(captured["spec"].storage_mode, "current_view")
        self.assertIsNone(captured["spec"].source_cutoffs)
        self.assertEqual(
            captured["spec"].execution_mappings,
            {"daily": {}, "auxiliary": {"financialMetrics": "stock_fin"}},
        )
        self.assertIsNone(
            captured["spec"].component_source_cutoffs,
        )
        coverage_end.assert_called_once()
        quality.assert_called_once()
        daily_quality.assert_not_called()

    def test_dimensions_catalog_only_release_has_no_execution_sources(self):
        captured = {}

        def fake_build(conn, spec, **kwargs):
            captured["spec"] = spec
            return {"m": 1}

        record = type("R", (), {
            "dataset_id": STOCK_DIMENSIONS_DATASET_ID, "version": "2026-08-11",
            "manifest_hash": "sha256:dimensions", "manifest_path": "/tmp/dimensions.json",
        })()
        report = QualityReport(status=PASSED, issues=[], row_counts={})
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish._catalog_coverage_end",
                   return_value=date(2026, 8, 10)), \
             patch("stocks.dataset_auto_publish.find_published", return_value=None), \
             patch("stocks.dataset_auto_publish.check_catalog_component_quality",
                   return_value=report), \
             patch("stocks.dataset_auto_publish.build_manifest", side_effect=fake_build), \
             patch("stocks.dataset_auto_publish.publish_manifest", return_value=record), \
             patch("stocks.dataset_auto_publish.read_published_manifest", return_value={"m": 1}), \
             patch("stocks.dataset_auto_publish.sync_manifest", return_value={"status": "published"}):
            result = auto_publish_dataset(
                dataset_id=STOCK_DIMENSIONS_DATASET_ID,
                component_tables={"dimensions": STOCK_DIMENSIONS_TABLES},
                coverage_end_tables=("stock_daily", "fq_factor", "etf_fq_factor"),
                backtest_daily_execution=False,
            )

        self.assertEqual(result["status"], "published")
        spec = captured["spec"]
        self.assertEqual(spec.component_tables, {"dimensions": STOCK_DIMENSIONS_TABLES})
        self.assertIsNone(spec.source_cutoffs)
        self.assertEqual(
            spec.execution_mappings,
            {"daily": {}, "auxiliary": {}},
        )


class JobWrapperTests(SimpleTestCase):
    """调度器入口：异常不外抛，避免产生失败记录噪音。"""

    def setUp(self):
        super().setUp()
        for patcher in (
            patch("db.db_pool.get_conn", return_value=object()),
            patch("db.db_pool.put_conn"),
            patch(
                "stocks.dataset_auto_publish.collect_structure_catalog",
                return_value={"database": "default", "objects": []},
            ),
            # 组合发布有自己的测试类；这里隔离它，避免 object() 假连接
            # 让叶子数据集的结果被派生步骤改判为失败。
            patch(
                "stocks.dataset_auto_publish.publish_composite_dataset",
                return_value={"status": "skipped", "reason": "组合测试桩"},
            ),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_returns_string_on_success(self):
        with patch("stocks.dataset_auto_publish.auto_publish_dataset",
                   return_value={"status": "published", "version": "2026-08-11"}):
            result = auto_publish_job()
        self.assertIn("published", result)
        self.assertIn("2026-08-11", result)

    def test_returns_string_on_skip(self):
        with patch("stocks.dataset_auto_publish.auto_publish_dataset",
                   return_value={"status": "skipped", "reason": "日历不可用"}):
            result = auto_publish_job()
        self.assertIn("skipped", result)

    def test_swallows_exception(self):
        with patch("stocks.dataset_auto_publish.auto_publish_dataset",
                   side_effect=RuntimeError("boom")):
            result = auto_publish_job()   # 不应抛错
        self.assertIn("failed", result)

    def test_reports_blocked_registration_as_failure(self):
        with patch("stocks.dataset_auto_publish.auto_publish_dataset",
                   return_value={"status": "blocked", "reason": "no credentials"}):
            result = auto_publish_job()
        self.assertIn("failed", result)
        self.assertIn("blocked", result)

    def test_reports_conflict_registration_as_failure(self):
        with patch("stocks.dataset_auto_publish.auto_publish_dataset",
                   return_value={"status": "conflict", "reason": "hash mismatch"}):
            result = auto_publish_job()
        self.assertIn("failed", result)
        self.assertIn("conflict", result)

    def test_target_dataset_filter_runs_only_requested_dataset(self):
        with patch("stocks.dataset_auto_publish.auto_publish_dataset",
                   return_value={"status": "unchanged", "version": "2026-11-04"}) as publish:
            result = auto_publish_job(dataset_ids=["cn-etf-daily"])

        self.assertIn("cn-etf-daily=unchanged", result)
        self.assertEqual(
            [call.kwargs["dataset_id"] for call in publish.call_args_list],
            ["cn-etf-daily"],
        )


class MultiDatasetTests(SimpleTestCase):
    """所有 ClickHouse 数据域分别发布，互不阻断。"""

    def test_dataset_registry_contains_all_data_domains(self):
        ids = [item["dataset_id"] for item in AUTO_PUBLISH_DATASETS]
        self.assertEqual(ids, [
            "cn-stock-daily", "cn-etf-daily", "cn-stock-dimensions",
            "cn-sw-industry", "cn-sw-congestion", "cn-index-daily",
            "cn-stock-financials",
        ])
        etf = next(item for item in AUTO_PUBLISH_DATASETS if item["dataset_id"] == "cn-etf-daily")
        # ETF 有独立的复权因子表，qfq/hfq 指向各自的视图
        self.assertEqual(etf["tables"], {
            "none": "etf_daily_v",
            "qfq": "etf_daily_qfq_v",
            "hfq": "etf_daily_hfq_v",
        })
        # 与真实 etf_daily min(date)=2016-11-10 对齐（7 天容差内），
        # 旧值 2016-10-31 比真实数据早 10 天，会被 coverage_start_gap 阻断。
        self.assertEqual(etf["coverage_start"], date(2016, 11, 9))
        self.assertTrue(etf["skip_when_empty"])
        self.assertEqual(ETF_TABLES, etf["tables"])
        execution_ids = {
            item["dataset_id"] for item in AUTO_PUBLISH_DATASETS
            if item["backtest_daily_execution"]
        }
        self.assertEqual(execution_ids, {"cn-stock-daily", "cn-etf-daily"})

    def test_each_domain_declares_its_point_in_time_contract(self):
        pit_by_dataset = {
            item["dataset_id"]: item["point_in_time"]
            for item in AUTO_PUBLISH_DATASETS
        }
        self.assertEqual(pit_by_dataset, {
            "cn-stock-daily": {
                "financials": False,
                "indexConstituents": False,
            },
            "cn-etf-daily": {
                "financials": False,
                "indexConstituents": False,
            },
            "cn-stock-dimensions": {
                "financials": False,
                "indexConstituents": False,
            },
            "cn-sw-industry": {
                "financials": False,
                "indexConstituents": False,
            },
            "cn-sw-congestion": {
                "financials": False,
                "indexConstituents": False,
            },
            "cn-index-daily": {
                "financials": False,
                "indexConstituents": False,
            },
            "cn-stock-financials": {
                "financials": True,
                "indexConstituents": False,
            },
        })

    def test_one_failure_does_not_block_the_other(self):
        def fake(dataset_id, **kwargs):
            if dataset_id == "cn-stock-daily":
                return {"status": "published", "version": "2026-10-19"}
            raise RuntimeError("etf quality failed")

        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish.collect_structure_catalog",
                   return_value={"objects": []}), \
             patch("stocks.dataset_auto_publish.publish_composite_dataset",
                   return_value={"status": "skipped", "reason": "组合测试桩"}), \
             patch("stocks.dataset_auto_publish.auto_publish_dataset", side_effect=fake):
            results = auto_publish_all()

        self.assertEqual(results["cn-stock-daily"]["status"], "published")
        self.assertEqual(results["cn-etf-daily"]["status"], "failed")

    def test_all_datasets_reuse_one_structure_catalog_snapshot(self):
        catalog = {"database": "default", "objects": []}
        seen = []

        def fake(dataset_id, **kwargs):
            seen.append(kwargs.get("structure_catalog"))
            return {"status": "unchanged", "version": "2026-11-04"}

        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish.collect_structure_catalog",
                   return_value=catalog) as collect, \
             patch("stocks.dataset_auto_publish.publish_composite_dataset",
                   return_value={"status": "skipped", "reason": "组合测试桩"}), \
             patch("stocks.dataset_auto_publish.auto_publish_dataset", side_effect=fake):
            auto_publish_all()

        collect.assert_called_once()
        self.assertEqual(len(seen), len(AUTO_PUBLISH_DATASETS))
        self.assertTrue(all(item is catalog for item in seen))

    def test_all_datasets_report_global_and_dataset_progress(self):
        reporter = PublishProgressReporter(
            None, AUTO_PUBLISH_DATASETS, persist=False,
        )

        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish.collect_structure_catalog",
                   return_value={"database": "default", "objects": []}), \
             patch("stocks.dataset_auto_publish.publish_composite_dataset",
                   return_value={"status": "skipped", "reason": "组合测试桩"}), \
             patch("stocks.dataset_auto_publish.auto_publish_dataset",
                   return_value={"status": "unchanged", "version": "2026-11-04"}):
            auto_publish_all(progress=reporter)

        snapshot = reporter.snapshot()
        self.assertEqual(snapshot["steps"]["prepare"]["status"], "success")
        self.assertEqual(
            snapshot["steps"]["structure_snapshot"]["status"], "success",
        )
        self.assertTrue(all(
            item["steps"]["result"]["status"] == "success"
            for item in snapshot["datasets"]
        ))
        self.assertEqual(snapshot["overall"]["percent"], 100)


class PublishErrorClassificationTests(SimpleTestCase):
    def test_quality_error_is_retryable_quality_failure(self):
        from stocks.dataset_auto_publish import classify_publish_error

        error = classify_publish_error(QualityCheckError("质量检查未通过"))

        self.assertEqual(error["code"], "QUALITY_FAILED")
        self.assertEqual(error["stage"], "quality")
        self.assertTrue(error["retryable"])

    def test_revision_limit_is_non_retryable_version_conflict(self):
        from stocks.dataset_auto_publish import classify_publish_error
        from stocks.dataset_publish import PublishError

        error = classify_publish_error(PublishError("修订版本已到 v9 仍不兼容"))

        self.assertEqual(error["code"], "VERSION_CONFLICT")
        self.assertEqual(error["stage"], "version")
        self.assertFalse(error["retryable"])

    def test_connection_error_maps_to_clickhouse_unavailable(self):
        from stocks.dataset_auto_publish import classify_publish_error

        error = classify_publish_error(ConnectionError("ClickHouse refused"))

        self.assertEqual(error["code"], "CLICKHOUSE_UNAVAILABLE")
        self.assertTrue(error["retryable"])

    def test_helix_blocked_result_is_classified(self):
        from stocks.dataset_auto_publish import classify_publish_result_error

        error = classify_publish_result_error({
            "status": "blocked",
            "reason": "未配置 HELIX_API_BASE_URL",
        }, "cn-stock-daily")

        self.assertEqual(error["code"], "HELIX_BLOCKED")
        self.assertEqual(error["stage"], "helix_sync")
        self.assertFalse(error["retryable"])

    def test_independent_datasets_publish_concurrently(self):
        barrier = threading.Barrier(2)
        specs = (
            {"dataset_id": "dataset-a"},
            {"dataset_id": "dataset-b"},
        )

        def fake(dataset_id, **kwargs):
            barrier.wait(timeout=2)
            return {"status": "published", "version": dataset_id}

        with patch.object(auto_publish_module, "AUTO_PUBLISH_DATASETS", specs), \
             patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish.collect_structure_catalog",
                   return_value={"objects": []}), \
             patch("stocks.dataset_auto_publish.publish_composite_dataset",
                   return_value={"status": "skipped", "reason": "组合测试桩"}), \
             patch("stocks.dataset_auto_publish.auto_publish_dataset", side_effect=fake):
            results = auto_publish_all()

        self.assertEqual(results["dataset-a"]["status"], "published")
        self.assertEqual(results["dataset-b"]["status"], "published")

    def test_empty_etf_table_skips_before_quality_check(self):
        class EmptyConnection:
            def execute(self, sql, params=None):
                return [(0,)]

        with patch("db.db_pool.get_conn", return_value=EmptyConnection()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date") as latest:
            result = auto_publish_dataset(
                dataset_id="cn-etf-daily", tables=ETF_TABLES, skip_when_empty=True)

        self.assertEqual(result["status"], "skipped")
        self.assertIn("尚无数据", result["reason"])
        latest.assert_not_called()


# 成员 Manifest 的表映射必须与 ManifestFixtureConn 的默认结构目录一致，
# 否则 componentsDdlHash 会因为找不到视图而失败，掩盖真正要测的组合逻辑。
COMPOSITE_MEMBER_TABLES = {
    "none": "stock_daily",
    "qfq": "stock_daily_qfq_v",
    "hfq": "stock_daily_hfq_v",
}


class CompositeMemoryConn:
    """内存版 dataset_manifest_versions，供组合发布测试落盘/查询。

    INSERT 存 10 列（含 manifest_json），SELECT 只投影 9 列，与
    dataset_publish 的查询保持一致；ORDER BY published_at DESC 用倒序插入模拟。
    """

    SELECT_COLUMNS = (0, 1, 2, 3, 4, 5, 6, 8, 9)

    def __init__(self):
        self.rows = []

    def execute(self, sql, params=None, *args, **kwargs):
        stripped = " ".join(sql.split())
        if stripped.startswith("CREATE TABLE"):
            return []
        if stripped.startswith("INSERT INTO"):
            self.rows.append(tuple(params[0]))
            return []
        if stripped.startswith("SELECT") and "dataset_manifest_versions" in stripped:
            dataset_id = (params or {}).get("dataset_id")
            version = (params or {}).get("version")
            matched = [r for r in self.rows
                       if (dataset_id is None or r[0] == dataset_id)
                       and (version is None or r[1] == version)]
            matched.reverse()
            return [tuple(r[i] for i in self.SELECT_COLUMNS) for r in matched]
        raise RuntimeError(f"unexpected SQL: {sql}")


class CompositePublicationTests(SimpleTestCase):
    """组合数据集：六个成员发布完成后生成/复用不可变 bundle。"""

    def setUp(self):
        super().setUp()
        self.base = tempfile.mkdtemp(prefix="composite-publish-")
        self.addCleanup(shutil.rmtree, self.base, True)
        self.conn = CompositeMemoryConn()
        self.member_records = {}
        for dataset_id in sorted(REQUIRED_BUNDLE_MEMBERS):
            start, end = MEMBER_COVERAGE[dataset_id]
            report = QualityReport(
                status=PASSED,
                issues=[],
                row_counts={table: 100 for table in COMPOSITE_MEMBER_TABLES.values()},
                date_ranges={},
            )
            manifest = build_manifest(
                ManifestFixtureConn(),
                DatasetSpec(
                    dataset_id=dataset_id,
                    release_version=f"{end}-v1",
                    tables=COMPOSITE_MEMBER_TABLES,
                    coverage_start=date.fromisoformat(start),
                    coverage_end=date.fromisoformat(end),
                ),
                quality_report=report,
                generated_at=datetime(2026, 11, 4, 12, 0),
            )
            self.member_records[dataset_id] = publish_manifest(
                self.conn, manifest, base_dir=self.base,
            )

    def _component_results(self, **overrides):
        results = {
            dataset_id: {"status": "unchanged", "version": record.version}
            for dataset_id, record in self.member_records.items()
        }
        results.update(overrides)
        return results

    def _member_manifest(self, dataset_id, version, *, hour=13):
        start, end = MEMBER_COVERAGE[dataset_id]
        report = QualityReport(
            status=PASSED,
            issues=[],
            row_counts={table: 100 for table in COMPOSITE_MEMBER_TABLES.values()},
            date_ranges={},
        )
        return build_manifest(
            ManifestFixtureConn(),
            DatasetSpec(
                dataset_id=dataset_id,
                release_version=version,
                tables=COMPOSITE_MEMBER_TABLES,
                coverage_start=date.fromisoformat(start),
                coverage_end=date.fromisoformat(end),
            ),
            quality_report=report,
            generated_at=datetime(2026, 11, 4, hour, 0),
        )

    def _publish_composite(self, results=None, progress=None):
        with self.settings(BASE_DIR=self.base), \
             patch("db.db_pool.get_conn", return_value=self.conn), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish.sync_manifest",
                   return_value={"status": "published"}):
            return auto_publish_module.publish_composite_dataset(
                self._component_results() if results is None else results,
                progress=progress,
            )

    def test_composite_id_constant_matches_bundle_dataset_id(self):
        self.assertEqual(auto_publish_module.COMPOSITE_DATASET_ID, "cn-all-in-one")

    def test_publish_composite_writes_bundle_with_six_frozen_members(self):
        result = self._publish_composite()

        self.assertEqual(result["status"], "published")
        self.assertEqual(result["artifactType"], "dataset_bundle")
        record = find_published(self.conn, "cn-all-in-one", result["version"])
        self.assertIsNotNone(record)
        self.assertEqual(record.storage_mode, "bundle")
        bundle = read_published_bundle(record)
        self.assertEqual(
            {item["datasetId"] for item in bundle["members"]},
            set(REQUIRED_BUNDLE_MEMBERS),
        )
        self.assertEqual(
            bundle["coverage"],
            {"start": "2016-10-31", "end": "2026-09-30"},
        )

    def test_new_bundle_freezes_exact_member_versions_and_hashes(self):
        result = self._publish_composite()
        bundle = read_published_bundle(
            find_published(self.conn, "cn-all-in-one", result["version"])
        )
        frozen = {
            item["datasetId"]: (item["version"], item["manifestHash"])
            for item in bundle["members"]
        }
        self.assertEqual(frozen, {
            dataset_id: (record.version, record.manifest_hash)
            for dataset_id, record in self.member_records.items()
        })

    def test_reuses_existing_bundle_when_member_versions_are_unchanged(self):
        first = self._publish_composite()
        second = self._publish_composite()

        self.assertEqual(first["version"], second["version"])
        self.assertEqual(second["status"], "unchanged")
        self.assertEqual(len(list_published(self.conn, "cn-all-in-one")), 1)

    def test_member_change_on_same_day_publishes_new_bundle_revision(self):
        first = self._publish_composite()

        # 同一天成员发布了新版本：不能覆盖 -b1，必须追到 -b2 且不改动旧文件。
        new_member = self._member_manifest(
            "cn-stock-daily", "2026-11-05-v1",
        )
        publish_manifest(self.conn, new_member, base_dir=self.base)
        results = self._component_results(**{
            "cn-stock-daily": {
                "status": "published",
                "version": "2026-11-05-v1",
            },
        })
        second = self._publish_composite(results)

        self.assertNotEqual(first["version"], second["version"])
        self.assertTrue(second["version"].endswith("-b2"), second["version"])
        self.assertEqual(len(list_published(self.conn, "cn-all-in-one")), 2)
        old_bundle = read_published_bundle(
            find_published(self.conn, "cn-all-in-one", first["version"])
        )
        new_bundle = read_published_bundle(
            find_published(self.conn, "cn-all-in-one", second["version"])
        )
        self.assertNotEqual(old_bundle["bundleHash"], new_bundle["bundleHash"])
        frozen = {
            item["datasetId"]: item["version"]
            for item in new_bundle["members"]
        }
        self.assertEqual(frozen["cn-stock-daily"], "2026-11-05-v1")

    def test_composite_progress_records_manifest_stage_and_result(self):
        specs = list(AUTO_PUBLISH_DATASETS) + [composite_progress_spec()]
        reporter = PublishProgressReporter(None, specs, persist=False)
        started = []
        original_start = reporter.start_dataset

        def record(dataset_id, step, message=""):
            started.append((dataset_id, step, message))
            return original_start(dataset_id, step, message)

        reporter.start_dataset = record
        self._publish_composite(progress=reporter)

        self.assertIn(
            ("cn-all-in-one", "manifest", "正在构建并登记组合数据包"),
            started,
        )
        snapshot = reporter.snapshot()
        composite = snapshot["datasets"][-1]
        self.assertEqual(composite["datasetId"], "cn-all-in-one")
        self.assertEqual(composite["steps"]["manifest"]["status"], "success")
        self.assertEqual(composite["steps"]["result"]["status"], "success")
        self.assertEqual(composite["steps"]["coverage"]["status"], "skipped")

    def test_failed_component_blocks_new_bundle(self):
        results = self._component_results(**{
            "cn-stock-daily": {"status": "failed", "reason": "质量门禁未通过"},
        })

        with patch.object(auto_publish_module, "publish_dataset_bundle",
                          create=True) as publish:
            result = auto_publish_module.publish_composite_dataset(results)

        self.assertEqual(result["status"], "skipped")
        self.assertIn("cn-stock-daily", result["reason"])
        publish.assert_not_called()
        self.assertEqual(list_published(self.conn, "cn-all-in-one"), [])

    def test_partial_publish_skips_composite(self):
        with patch("db.db_pool.get_conn", return_value=self.conn), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish.collect_structure_catalog",
                   return_value={"database": "default", "objects": []}), \
             patch("stocks.dataset_auto_publish.auto_publish_dataset",
                   return_value={"status": "unchanged", "version": "2026-11-04"}):
            results = auto_publish_all(dataset_ids=["cn-stock-daily"])

        self.assertEqual(results["cn-all-in-one"]["status"], "skipped")
        self.assertIn("cn-stock-daily", results["cn-all-in-one"]["reason"])

    def test_auto_publish_all_registers_composite_as_seventh_result(self):
        def fake(dataset_id, **kwargs):
            return {
                "status": "unchanged",
                "version": self.member_records[dataset_id].version,
            }

        with self.settings(BASE_DIR=self.base), \
             patch("db.db_pool.get_conn", return_value=self.conn), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish.collect_structure_catalog",
                   return_value={"database": "default", "objects": []}), \
             patch("stocks.dataset_auto_publish.sync_manifest",
                   return_value={"status": "published"}), \
             patch("stocks.dataset_auto_publish.auto_publish_dataset",
                   side_effect=fake):
            results = auto_publish_all()

        self.assertEqual(len(results), 8)
        self.assertIn("cn-all-in-one", results)
        self.assertEqual(results["cn-all-in-one"]["status"], "published")

    def test_catalog_starts_with_detailed_composite(self):
        catalog = published_dataset_catalog()

        self.assertEqual(len(catalog), 8)
        composite = catalog[0]
        self.assertEqual(composite["dataset_id"], "cn-all-in-one")
        self.assertEqual(composite["kind"], "composite")
        self.assertEqual(composite["capability"], "backtest_composite")
        self.assertIn("purpose", composite["details"])
        self.assertTrue(all("details" in item for item in catalog))
        self.assertEqual(
            [item["dataset_id"] for item in catalog[1:]],
            [spec["dataset_id"] for spec in AUTO_PUBLISH_DATASETS],
        )

    def test_every_catalog_item_declares_structured_details(self):
        expected_keys = {
            "purpose", "contents", "updateCadence", "coverageRule",
            "adjustmentModes", "pointInTime", "helixUsage", "limitations",
        }
        for item in published_dataset_catalog():
            with self.subTest(dataset=item["dataset_id"]):
                self.assertEqual(set(item["details"]), expected_keys)
                self.assertEqual(
                    set(item["details"]["pointInTime"]),
                    {"financials", "indexConstituents"},
                )
                self.assertIn(item["kind"], {"composite", "primary", "auxiliary"})
                self.assertTrue(item["capability"])

    def test_composite_is_not_a_leaf_publish_dataset(self):
        leaf_ids = {spec["dataset_id"] for spec in AUTO_PUBLISH_DATASETS}

        self.assertEqual(len(leaf_ids), 7)
        self.assertNotIn("cn-all-in-one", leaf_ids)
