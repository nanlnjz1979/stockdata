"""数据集 Manifest 自动发布测试。

重点验证分类处理：依赖不可用与「已发布」应安静跳过（否则每日任务会产生
无意义的失败记录与告警噪音），而质量不达标必须抛错交由人工介入。
"""

from datetime import date
from unittest.mock import patch

from django.test import SimpleTestCase

from stocks.dataset_auto_publish import (
    AUTO_PUBLISH_DATASETS,
    DEFAULT_TABLES,
    ETF_TABLES,
    FINANCIAL_DATASET_ID,
    FINANCIAL_COVERAGE_TABLES,
    FINANCIAL_DATASET_TABLES,
    _catalog_coverage_end,
    _latest_complete_trading_date,
    _manifest_matches_release,
    auto_publish_all,
    auto_publish_dataset,
    auto_publish_job,
)
from stocks.dataset_publish import VersionAlreadyPublished
from stocks.dataset_quality import FAILED, PASSED, QualityCheckError, QualityReport
from stocks.manifest_hash import ManifestError
from stocks.dataset_versioned_views import (
    FixedViewResult,
    execution_view_mappings,
)

LATEST = date(2026, 8, 11)
SOURCE_CUTOFFS = {"fq_factor": "100", "stock_daily": "200"}


def _execution_mappings(release_version=LATEST.isoformat()):
    return execution_view_mappings(
        dataset_id="cn-stock-daily",
        release_version=release_version,
        tables=DEFAULT_TABLES,
        component_tables=None,
        backtest_daily_execution=True,
        source_cutoffs=SOURCE_CUTOFFS,
    )


def _execution_view_names(execution_mappings=None):
    mappings = execution_mappings or _execution_mappings()
    return {
        view_name
        for section in ("daily", "auxiliary")
        for view_name in mappings[section].values()
    }


def _structure_names_with_execution_views(names, execution_mappings=None):
    return sorted(set(names) | _execution_view_names(execution_mappings))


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


def _release_manifest(*, release_version=LATEST.isoformat(), structure_names=None,
                      point_in_time=None, ddl_overrides=None,
                      include_execution_views=True):
    mappings = _execution_mappings(release_version)
    names = structure_names or sorted(DEFAULT_TABLES.values())
    if include_execution_views:
        names = _structure_names_with_execution_views(names, mappings)
    return {
        "schemaVersion": "v2",
        "datasetId": "cn-stock-daily",
        "releaseVersion": release_version,
        "market": "CN_A_SHARE",
        "storageMode": "versioned_view",
        "coverage": {"start": "2010-01-01", "end": LATEST.isoformat()},
        "capabilities": {
            "backtestDailyExecution": True,
            "catalogOnly": False,
        },
        "components": {"daily": {"tables": DEFAULT_TABLES}},
        "sourceCutoffs": SOURCE_CUTOFFS,
        "executionMappings": mappings,
        "pointInTime": point_in_time or {
            "financials": False,
            "indexConstituents": False,
        },
        "structureCatalog": _structure_catalog(
            names, ddl_overrides=ddl_overrides,
        ),
    }


def _fixed_view_result(**kwargs):
    return FixedViewResult(
        source_cutoffs=SOURCE_CUTOFFS,
        execution_mappings=execution_view_mappings(**kwargs),
    )


class ExecutionViewFixtureMixin:
    """Replace ClickHouse DDL with a deterministic view-plan fixture."""

    def setUp(self):
        super().setUp()
        published_view_names = {
            view_name
            for release_version in [
                LATEST.isoformat(),
                *(f"{LATEST.isoformat()}-v{revision}" for revision in range(2, 10)),
            ]
            for view_name in _execution_view_names(_execution_mappings(release_version))
        }
        catalog_patcher = patch(
            "stocks.dataset_auto_publish.collect_structure_catalog",
            return_value=_structure_catalog(
                sorted(set(DEFAULT_TABLES.values()) | published_view_names),
            ),
        )
        cutoff_patcher = patch(
            "stocks.dataset_auto_publish.execution_source_cutoffs",
            return_value=SOURCE_CUTOFFS,
        )
        fixed_view_patcher = patch(
            "stocks.dataset_auto_publish.create_fixed_execution_views",
            side_effect=lambda _conn, **kwargs: _fixed_view_result(**kwargs),
        )
        catalog_patcher.start()
        cutoff_patcher.start()
        fixed_view_patcher.start()
        self.addCleanup(catalog_patcher.stop)
        self.addCleanup(cutoff_patcher.stop)
        self.addCleanup(fixed_view_patcher.stop)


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


class ManifestReuseTests(SimpleTestCase):
    def test_accepts_full_structure_catalog_with_unowned_objects(self):
        manifest = _release_manifest(
            structure_names=["stock_daily_hfq_v", "stock_daily_qfq_v", "stock_daily_v", "stock_fin"],
        )

        self.assertTrue(_manifest_matches_release(
            manifest,
            current_structure_catalog=manifest["structureCatalog"],
            dataset_id="cn-stock-daily",
            release_version=LATEST.isoformat(),
            tables=DEFAULT_TABLES,
            coverage_start=date(2010, 1, 1),
            coverage_end=LATEST,
            market="CN_A_SHARE",
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=SOURCE_CUTOFFS,
            execution_mappings=_execution_mappings(),
        ))

    def test_rejects_structure_catalog_missing_component(self):
        manifest = _release_manifest(
            structure_names=["stock_daily_hfq_v", "stock_daily_qfq_v"],
        )

        self.assertFalse(_manifest_matches_release(
            manifest,
            current_structure_catalog=manifest["structureCatalog"],
            dataset_id="cn-stock-daily",
            release_version=LATEST.isoformat(),
            tables=DEFAULT_TABLES,
            coverage_start=date(2010, 1, 1),
            coverage_end=LATEST,
            market="CN_A_SHARE",
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=SOURCE_CUTOFFS,
            execution_mappings=_execution_mappings(),
        ))

    def test_accepts_exact_structure_catalog(self):
        manifest = _release_manifest()

        self.assertTrue(_manifest_matches_release(
            manifest,
            current_structure_catalog=manifest["structureCatalog"],
            dataset_id="cn-stock-daily",
            release_version=LATEST.isoformat(),
            tables=DEFAULT_TABLES,
            coverage_start=date(2010, 1, 1),
            coverage_end=LATEST,
            market="CN_A_SHARE",
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=SOURCE_CUTOFFS,
            execution_mappings=_execution_mappings(),
        ))

    def test_rejects_manifest_with_stale_point_in_time_flags(self):
        manifest = _release_manifest(point_in_time={
            "financials": False,
            "indexConstituents": False,
        })

        self.assertFalse(_manifest_matches_release(
            manifest,
            current_structure_catalog=manifest["structureCatalog"],
            dataset_id="cn-stock-daily",
            release_version=LATEST.isoformat(),
            tables=DEFAULT_TABLES,
            coverage_start=date(2010, 1, 1),
            coverage_end=LATEST,
            market="CN_A_SHARE",
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=SOURCE_CUTOFFS,
            execution_mappings=_execution_mappings(),
            point_in_time={"financials": True, "indexConstituents": False},
        ))

    def test_rejects_changed_source_cutoff(self):
        manifest = _release_manifest()

        self.assertFalse(_manifest_matches_release(
            manifest,
            current_structure_catalog=manifest["structureCatalog"],
            dataset_id="cn-stock-daily",
            release_version=LATEST.isoformat(),
            tables=DEFAULT_TABLES,
            coverage_start=date(2010, 1, 1),
            coverage_end=LATEST,
            market="CN_A_SHARE",
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs={"fq_factor": "100", "stock_daily": "201"},
            execution_mappings=_execution_mappings(),
        ))

    def test_rejects_new_persistent_object_after_release(self):
        manifest = _release_manifest()
        current = _structure_catalog(_structure_names_with_execution_views([
            *DEFAULT_TABLES.values(),
            "stock_fin",
        ]))

        self.assertFalse(_manifest_matches_release(
            manifest,
            current_structure_catalog=current,
            dataset_id="cn-stock-daily",
            release_version=LATEST.isoformat(),
            tables=DEFAULT_TABLES,
            coverage_start=date(2010, 1, 1),
            coverage_end=LATEST,
            market="CN_A_SHARE",
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=SOURCE_CUTOFFS,
            execution_mappings=_execution_mappings(),
        ))

    def test_rejects_persistent_object_ddl_change(self):
        manifest = _release_manifest()
        current = _structure_catalog(
            _structure_names_with_execution_views(DEFAULT_TABLES.values()),
            ddl_overrides={
                "stock_daily_v": "CREATE VIEW default.stock_daily_v AS SELECT 1 AS id",
            },
        )

        self.assertFalse(_manifest_matches_release(
            manifest,
            current_structure_catalog=current,
            dataset_id="cn-stock-daily",
            release_version=LATEST.isoformat(),
            tables=DEFAULT_TABLES,
            coverage_start=date(2010, 1, 1),
            coverage_end=LATEST,
            market="CN_A_SHARE",
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=SOURCE_CUTOFFS,
            execution_mappings=_execution_mappings(),
        ))

    def test_ignores_generated_execution_view_churn_for_reuse(self):
        manifest = _release_manifest()
        current = _structure_catalog(_structure_names_with_execution_views([
            *DEFAULT_TABLES.values(),
            "qv_abc_stock_daily_v",
            "qv_def_other_dataset",
        ]))

        self.assertTrue(_manifest_matches_release(
            manifest,
            current_structure_catalog=current,
            dataset_id="cn-stock-daily",
            release_version=LATEST.isoformat(),
            tables=DEFAULT_TABLES,
            coverage_start=date(2010, 1, 1),
            coverage_end=LATEST,
            market="CN_A_SHARE",
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=SOURCE_CUTOFFS,
            execution_mappings=_execution_mappings(),
        ))

    def test_rejects_manifest_missing_its_execution_views(self):
        manifest = _release_manifest(include_execution_views=False)
        current = _structure_catalog(
            _structure_names_with_execution_views(DEFAULT_TABLES.values()),
        )

        self.assertFalse(_manifest_matches_release(
            manifest,
            current_structure_catalog=current,
            dataset_id="cn-stock-daily",
            release_version=LATEST.isoformat(),
            tables=DEFAULT_TABLES,
            coverage_start=date(2010, 1, 1),
            coverage_end=LATEST,
            market="CN_A_SHARE",
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=SOURCE_CUTOFFS,
            execution_mappings=_execution_mappings(),
        ))

    def test_rejects_current_catalog_missing_execution_views(self):
        manifest = _release_manifest()
        current = _structure_catalog(DEFAULT_TABLES.values())

        self.assertFalse(_manifest_matches_release(
            manifest,
            current_structure_catalog=current,
            dataset_id="cn-stock-daily",
            release_version=LATEST.isoformat(),
            tables=DEFAULT_TABLES,
            coverage_start=date(2010, 1, 1),
            coverage_end=LATEST,
            market="CN_A_SHARE",
            component_tables=None,
            backtest_daily_execution=True,
            source_cutoffs=SOURCE_CUTOFFS,
            execution_mappings=_execution_mappings(),
        ))


class SkipPathTests(ExecutionViewFixtureMixin, SimpleTestCase):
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
             patch("stocks.dataset_auto_publish.sync_manifest",
                   return_value={"status": "blocked", "reason": "no credentials"}) as sync:
            result = auto_publish_dataset()
        self.assertEqual(result["status"], "published")
        self.assertEqual(result["version"], "2026-08-11")
        self.assertEqual(result["registration"]["status"], "blocked")
        sync.assert_called_once_with(manifest)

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


class FailurePathTests(ExecutionViewFixtureMixin, SimpleTestCase):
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


class SuccessPathTests(ExecutionViewFixtureMixin, SimpleTestCase):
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
                   return_value={"status": "blocked", "reason": "no credentials"}):
            result = auto_publish_dataset()

        self.assertEqual(result["status"], "published")
        self.assertEqual(result["version"], "2026-08-11")
        self.assertEqual(result["manifestHash"], "sha256:abc")
        self.assertEqual(result["registration"]["status"], "blocked")

    def test_uses_versioned_view_storage_mode(self):
        # 滚动源表必须由 cutoff 固定视图隔离，Manifest 不能指向 current_view。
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

        self.assertEqual(captured["spec"].storage_mode, "versioned_view")
        self.assertEqual(captured["spec"].source_cutoffs, SOURCE_CUTOFFS)
        self.assertEqual(
            captured["spec"].execution_mappings,
            _execution_mappings(),
        )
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
             patch("stocks.dataset_auto_publish.sync_manifest", return_value={"status": "blocked"}):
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
        coverage_end.assert_called_once()
        quality.assert_called_once()
        daily_quality.assert_not_called()


class JobWrapperTests(SimpleTestCase):
    """调度器入口：异常不外抛，避免产生失败记录噪音。"""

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


class MultiDatasetTests(SimpleTestCase):
    """所有 ClickHouse 数据域分别发布，互不阻断。"""

    def test_dataset_registry_contains_all_data_domains(self):
        ids = [item["dataset_id"] for item in AUTO_PUBLISH_DATASETS]
        self.assertEqual(ids, [
            "cn-stock-daily", "cn-etf-daily", "cn-stock-dimensions",
            "cn-sw-industry", "cn-index-daily", "cn-stock-financials",
        ])
        etf = next(item for item in AUTO_PUBLISH_DATASETS if item["dataset_id"] == "cn-etf-daily")
        # ETF 有独立的复权因子表，qfq/hfq 指向各自的视图
        self.assertEqual(etf["tables"], {
            "none": "etf_daily_v",
            "qfq": "etf_daily_qfq_v",
            "hfq": "etf_daily_hfq_v",
        })
        self.assertEqual(etf["coverage_start"], date(2016, 10, 31))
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

        with patch("stocks.dataset_auto_publish.auto_publish_dataset", side_effect=fake):
            results = auto_publish_all()

        self.assertEqual(results["cn-stock-daily"]["status"], "published")
        self.assertEqual(results["cn-etf-daily"]["status"], "failed")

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
