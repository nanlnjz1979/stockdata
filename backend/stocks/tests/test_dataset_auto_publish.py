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
    _latest_complete_trading_date,
    auto_publish_all,
    auto_publish_dataset,
    auto_publish_job,
)
from stocks.dataset_publish import VersionAlreadyPublished
from stocks.dataset_quality import FAILED, PASSED, QualityCheckError, QualityReport

LATEST = date(2026, 8, 11)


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


class SkipPathTests(SimpleTestCase):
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

    def test_already_published_skips(self):
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.find_published", return_value=object()):
            result = auto_publish_dataset()
        self.assertEqual(result["status"], "skipped")
        self.assertEqual(result["version"], "2026-08-11")

    def test_concurrent_publish_skips(self):
        # 另一进程刚发布同版本 -> 视为跳过而非失败
        with patch("db.db_pool.get_conn", return_value=object()), \
             patch("db.db_pool.put_conn"), \
             patch("stocks.dataset_auto_publish._latest_complete_trading_date",
                   return_value=LATEST), \
             patch("stocks.dataset_auto_publish.find_published", return_value=None), \
             patch("stocks.dataset_auto_publish.check_dataset_quality",
                   return_value=QualityReport(status=PASSED, issues=[])), \
             patch("stocks.dataset_auto_publish.build_manifest", return_value={}), \
             patch("stocks.dataset_auto_publish.publish_manifest",
                   side_effect=VersionAlreadyPublished("已发布")):
            result = auto_publish_dataset()
        self.assertEqual(result["status"], "skipped")


class FailurePathTests(SimpleTestCase):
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


class SuccessPathTests(SimpleTestCase):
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
             patch("stocks.dataset_auto_publish.publish_manifest", return_value=record):
            result = auto_publish_dataset()

        self.assertEqual(result["status"], "published")
        self.assertEqual(result["version"], "2026-08-11")
        self.assertEqual(result["manifestHash"], "sha256:abc")

    def test_uses_current_view_storage_mode(self):
        # 现有表均为滚动对象，自动发布不得声明 immutable_table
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
             patch("stocks.dataset_auto_publish.publish_manifest", return_value=record):
            auto_publish_dataset()

        self.assertEqual(captured["spec"].storage_mode, "current_view")
        self.assertEqual(captured["spec"].coverage_end, LATEST)
        self.assertEqual(captured["spec"].tables, DEFAULT_TABLES)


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
    """股票与 ETF 两个数据集分别发布，互不阻断。"""

    def test_dataset_registry_contains_stock_and_etf(self):
        ids = [item["dataset_id"] for item in AUTO_PUBLISH_DATASETS]
        self.assertEqual(ids, ["cn-stock-daily", "cn-etf-daily"])
        etf = next(item for item in AUTO_PUBLISH_DATASETS if item["dataset_id"] == "cn-etf-daily")
        # ETF 有独立的复权因子表，qfq/hfq 指向各自的视图
        self.assertEqual(etf["tables"], {
            "none": "etf_daily_v",
            "qfq": "etf_daily_qfq_v",
            "hfq": "etf_daily_hfq_v",
        })
        self.assertTrue(etf["skip_when_empty"])
        self.assertEqual(ETF_TABLES, etf["tables"])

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
