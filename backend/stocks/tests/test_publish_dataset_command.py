"""publish_dataset 管理命令测试。

覆盖发布成功、质量未通过时拦截、--allow-failed 强制发布、--dry-run 不落盘，
以及参数校验。
"""

import os
import shutil
import tempfile
from datetime import date
from io import StringIO
from unittest.mock import patch

from django.core.management import CommandError, call_command
from django.test import SimpleTestCase

START, END = date(2024, 1, 1), date(2024, 12, 31)


class FakeConn:
    """按查询形态返回结果；count=0 用于制造空表（触发 failed）。"""

    def __init__(self, count=100):
        self.count = count
        self.rows = []
        self.created_views = []
        self.objects = {
            "stock_daily": "ReplacingMergeTree",
            "fq_factor": "ReplacingMergeTree",
            "stock_daily_v": "View",
            "stock_daily_qfq_v": "View",
            "stock_daily_hfq_v": "View",
        }

    def execute(self, sql, params=None, *args, **kwargs):
        stripped = " ".join(sql.split())
        if stripped.startswith("CREATE TABLE"):
            return []
        if stripped.startswith("CREATE VIEW"):
            self.created_views.append(stripped)
            view_name = stripped.split()[2].split(".")[-1]
            self.objects[view_name] = "View"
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
            return [tuple(r[i] for i in (0, 1, 2, 3, 4, 5, 6, 8, 9)) for r in matched]
        if stripped.startswith("SELECT name, engine, total_rows, create_table_query"):
            return [
                (
                    name,
                    engine,
                    self.count,
                    (
                        f"CREATE VIEW default.{name} AS "
                        "SELECT * FROM default.stock_daily"
                        if engine == "View"
                        else f"CREATE TABLE default.{name} (code String) "
                        "ENGINE = ReplacingMergeTree ORDER BY code"
                    ),
                )
                for name, engine in sorted(self.objects.items())
            ]
        if stripped.startswith("SELECT name, engine FROM system.tables"):
            return [(name, engine) for name, engine in sorted(self.objects.items())]
        if stripped.startswith("SELECT table, position"):
            return [
                (name, position, column, "String", "", "", "")
                for name in sorted(self.objects)
                for position, column in enumerate(
                    ["code", "date", "open", "high", "low", "close", "volume"],
                    start=1,
                )
            ]
        if stripped.startswith("SELECT count()"):
            return [(self.count,)]
        if stripped.startswith("SELECT toString(max(_version))"):
            return [("101" if ".fq_factor" in stripped else "202",)]
        if stripped.startswith("SELECT as_select FROM system.tables"):
            return []
        if "AS probe_bucket" in stripped:
            return [
                ("start", START, date(2024, 1, 31)),
                ("end", date(2024, 12, 1), END),
            ]
        if stripped.startswith("SELECT min(date)"):
            return [(START, END)]
        if stripped.startswith("SELECT date FROM"):
            return []
        if stripped.startswith("SELECT r.code"):
            return []
        if stripped.startswith("SELECT 1 FROM"):
            return [(1,)] if self.count else []
        if stripped.startswith("DESCRIBE"):
            return [(c,) for c in [
                "code", "date", "open", "high", "low", "close", "volume", "_version",
            ]]
        if stripped.startswith("SHOW CREATE"):
            table = stripped.split()[-1].split(".")[-1]
            if self.objects.get(table) == "View":
                return [
                    (f"CREATE VIEW default.{table} AS SELECT * FROM default.stock_daily",)
                ]
            return [("CREATE TABLE t(a Int)",)]
        raise RuntimeError(f"unexpected SQL: {sql}")


class CommandTestCase(SimpleTestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp(prefix="publish-cmd-")
        self.conn = FakeConn()
        self.out = StringIO()
        self.settings_patcher = patch("stocks.dataset_publish.settings")
        self.settings_mock = self.settings_patcher.start()
        self.settings_mock.BASE_DIR = self.base

        self.patchers = [
            self.settings_patcher,
            patch("stocks.management.commands.publish_dataset.get_conn",
                  return_value=self.conn),
            patch("stocks.management.commands.publish_dataset.put_conn"),
            patch("stocks.management.commands.publish_dataset.get_published_calendar",
                  return_value={END: True}),
        ]
        for p in self.patchers[1:]:
            p.start()

    def tearDown(self):
        for p in self.patchers:
            p.stop()
        shutil.rmtree(self.base, ignore_errors=True)

    def run_command(self, *extra, **kwargs):
        return call_command(
            "publish_dataset",
            "--dataset-id", "cn-stock-daily",
            "--dataset-version", "2026-08-11",
            "--coverage-start", "2024-01-01",
            "--coverage-end", "2024-12-31",
            *extra,
            stdout=self.out, stderr=self.out, **kwargs,
        )

    @property
    def output(self):
        return self.out.getvalue()


class SuccessfulPublishTests(CommandTestCase):
    def test_publishes_and_reports_registration_fields(self):
        self.run_command()
        text = self.output
        self.assertIn("已发布", text)
        self.assertIn("cn-stock-daily@2026-08-11", text)
        self.assertIn("manifestHash", text)
        self.assertIn("POST /api/v1/admin/datasets", text)
        self.assertIn("ready", text)  # 提示还需 publish 才能用于回测

    def test_manifest_file_written(self):
        self.run_command()
        target = os.path.join(self.base, "datasets", "cn-stock-daily",
                              "releases", "2026-08-11", "manifest.json")
        self.assertTrue(os.path.exists(target))

    def test_default_publish_uses_base_tables_without_execution_views(self):
        self.run_command()
        target = os.path.join(self.base, "datasets", "cn-stock-daily",
                              "releases", "2026-08-11", "manifest.json")
        with open(target, encoding="utf-8") as manifest_file:
            import json
            manifest = json.load(manifest_file)

        self.assertEqual(manifest["storageMode"], "current_view")
        # 不做版本冻结：manifest 只记表名、日期与 hash
        self.assertNotIn("sourceCutoffs", manifest)
        self.assertEqual(manifest["executionMappings"]["daily"], {
            "none": "stock_daily",
            "qfq": "stock_daily",
            "hfq": "stock_daily",
        })
        # adjustmentSources 是 versioned_base 专属（声明「哪个复权口径用哪张因子表」），
        # current_view 不冻结版本、不需要它
        self.assertNotIn("adjustmentSources", manifest)
        self.assertEqual(self.conn.created_views, [])

    def test_explicit_versioned_view_remains_supported(self):
        self.run_command("--storage-mode", "versioned_view")
        target = os.path.join(self.base, "datasets", "cn-stock-daily",
                              "releases", "2026-08-11", "manifest.json")
        with open(target, encoding="utf-8") as manifest_file:
            import json
            manifest = json.load(manifest_file)

        self.assertEqual(manifest["storageMode"], "versioned_view")
        self.assertEqual(len(self.conn.created_views), 3)

    def test_history_tables_are_not_used_anymore(self):
        """发布不再引用 *_history 表，也不声明 cutoff。

        历史表方案要求每个 ReplacingMergeTree 源表配套 append-only 历史表与
        双写物化视图，而这套表从未建过，结果所有数据集发布被阻断。现在只记录
        表名、日期与 hash。
        """
        self.conn.objects.update({
            "stock_daily_history": "MergeTree",
            "fq_factor_history": "MergeTree",
        })

        self.run_command()
        target = os.path.join(self.base, "datasets", "cn-stock-daily",
                              "releases", "2026-08-11", "manifest.json")
        with open(target, encoding="utf-8") as manifest_file:
            import json
            manifest = json.load(manifest_file)

        self.assertNotIn("sourceCutoffs", manifest)
        self.assertEqual(manifest["executionMappings"]["daily"], {
            "none": "stock_daily",
            "qfq": "stock_daily",
            "hfq": "stock_daily",
        })
        self.assertNotIn("adjustmentSources", manifest)
        self.assertEqual(self.conn.created_views, [])

    def test_quality_status_reported(self):
        self.run_command()
        self.assertIn("质量检查: passed", self.output)

    def test_version_registered(self):
        self.run_command()
        self.assertEqual(len(self.conn.rows), 1)
        self.assertEqual(self.conn.rows[0][0], "cn-stock-daily")


class DryRunTests(CommandTestCase):
    def test_dry_run_writes_nothing(self):
        self.run_command("--dry-run")
        self.assertIn("dry-run", self.output)
        self.assertFalse(os.path.exists(os.path.join(self.base, "datasets")))
        self.assertEqual(self.conn.rows, [])
        self.assertEqual(self.conn.created_views, [])

    def test_dry_run_prints_manifest(self):
        self.run_command("--dry-run")
        self.assertIn("manifestHash", self.output)

    def test_dry_run_has_no_execution_source_gate(self):
        """不再有「执行源不可重放」门禁。

        这道门禁要求每个 ReplacingMergeTree 源表配套 *_history 历史表与双写
        物化视图，而这套表从未建过，结果所有数据集都被挡、发布链路整条卡死。
        """
        self.run_command("--dry-run")
        self.assertIn("storageMode", self.output)
        self.assertIn("current_view", self.output)


class QualityGateTests(CommandTestCase):
    def test_failed_quality_blocks_publish(self):
        self.conn.count = 0  # 空表 -> failed
        with self.assertRaises(CommandError) as ctx:
            self.run_command()
        self.assertIn("质量检查未通过", str(ctx.exception))
        self.assertFalse(os.path.exists(os.path.join(self.base, "datasets")))

    def test_allow_failed_forces_publish(self):
        self.conn.count = 0
        self.run_command("--allow-failed")
        self.assertIn("已发布", self.output)
        self.assertTrue(os.path.exists(os.path.join(self.base, "datasets")))

    def test_issues_are_listed(self):
        self.conn.count = 0
        try:
            self.run_command()
        except CommandError:
            pass
        self.assertIn("empty_table", self.output)

    def test_allow_failed_still_blocks_on_quality_only(self):
        """--allow-failed 只绕过质量门禁，不该再有执行源门禁这一层。"""
        self.conn.count = 0
        self.run_command("--allow-failed")
        self.assertIn("已发布", self.output)


class ValidationTests(CommandTestCase):
    def test_bad_date_format_rejected(self):
        with self.assertRaises(CommandError) as ctx:
            call_command("publish_dataset", "--dataset-id", "d",
                         "--dataset-version", "v", "--coverage-start", "2024/01/01",
                         "--coverage-end", "2024-12-31", stdout=self.out, stderr=self.out)
        self.assertIn("YYYY-MM-DD", str(ctx.exception))

    def test_inverted_coverage_rejected(self):
        with self.assertRaises(CommandError):
            call_command("publish_dataset", "--dataset-id", "d",
                         "--dataset-version", "v", "--coverage-start", "2024-12-31",
                         "--coverage-end", "2024-01-01", stdout=self.out, stderr=self.out)

    def test_republish_same_version_rejected(self):
        self.run_command()
        with self.assertRaises(CommandError) as ctx:
            self.run_command()
        self.assertIn("不可变", str(ctx.exception))

    def test_invalid_storage_mode_rejected(self):
        with self.assertRaises(Exception):
            call_command("publish_dataset", "--dataset-id", "d",
                         "--dataset-version", "v", "--coverage-start", "2024-01-01",
                         "--coverage-end", "2024-12-31", "--storage-mode", "bogus",
                         stdout=self.out, stderr=self.out)


class CalendarWarningTests(CommandTestCase):
    def test_warns_when_coverage_beyond_calendar(self):
        # get_published_calendar 返回 {date: is_open} 映射
        with patch("stocks.management.commands.publish_dataset.get_published_calendar",
                   return_value={date(2024, 6, 30): True}):
            self.run_command()
        self.assertIn("晚于交易日历覆盖", self.output)

    def test_no_warning_when_within_calendar(self):
        self.run_command()
        self.assertNotIn("晚于交易日历覆盖", self.output)

    def test_warns_when_calendar_expiring_soon(self):
        # 用真实 calendar_expiry_info：把"今天"推到临近到期区间
        import datetime as dt
        from stocks.trading_calendar import supported_calendar_end
        soon = supported_calendar_end() - dt.timedelta(days=10)
        with patch("stocks.trading_calendar.date") as date_mock:
            date_mock.today.return_value = soon
            date_mock.fromisoformat.side_effect = date.fromisoformat
            date_mock.side_effect = date
            self.run_command()
        self.assertIn("到期", self.output)

    def test_no_expiry_warning_when_far_from_end(self):
        import datetime as dt
        from stocks.trading_calendar import supported_calendar_end
        far = supported_calendar_end() - dt.timedelta(days=300)
        with patch("stocks.trading_calendar.date") as date_mock:
            date_mock.today.return_value = far
            date_mock.fromisoformat.side_effect = date.fromisoformat
            date_mock.side_effect = date
            self.run_command()
        self.assertNotIn("将在", self.output)
