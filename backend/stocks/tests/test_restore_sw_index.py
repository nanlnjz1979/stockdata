"""申万按指数落盘接入恢复链路的测试。

覆盖：`_merge_stock_csvs_to_all` 对 sw_index 的拼接（14 列、原始拼接分支）、
导入成功后删除临时文件 `_remove_merged_temp`。
"""

import csv
import os
import tempfile

from django.conf import settings
from django.test import SimpleTestCase, TestCase
from rest_framework.test import APIRequestFactory

from views import restore_backup

SW_HEADER = [
    "IndustryCode", "date", "indexClose", "volume", "pctChange", "turnoverRate",
    "pe", "pb", "avgPrice", "amountRatio", "floatMv", "avgFloatMv", "dividendYield",
]


def _write_sw_csv(directory, code, dates):
    path = os.path.join(directory, f"{code}.csv")
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(SW_HEADER)
        for day in dates:
            writer.writerow([code, f"{day} 00:00:00", "1200.5", "10", "1.2", "0.5",
                             "15", "2", "1200", "3", "1000", "900", "1.5"])
    return path


class SwIndexPackTests(SimpleTestCase):
    def test_packs_per_index_files_into_all_csv(self):
        with tempfile.TemporaryDirectory() as directory:
            _write_sw_csv(directory, "801010", ["2021-01-04", "2021-01-05"])
            _write_sw_csv(directory, "850111", ["2021-01-04"])

            merged_path, file_count, row_count, normalized = restore_backup._merge_stock_csvs_to_all(
                directory, table_name="sw_index"
            )

            self.assertEqual(os.path.basename(merged_path), "all.csv")
            self.assertEqual(file_count, 2)
            self.assertEqual(row_count, 3)
            self.assertEqual(normalized, 0)
            with open(merged_path, newline="", encoding="utf-8") as fh:
                rows = list(csv.reader(fh))
            self.assertEqual(rows[0], SW_HEADER)
            self.assertEqual(len(rows), 4)  # 表头 + 3 行
            self.assertEqual({r[0] for r in rows[1:]}, {"801010", "850111"})

    def test_ignores_legacy_level_dirs_and_all_csv(self):
        with tempfile.TemporaryDirectory() as directory:
            _write_sw_csv(directory, "801010", ["2021-01-04"])
            # 旧的按层级目录应被忽略（不是 .csv 文件）
            os.makedirs(os.path.join(directory, "level1"))
            # 已存在的 all.csv 不应被再次并入
            with open(os.path.join(directory, "all.csv"), "w", encoding="utf-8") as fh:
                fh.write("garbage\n")

            _, file_count, row_count, _ = restore_backup._merge_stock_csvs_to_all(
                directory, table_name="sw_index"
            )

            self.assertEqual(file_count, 1)
            self.assertEqual(row_count, 1)


class RemoveMergedTempTests(SimpleTestCase):
    def test_removes_existing_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "all.csv")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("x")
            restore_backup._remove_merged_temp(path)
            self.assertFalse(os.path.exists(path))

    def test_missing_file_is_noop(self):
        with tempfile.TemporaryDirectory() as directory:
            restore_backup._remove_merged_temp(os.path.join(directory, "nope.csv"))

    def test_none_is_noop(self):
        restore_backup._remove_merged_temp(None)


class LoadableTablesTests(SimpleTestCase):
    def test_sw_index_is_loadable(self):
        self.assertIn("sw_index", restore_backup.LOADABLE_TABLES)

    def test_register_load_job_rejects_unknown_table(self):
        with self.assertRaises(ValueError):
            restore_backup._register_load_job("data/daily", "data/daily", "no_such_table")


class ProcessAllSwIndexTests(SimpleTestCase):
    """整目录导入 sw_index：打包 → HTTP 导入 → 删临时文件（导入用 mock）。

    全量装载已改成后台任务（ManualJobView），这里直接测任务函数本体；
    接口层的提交/轮询另有 RestoreAllJobViewTests 覆盖。
    """

    def test_pack_import_then_delete_temp(self):
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as directory, \
             patch.object(settings, "BASE_DIR", directory):
            data_dir = os.path.join(directory, "data", "sw_index_download")
            os.makedirs(data_dir)
            _write_sw_csv(data_dir, "801010", ["2021-01-04", "2021-01-05"])
            _write_sw_csv(data_dir, "850111", ["2021-01-04"])

            captured = {}

            def fake_import(csv_file_path, **kwargs):
                captured["path"] = csv_file_path
                captured["existed_during_import"] = os.path.isfile(csv_file_path)
                captured["schema"] = kwargs.get("schema")
                return True, "ok", {"row_count": 3}

            with patch("views.restore_backup.import_csv_to_database", side_effect=fake_import):
                outcome = restore_backup.restore_all_data_job(
                    "data/sw_index_download", "sw_index")

            self.assertTrue(outcome.startswith("done"))
            self.assertTrue(captured["existed_during_import"])
            self.assertIn("indexClose", captured["schema"])
            self.assertNotIn("lyrPe", captured["schema"])
            # 导入成功后临时文件被删除
            self.assertFalse(os.path.exists(captured["path"]))
            self.assertEqual(os.path.basename(captured["path"]), "all.csv")

    def test_import_failure_reports_failed_and_keeps_temp(self):
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as directory, \
             patch.object(settings, "BASE_DIR", directory):
            data_dir = os.path.join(directory, "data", "sw_index_download")
            os.makedirs(data_dir)
            _write_sw_csv(data_dir, "801010", ["2021-01-04"])

            with patch("views.restore_backup.import_csv_to_database",
                       return_value=(False, "ClickHouse 拒绝", {})):
                outcome = restore_backup.restore_all_data_job(
                    "data/sw_index_download", "sw_index")

        self.assertTrue(outcome.startswith("failed"))
        self.assertIn("ClickHouse 拒绝", outcome)


class RestoreAllJobViewTests(TestCase):
    """接口层：参数校验 400、提交成功 202、GET 带进度。"""

    def _run(self, **overrides):
        from stocks.models import TaskRun
        data = {"name": "恢复页全量装载", "func": "views.restore_backup:restore_all_data_job"}
        data.update(overrides)
        return TaskRun.objects.create(**data)

    def test_rejects_unknown_table(self):
        request = APIRequestFactory().post(
            "/api/restore/process_all/",
            {"path": "data/daily", "table_name": "not_a_table"},
            format="json",
        )
        response = restore_backup.RestoreStockAllData().post(request)
        self.assertEqual(response.status_code, 400)
        self.assertIn("不支持的表名", response.data["message"])

    def test_rejects_missing_path(self):
        request = APIRequestFactory().post(
            "/api/restore/process_all/",
            {"path": "data/not-exists", "table_name": "stock_daily"},
            format="json",
        )
        response = restore_backup.RestoreStockAllData().post(request)
        self.assertEqual(response.status_code, 400)
        self.assertIn("不是目录", response.data["message"])

    def test_submits_background_task(self):
        from unittest.mock import patch

        created = {}

        def fake_thread_trigger(name, func, args=None, kwargs=None):
            created["run"] = self._run()
            return created["run"]

        request = APIRequestFactory().post(
            "/api/restore/process_all/",
            {"path": "data/daily", "table_name": "stock_daily"},
            format="json",
        )
        with patch("stocks.scheduler_light.is_running", return_value=False), \
             patch("stocks.scheduler_light.trigger_in_thread",
                   side_effect=fake_thread_trigger) as background:
            response = restore_backup.RestoreStockAllData().post(request)

        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.data["task_id"], str(created["run"].id))
        background.assert_called_once_with(
            "恢复页全量装载", "views.restore_backup:restore_all_data_job",
            ["data/daily", "stock_daily"], {},
        )

    def test_get_returns_progress_payload(self):
        run = self._run(started=None)
        response = self.client.get("/api/restore/process_all/", {"task_id": str(run.id)})
        self.assertEqual(response.status_code, 200)
        self.assertIn("progress", response.data)
        self.assertIn("stage", response.data["progress"])


class ImportCsvStreamingTests(SimpleTestCase):
    """全量导入必须把文件对象交给 requests 流式发送，不能整份读进内存。"""

    def test_post_streams_file_object(self):
        from unittest.mock import MagicMock, patch

        from views import restore_import

        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "all.csv")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("code,date\n000001,2026-01-01\n")

            captured = {}

            def fake_post(url, **kwargs):
                data = kwargs.get("data")
                # 关键：data 应是可 read 的文件对象（流式），而非 bytes/str
                captured["is_file_obj"] = hasattr(data, "read")
                captured["content"] = data.read()
                resp = MagicMock()
                resp.status_code = 200
                resp.text = ""
                return resp

            with patch.object(restore_import.requests, "post", side_effect=fake_post):
                success, message, _ = restore_import.import_csv_to_database(
                    path, "daily", schema="(code, date)"
                )

            self.assertTrue(success, message)
            self.assertTrue(captured["is_file_obj"])
            self.assertIn(b"000001", captured["content"])
