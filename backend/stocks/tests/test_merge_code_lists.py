"""股票 CSV 合并链路的代码文件筛选测试。"""

import os
import shutil
import tempfile

from django.test import SimpleTestCase, override_settings

from views.restore_backup import _get_merge_codes
import views.restore_backup as restore_backup


class MergeCodesTests(SimpleTestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp(prefix="merge-codes-")
        self.data = os.path.join(self.base, "data")
        os.makedirs(os.path.join(self.data, "append"))
        self.override = override_settings(BASE_DIR=self.base)
        self.override.enable()

    def tearDown(self):
        self.override.disable()
        shutil.rmtree(self.base, ignore_errors=True)

    def _touch(self, names):
        for n in names:
            open(os.path.join(self.data, "append", n), "w").close()

    def test_stock_daily_only_accepts_six_digit_numeric(self):
        self._touch(["600000.csv", "801010.SI.csv", "12345.csv"])
        self.assertEqual(_get_merge_codes("data/append"), ["600000"])


class MergeJobPruneTests(SimpleTestCase):
    """进程内装载任务表只增不减 -> 超出上限后清理最旧的已完成任务。"""

    def setUp(self):
        with restore_backup._merge_jobs_lock:
            restore_backup._merge_jobs.clear()
            restore_backup._active_merge_job_id = None

    def tearDown(self):
        with restore_backup._merge_jobs_lock:
            restore_backup._merge_jobs.clear()
            restore_backup._active_merge_job_id = None

    def test_prunes_oldest_finished_jobs_keeping_active(self):
        limit = restore_backup.MAX_MERGE_JOBS
        with restore_backup._merge_jobs_lock:
            for i in range(limit + 5):
                restore_backup._merge_jobs[f"job-{i}"] = {"status": "completed"}
            # 最旧一条设为 active，验证其不被清理
            restore_backup._active_merge_job_id = "job-0"

            restore_backup._prune_merge_jobs_locked()

            self.assertEqual(len(restore_backup._merge_jobs), limit)
            self.assertIn("job-0", restore_backup._merge_jobs)
            self.assertNotIn("job-1", restore_backup._merge_jobs)

    def test_running_jobs_are_never_pruned(self):
        limit = restore_backup.MAX_MERGE_JOBS
        with restore_backup._merge_jobs_lock:
            for i in range(limit + 3):
                restore_backup._merge_jobs[f"job-{i}"] = {"status": "completed"}
            restore_backup._merge_jobs["running-job"] = {"status": "running"}

            restore_backup._prune_merge_jobs_locked()

            self.assertIn("running-job", restore_backup._merge_jobs)
