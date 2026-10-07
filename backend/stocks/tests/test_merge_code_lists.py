"""股票 CSV 合并链路的代码文件筛选测试。"""

import os
import shutil
import tempfile

from django.test import SimpleTestCase, override_settings

from views.restore_backup import _get_merge_codes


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
