"""代码列表合并接口（MergeStockData / SwMergeData）测试。

这两个接口原先各自复制了一份近 80 行逐字相同的实现，现已抽到共用基类。
本测试锁定重构后的对外行为，重点是两者的**差异**不能因共用基类而被抹平：

- MergeStockData 只认 6 位数字文件名，且响应不含明细计数字段
- SwMergeData 接受任意文件名，且响应含 main_dir_file_count 等 4 个字段
"""

import json
import os
import shutil
import tempfile

from django.test import SimpleTestCase, override_settings

from views.restore_backup import MergeStockData, SwMergeData


class MergeEndpointTestCase(SimpleTestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp(prefix="merge-test-")
        self.data = os.path.join(self.base, "data")
        os.makedirs(os.path.join(self.data, "main"))
        os.makedirs(os.path.join(self.data, "append"))
        self.override = override_settings(BASE_DIR=self.base)
        self.override.enable()

    def tearDown(self):
        self.override.disable()
        shutil.rmtree(self.base, ignore_errors=True)

    def _write(self, subdir, names):
        for n in names:
            with open(os.path.join(self.data, subdir, n), "w") as fh:
                fh.write("")

    def _post(self, view_cls, main_path, append_path):
        from django.test import RequestFactory
        body = json.dumps({"main_path": main_path, "append_path": append_path})
        request = RequestFactory().post(
            "/", data=body, content_type="application/json"
        )
        response = view_cls.as_view()(request)
        return response.status_code, json.loads(response.content)


class MergeStockDataTests(MergeEndpointTestCase):
    def test_returns_only_six_digit_numeric_codes_from_append_dir(self):
        self._write("main", ["600000.csv"])
        self._write("append", ["600001.csv", "300002.csv", "not-a-code.csv", "12345.csv"])

        status, payload = self._post(MergeStockData, "main", "append")

        self.assertEqual(status, 200)
        self.assertTrue(payload["success"])
        self.assertEqual(payload["stock_codes"], ["300002", "600001"])
        self.assertEqual(payload["total_count"], 2)
        self.assertEqual(payload["main_path_count"], 1)
        self.assertEqual(payload["append_path_count"], 2)

    def test_response_omits_detail_counts(self):
        # MergeStockData 历史上不返回这些字段，重构后也不应新增
        self._write("main", ["600000.csv"])
        self._write("append", ["600001.csv"])

        _, payload = self._post(MergeStockData, "main", "append")

        for key in ("main_dir_file_count", "append_dir_file_count",
                    "merged_file_count", "formatted_stock_codes"):
            self.assertNotIn(key, payload, f"{key} 不应出现在响应中")

    def test_message_matches_legacy_wording(self):
        self._write("main", ["600000.csv"])
        self._write("append", ["600001.csv", "600002.csv"])

        _, payload = self._post(MergeStockData, "main", "append")

        self.assertEqual(payload["message"], "成功获取两个目录的股票代码交集，共2个股票代码")


class SwMergeDataTests(MergeEndpointTestCase):
    def test_accepts_non_numeric_index_codes(self):
        self._write("main", ["801010.csv"])
        self._write("append", ["801020.csv", "sw_abc.csv"])

        status, payload = self._post(SwMergeData, "main", "append")

        self.assertEqual(status, 200)
        self.assertEqual(payload["stock_codes"], ["801020", "sw_abc"])

    def test_response_includes_detail_counts(self):
        self._write("main", ["801010.csv"])
        self._write("append", ["801020.csv"])

        _, payload = self._post(SwMergeData, "main", "append")

        self.assertEqual(payload["main_dir_file_count"], 1)
        self.assertEqual(payload["append_dir_file_count"], 1)
        self.assertEqual(payload["merged_file_count"], 1)
        self.assertEqual(payload["formatted_stock_codes"], "801020")

    def test_message_matches_legacy_wording(self):
        self._write("main", ["801010.csv"])
        self._write("append", ["801020.csv"])

        _, payload = self._post(SwMergeData, "main", "append")

        self.assertEqual(payload["message"],
                         "成功获取追加目录的申万指数代码列表，共1个指数代码")


class SharedValidationTests(MergeEndpointTestCase):
    """共用的路径校验逻辑。"""

    def test_missing_params_rejected(self):
        for view in (MergeStockData, SwMergeData):
            status, payload = self._post(view, "", "append")
            self.assertEqual(status, 400)
            self.assertFalse(payload["success"])
            self.assertEqual(payload["message"], "缺少必要的路径参数")

    def test_nonexistent_dir_rejected(self):
        for view in (MergeStockData, SwMergeData):
            status, payload = self._post(view, "main", "does_not_exist")
            self.assertEqual(status, 400)
            self.assertIn("无效的路径", payload["message"])

    def test_path_traversal_rejected(self):
        for view in (MergeStockData, SwMergeData):
            status, payload = self._post(view, "main", "../../etc")
            self.assertEqual(status, 400)
            self.assertFalse(payload["success"])

    def test_data_prefix_is_stripped(self):
        # 传 "data/main" 与 "main" 应等价
        self._write("main", ["600000.csv"])
        self._write("append", ["600001.csv"])

        status, payload = self._post(MergeStockData, "data/main", "data/append")

        self.assertEqual(status, 200)
        self.assertEqual(payload["stock_codes"], ["600001"])

    def test_invalid_json_body_rejected(self):
        from django.test import RequestFactory
        request = RequestFactory().post(
            "/", data="{not json", content_type="application/json"
        )
        response = MergeStockData.as_view()(request)
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.content)["message"], "无效的JSON请求体")
