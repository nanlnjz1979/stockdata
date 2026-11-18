"""「核心日线·一键生成」预览提速（fast_preview）的行为契约。

点击按钮的第一步是 dry_run 预览，只应基于库内快照统计将生成多少任务：

* 股票阶段不逐个打开 data/daily 下 5,667 个归档 CSV；
* ETF 阶段不刷新外部列表接口、不写 etf_info；
* 快照与归档口径不一致时宁可退回完整扫描，也不能给出误导人的数字；
* 正式生成（dry_run=False）保持原来的完整口径，不受提速改造影响。
"""

from datetime import date, datetime
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase

from stocks.tasks import incremental_update as iu


def _conn(rows):
    conn = MagicMock()
    conn.execute.return_value = rows
    return conn


class LastDatesRoutingTests(SimpleTestCase):
    """只有 dry_run + fast_preview 同时成立才走库内快照。"""

    def test_preview_uses_snapshot_without_scanning_csv(self):
        snapshot = {"600293": datetime(2026, 11, 5)}
        with patch.object(iu, "_preview_last_dates", return_value=snapshot) as fast, \
                patch.object(iu, "_get_all_stocks_last_date_cvs",
                             side_effect=AssertionError("预览不应扫 CSV")), \
                patch.object(iu.FileConfig, "get", return_value="csv"):
            result = iu._last_dates_for_generation(
                MagicMock(), [], dry_run=True, fast_preview=True
            )
        self.assertEqual(result, snapshot)
        fast.assert_called_once()

    def test_other_call_modes_keep_the_full_scan(self):
        for dry_run, fast_preview in (
            (True, False),   # 其它调用方的普通预览
            (False, True),   # 防御：正式生成即使误传也不得用快照
            (False, False),  # 正式生成
        ):
            with self.subTest(dry_run=dry_run, fast_preview=fast_preview):
                full = {"600293": datetime(2026, 11, 5)}
                with patch.object(iu, "_preview_last_dates",
                                  side_effect=AssertionError("不应使用快照")), \
                        patch.object(iu, "_get_all_stocks_last_date_cvs",
                                     return_value=dict(full)), \
                        patch.object(iu.FileConfig, "get", return_value="csv"):
                    result = iu._last_dates_for_generation(
                        MagicMock(), [], dry_run=dry_run,
                        fast_preview=fast_preview,
                    )
                self.assertEqual(result, full)

    def test_snapshot_unavailable_falls_back_instead_of_failing_preview(self):
        full = {"600293": datetime(2026, 11, 5)}
        with patch.object(iu, "_preview_last_dates",
                          side_effect=iu._PreviewSnapshotUnavailable("库内快照滞后")), \
                patch.object(iu, "_get_all_stocks_last_date_cvs",
                             return_value=dict(full)), \
                patch.object(iu.FileConfig, "get", return_value="csv"), \
                self.assertLogs("stocks.tasks.incremental_update", level="WARNING"):
            result = iu._last_dates_for_generation(
                MagicMock(), [], dry_run=True, fast_preview=True
            )
        self.assertEqual(result, full)


class PreviewSnapshotGuardTests(SimpleTestCase):
    """快照守卫：口径不一致必须拒绝，而不是给出一份偏小的任务数。"""

    def test_requires_clickhouse_connection(self):
        with self.assertRaises(iu._PreviewSnapshotUnavailable):
            iu._preview_last_dates(None, [])

    def test_equal_counts_but_unloaded_csv_code_is_rejected(self):
        # 数量守卫会通过（2 == 2），但 000001.csv 在库里没有日线；
        # 只看数量会漏掉这种「少装一个、多出另一个」的抵消情况。
        conn = _conn([
            ("600293", date(2026, 11, 5)),
            ("000002", date(2026, 11, 5)),
        ])
        with patch.object(iu, "_csv_files_in", side_effect=[
            ["/data/daily/600293.csv", "/data/daily/000001.csv"],
            [],
        ]):
            with self.assertRaises(iu._PreviewSnapshotUnavailable) as ctx:
                iu._preview_last_dates(conn, [])
        self.assertIn("000001", str(ctx.exception))

    def test_archive_file_count_exceeding_snapshot_is_rejected(self):
        conn = _conn([("600293", date(2026, 11, 5))])
        with patch.object(iu, "_csv_files_in", side_effect=[
            ["/data/daily/600293.csv", "/data/daily/000001.csv"],
            [],
        ]):
            with self.assertRaises(iu._PreviewSnapshotUnavailable):
                iu._preview_last_dates(conn, [])

    def test_too_many_pending_append_files_is_rejected(self):
        conn = _conn([("600293", date(2026, 11, 5))])
        append = [
            f"/data/daily_append/{i:06d}.csv"
            for i in range(iu._PREVIEW_APPEND_MAX_FILES + 1)
        ]
        with patch.object(iu, "_csv_files_in", side_effect=[
            ["/data/daily/600293.csv"], append,
        ]):
            with self.assertRaises(iu._PreviewSnapshotUnavailable):
                iu._preview_last_dates(conn, [])

    def test_pending_append_csv_overrides_older_snapshot_date(self):
        conn = _conn([("600293", date(2026, 11, 5))])
        with patch.object(iu, "_csv_files_in", side_effect=[
            ["/data/daily/600293.csv"],
            ["/data/daily_append/600293.csv"],
        ]), patch.object(iu, "_csv_last_date", return_value="2026-11-06"):
            result = iu._preview_last_dates(conn, [])
        self.assertEqual(result["600293"], datetime(2026, 11, 6))

    def test_new_listing_without_daily_rows_is_still_included(self):
        conn = _conn([])
        with patch.object(iu, "_csv_files_in", return_value=[]):
            result = iu._preview_last_dates(
                conn, [{"code": "688001", "listing_date": "2020-07-22"}]
            )
        self.assertEqual(result["688001"], datetime(2020, 7, 21))


class GenerateFastPreviewTests(SimpleTestCase):
    """generate() 层面：预览既不入队，也不触发完整 CSV 扫描。"""

    def test_generate_fast_preview_does_not_scan_csv_or_enqueue(self):
        orm = MagicMock()
        orm.list_tasks.return_value = []
        task = iu.IncrementalUpdateTask(orm)
        conn = _conn([("600293", date(2026, 11, 5))])
        with patch.object(iu, "_csv_files_in", return_value=[]), \
                patch.object(iu, "_get_all_stocks_last_date_cvs",
                             side_effect=AssertionError("预览不应扫 CSV")), \
                patch("global_config.stock_info.StockInfo.get_all_stocks",
                      return_value=[{"code": "600293", "listing_date": None}]), \
                patch.object(iu, "is_all_holiday", return_value=False), \
                patch.object(iu, "latest_trading_day",
                             return_value=date(2026, 11, 6)), \
                patch.object(iu.FileConfig, "get", return_value="csv"):
            result = task.generate(
                "STOCK_Update", "desc", {}, priority=1, conn=conn,
                dry_run=True, fast_preview=True,
            )
        self.assertTrue(result["dry_run"])
        orm.insert_task.assert_not_called()

    def _fast_preview_result(self, suspended_codes):
        """跑一次真实 generate() 的 dry_run + fast_preview 路径。"""
        orm = MagicMock()
        orm.list_tasks.return_value = []
        task = iu.IncrementalUpdateTask(orm)
        conn = _conn([("600293", date(2026, 11, 5))])
        with patch.object(iu, "_csv_files_in", return_value=[]), \
                patch.object(iu, "_get_all_stocks_last_date_cvs",
                             side_effect=AssertionError("预览不应扫 CSV")), \
                patch("global_config.stock_info.StockInfo.get_all_stocks",
                      return_value=[{"code": "600293", "listing_date": None}]), \
                patch.object(iu, "is_all_holiday", return_value=False), \
                patch.object(iu, "latest_trading_day",
                             return_value=date(2026, 11, 6)), \
                patch.object(iu, "_suspended_codes_for_day",
                             return_value=set(suspended_codes)), \
                patch.object(iu.FileConfig, "get", return_value="csv"):
            return task.generate(
                "STOCK_Update", "desc", {}, priority=1, conn=conn,
                dry_run=True, fast_preview=True,
            )

    def test_fast_preview_skips_confirmed_suspension_without_a_data_gap(self):
        """一键生成的预览与正式生成同口径：停牌股跳过、不报成缺数据。"""
        result = self._fast_preview_result({"600293"})
        self.assertTrue(result["dry_run"])
        self.assertEqual(result["skipped_suspended"], 1)
        self.assertEqual(result["generated"], 0)
        self.assertEqual(result["skipped_no_range"], 0)
        self.assertEqual(result["skipped_non_trading"], 0)

    def test_fast_preview_still_generates_without_suspension_evidence(self):
        """没有确认停牌事实时不能静默漏数，预览仍应报出待生成任务。"""
        result = self._fast_preview_result(set())
        self.assertEqual(result["skipped_suspended"], 0)
        self.assertEqual(result["generated"], 1)


class EtfFastPreviewTests(SimpleTestCase):
    """ETF 阶段：预览不访问外部列表、不写 etf_info；正式生成保持原逻辑。"""

    def _generate(self, *, dry_run, fast_preview, fetch_rows=None,
                  known_codes=None):
        from stocks.tasks.etf_update import EtfUpdateTask

        orm = MagicMock()
        orm.list_tasks.return_value = []
        task = EtfUpdateTask(orm)
        fetch = MagicMock()
        if fetch_rows is None:
            fetch.side_effect = AssertionError("预览不应访问外部 ETF 列表")
        else:
            fetch.return_value = fetch_rows
        with patch("stocks.tasks.etf_update.fetch_etf_list", fetch), \
                patch("stocks.tasks.etf_update.save_etf_info") as save, \
                patch("stocks.tasks.etf_update._known_codes",
                      return_value=known_codes or ["510300"]), \
                patch("stocks.tasks.etf_update.latest_dates",
                      return_value={"510300": date(2026, 11, 5)}):
            result = task.generate(
                "ETF_Update", "ETF 增量",
                params={"end": "2026-11-06"}, priority=1, conn=object(),
                dry_run=dry_run, fast_preview=fast_preview,
            )
        return result, fetch, save, orm

    def test_fast_preview_uses_local_catalog_without_network_or_writes(self):
        result, fetch, save, orm = self._generate(
            dry_run=True, fast_preview=True
        )
        fetch.assert_not_called()
        save.assert_not_called()
        self.assertTrue(result["dry_run"])
        orm.insert_task.assert_not_called()

    def test_plain_dry_run_never_writes_etf_info(self):
        result, fetch, save, orm = self._generate(
            dry_run=True, fast_preview=False,
            fetch_rows=[{"code": "510300", "name": "沪深300ETF"}],
        )
        fetch.assert_called_once()
        save.assert_not_called()  # 预览此前有写库副作用，属契约违例
        self.assertTrue(result["dry_run"])
        orm.insert_task.assert_not_called()

    def test_formal_generation_still_refreshes_catalog_and_writes(self):
        result, fetch, save, orm = self._generate(
            dry_run=False, fast_preview=False,
            fetch_rows=[{"code": "510300", "name": "沪深300ETF"}],
        )
        fetch.assert_called_once()
        save.assert_called_once()
        self.assertFalse(result["dry_run"])
        orm.insert_task.assert_called_once()
