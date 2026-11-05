"""全市场日终快照的校验与落盘测试。

锁定的都是「错了会静默写脏数据」的地方，不是接口长什么样：

1. 分页少一行、总数漂移、非末页不满页——都必须报错，不能当成功；
2. 行情日期不是目标日、或同批混杂两天——整批拒绝；
3. 取数时刻早于稳定时刻——整批拒绝（这一条判本地墙钟，不判接口时间）；
4. 单位换算：成交量「手→股」×100、换手率「百分数→小数比」÷100；
5. 价格尺度跳变按 `is_amplified` 拒绝，但新股没有历史收盘价时不算异常；
6. 缺失分类：退市/未上市/无成交/北交所各自归类，只有「无法解释」才阻断；
7. 批次落盘：CSV 格式与装载器契约一致，manifest 原子更新，未发布不可见。
"""

import csv
import json
import os
import shutil
import tempfile
from datetime import date, datetime, time as dtime
from unittest.mock import patch

from django.test import SimpleTestCase, override_settings

from stocks import spot_snapshot as snapshot

TARGET = date(2026, 11, 3)
QUOTE_TS = int(datetime(2026, 11, 3, 15, 34, 30).timestamp())


def _row(code="003816", close=4.72, prev=4.76, volume=2045355, amount=960898651.73,
         turnover=0.52, quote_ts=QUOTE_TS, open_price=4.73, high=4.79, low=4.62):
    """构造一条东财原始行。默认值取自 2026-11-03 实测的中国广核。"""
    return {
        "f12": code,
        "f14": "测试",
        "f2": close,
        "f17": open_price,
        "f15": high,
        "f16": low,
        "f5": volume,
        "f6": amount,
        "f8": turnover,
        "f18": prev,
        "f124": quote_ts,
    }


class FetchPaginationTest(SimpleTestCase):
    """分页完整性：任何一条不满足都必须抛错。"""

    def test_default_page_size_matches_server_limit(self):
        """默认分页大小必须等于服务端真实上限。

        2026-11-03 实测：clist/get 无论 pz 传 100 / 200 / 500，服务端一律只返回
        100 行（total=5927）。原先默认 200，于是首页只回 100 行、触发
        「非末页不满页」校验，快照 100% 失败。默认值必须按服务端真实上限取 100。
        """
        self.assertEqual(snapshot.DEFAULT_PAGE_SIZE, 100)

    def _fetch(self, pages, page_size=2):
        """pages 是每页返回的 (total, rows) 列表。"""
        calls = iter(pages)

        def fake(page, size, host=None):
            total, rows = next(calls)
            return {"total": total, "diff": rows}

        with patch.object(snapshot, "_request_page", side_effect=fake):
            return snapshot.fetch_all_spot(page_size=page_size, sleep=lambda _s: None)

    def test_happy_path_collects_all_pages(self):
        result = self._fetch([
            (4, [_row("000001"), _row("000002")]),
            (4, [_row("000003"), _row("000004")]),
        ])
        self.assertEqual(result.raw_rows, 4)
        self.assertEqual(result.total_reported, 4)
        self.assertEqual(result.page_count, 2)

    def test_short_last_page_is_accepted(self):
        result = self._fetch([
            (3, [_row("000001"), _row("000002")]),
            (3, [_row("000003")]),
        ])
        self.assertEqual(result.raw_rows, 3)

    def test_non_last_page_not_full_is_rejected(self):
        with self.assertRaises(snapshot.SpotSnapshotError):
            self._fetch([
                (10, [_row("000001")]),          # 请求 2 行只回 1 行，且不是末页
            ])

    def test_total_drift_between_pages_is_rejected(self):
        with self.assertRaises(snapshot.SpotSnapshotError):
            self._fetch([
                (4, [_row("000001"), _row("000002")]),
                (5, [_row("000003"), _row("000004")]),
            ])

    def test_accumulated_rows_must_match_total(self):
        with self.assertRaises(snapshot.SpotSnapshotError):
            self._fetch([
                (6, [_row("000001"), _row("000002")]),
                (6, [_row("000003"), _row("000004")]),
                (6, []),
            ])

    def test_missing_data_field_is_rejected(self):
        with patch.object(snapshot, "_request_page", return_value={}):
            with self.assertRaises(snapshot.SpotSnapshotError):
                snapshot.fetch_all_spot(sleep=lambda _s: None)

    def test_transient_page_failure_resumes_from_same_page(self):
        """中间某页瞬时失败后，重试应从**同一页**继续，而不是从头再来。

        东财 clist/get 间歇性断连（ConnectionResetError / RemoteDisconnected）。
        全市场要取 60 页，页级重试耗尽就整批放弃的话，已经取到的几十页全部白费，
        一次抖动就足以让快照失败。fetch_all_spot 自身要能扛住中间页的瞬时失败。
        """
        pages = {
            1: (10, [_row("000001"), _row("000002")]),
            2: (10, [_row("000003"), _row("000004")]),
            3: (10, [_row("000005"), _row("000006")]),
            4: (10, [_row("000007"), _row("000008")]),
            5: (10, [_row("000009"), _row("000010")]),
        }
        calls = []

        def flaky(page, size, host=None):
            calls.append(page)
            if page == 3 and calls.count(3) == 1:      # 第 3 页第一次失败
                raise snapshot.SpotSnapshotError("第 3 页取数失败")
            return {"total": pages[page][0], "diff": pages[page][1]}

        with patch.object(snapshot, "_request_page", side_effect=flaky):
            result = snapshot.fetch_all_spot(page_size=2, sleep=lambda _s: None)

        self.assertEqual(result.raw_rows, 10)
        # 第 1、2 页不应被重复请求：失败后从第 3 页续取
        self.assertEqual(calls.count(1), 1)
        self.assertEqual(calls.count(2), 1)
        self.assertEqual(calls.count(3), 2)             # 失败一次后重试同页


class NormalizeTest(SimpleTestCase):
    """单位与数值口径。"""

    def test_volume_is_lots_and_turnover_is_percent(self):
        row = snapshot.normalize_row(_row(volume=2045355, turnover=0.52))
        self.assertIsNotNone(row)
        self.assertEqual(row.volume, 204535500)      # 手 -> 股
        self.assertAlmostEqual(row.turnover, 0.0052)  # 百分数 -> 小数比

    def test_close_dash_is_not_a_numeric_row(self):
        self.assertIsNone(snapshot.normalize_row(_row(close="-")))

    def test_zero_close_is_not_a_numeric_row(self):
        self.assertIsNone(snapshot.normalize_row(_row(close=0)))

    def test_ohlc_inconsistent_row_is_rejected(self):
        # low 高于 close 说明字段错位，不能入库
        self.assertIsNone(snapshot.normalize_row(_row(close=4.72, low=4.90)))

    def test_non_six_digit_code_is_rejected(self):
        self.assertIsNone(snapshot.normalize_row(_row(code="sh600000")))

    def test_quote_moment_parsed_from_f124(self):
        row = snapshot.normalize_row(_row())
        self.assertEqual(row.quote_moment.date(), TARGET)
        self.assertEqual(row.quote_moment.hour, 15)


class QuoteDateTest(SimpleTestCase):
    """目标交易日证明。"""

    def _classification(self, quote_ts=QUOTE_TS, code="000001"):
        return snapshot.classify_rows(
            [_row(code=code, quote_ts=quote_ts)],
            pool_codes=[code],
            no_trade_codes=[],
            delisted_codes=[],
            listing_dates={code: date(2020, 1, 1)},
            target_date=TARGET,
        )

    def test_matching_date_passes(self):
        self.assertIsNone(snapshot.verify_quote_date(self._classification(), TARGET))

    def test_previous_day_snapshot_is_rejected(self):
        stale = int(datetime(2026, 11, 2, 15, 34).timestamp())
        error = snapshot.verify_quote_date(self._classification(quote_ts=stale), TARGET)
        self.assertIsNotNone(error)
        self.assertIn("2026-11-02", error)

    def test_mixed_dates_are_rejected(self):
        stale = int(datetime(2026, 11, 2, 15, 34).timestamp())
        result = snapshot.classify_rows(
            [_row(code="000001"), _row(code="000002", quote_ts=stale)],
            pool_codes=["000001", "000002"],
            no_trade_codes=[],
            delisted_codes=[],
            listing_dates={"000001": date(2020, 1, 1), "000002": date(2020, 1, 1)},
            target_date=TARGET,
        )
        self.assertIsNotNone(snapshot.verify_quote_date(result, TARGET))


class FetchWindowTest(SimpleTestCase):
    """稳定时刻判的是本地墙钟，不是接口里的 f124。"""

    def test_too_early_is_rejected(self):
        early = datetime(2026, 11, 3, 15, 20, 0)
        self.assertIsNotNone(snapshot.check_fetch_window(early, dtime(15, 40)))

    def test_after_stable_time_passes(self):
        late = datetime(2026, 11, 3, 15, 45, 0)
        self.assertIsNone(snapshot.check_fetch_window(late, dtime(15, 40)))


class ClassificationTest(SimpleTestCase):
    """缺失分类：只有「无法解释」才阻断整批。"""

    def _classify(self, rows, pool, no_trade=(), delisted=(), listing=None):
        return snapshot.classify_rows(
            rows,
            pool_codes=pool,
            no_trade_codes=no_trade,
            delisted_codes=delisted,
            listing_dates=listing or {code: date(2020, 1, 1) for code in pool},
            target_date=TARGET,
        )

    def test_delisted_is_expected_missing(self):
        result = self._classify([], ["600001"], delisted=["600001"])
        self.assertEqual(result.delisted, ["600001"])
        self.assertEqual(result.unexplained, [])

    def test_not_listed_is_expected_missing(self):
        result = self._classify(
            [], ["301999"], listing={"301999": date(2026, 11, 10)},
        )
        self.assertEqual(result.not_listed, ["301999"])
        self.assertEqual(result.unexplained, [])

    def test_no_trade_list_explains_absence(self):
        result = self._classify([], ["600002"], no_trade=["600002"])
        self.assertEqual([code for code, _ in result.no_trade], ["600002"])
        self.assertEqual(result.unexplained, [])

    def test_beijing_absence_is_not_unexplained(self):
        # 无成交名单不覆盖北交所，缺了也不能算「无法解释」，否则每天整批失败
        result = self._classify([], ["920992"])
        self.assertEqual(result.bj_unverifiable, ["920992"])
        self.assertEqual(result.unexplained, [])

    def test_unknown_absence_is_unexplained(self):
        result = self._classify([], ["600003"])
        self.assertEqual(result.unexplained, ["600003"])

    def test_dash_close_without_evidence_is_unexplained(self):
        # f2 == "-" 本身不能等同停牌：没有无成交证据时属于「无法解释」
        result = self._classify([_row(code="600004", close="-")], ["600004"])
        self.assertEqual(result.unexplained, ["600004"])
        self.assertEqual(result.invalid, [])

    def test_dash_close_with_no_trade_evidence_is_explained(self):
        result = self._classify(
            [_row(code="600004", close="-")], ["600004"], no_trade=["600004"],
        )
        self.assertEqual([code for code, _ in result.no_trade], ["600004"])
        self.assertEqual(result.unexplained, [])

    def test_out_of_pool_code_is_extra(self):
        result = self._classify([_row(code="000001")], ["600005"])
        self.assertEqual(result.extras, ["000001"])

    def test_duplicate_codes_detected(self):
        result = self._classify(
            [_row(code="000001"), _row(code="000001")], ["000001"],
        )
        self.assertEqual(result.duplicate_codes, ["000001"])


class PriceScaleTest(SimpleTestCase):
    """价格尺度：复用 is_amplified，但新股无基准不算异常。"""

    def _rows(self, close, code="000001"):
        # OHLC 必须自洽，否则会被 normalize_row 当成字段错位丢掉
        row = snapshot.normalize_row(_row(
            code=code, close=close, open_price=close,
            high=round(close * 1.01, 4), low=round(close * 0.99, 4),
        ))
        return [row]

    def test_amplified_row_is_rejected(self):
        accepted, rejected, no_ref = snapshot.check_price_scale(
            self._rows(40.0), {"000001": 4.0}, {"000001": date(2020, 1, 1)}, TARGET,
        )
        self.assertEqual(accepted, [])
        self.assertEqual(len(rejected), 1)
        self.assertEqual(rejected[0]["code"], "000001")
        self.assertEqual(no_ref, [])

    def test_normal_row_passes(self):
        accepted, rejected, _ = snapshot.check_price_scale(
            self._rows(4.72), {"000001": 4.76}, {"000001": date(2020, 1, 1)}, TARGET,
        )
        self.assertEqual(len(accepted), 1)
        self.assertEqual(rejected, [])

    def test_new_listing_without_history_passes(self):
        accepted, rejected, no_ref = snapshot.check_price_scale(
            self._rows(30.0), {}, {"000001": TARGET}, TARGET,
        )
        self.assertEqual(len(accepted), 1)
        self.assertEqual(rejected, [])
        self.assertEqual(no_ref, [])

    def test_missing_reference_is_counted(self):
        _, _, no_ref = snapshot.check_price_scale(
            self._rows(4.72), {}, {"000001": date(2020, 1, 1)}, TARGET,
        )
        self.assertEqual(no_ref, ["000001"])


class GateTest(SimpleTestCase):
    """硬门槛：覆盖不足、重复、无法解释缺失都要整批失败。"""

    def _classification(self, valid_codes, pool, unexplained=()):
        result = snapshot.Classification()
        result.valid = [
            snapshot.normalize_row(_row(code=code)) for code in valid_codes
        ]
        result.unexplained = list(unexplained)
        result.quote_dates = {TARGET.isoformat(): len(valid_codes)}
        return result

    def test_full_coverage_passes(self):
        pool = [f"{i:06d}" for i in range(1, 6)]
        reasons = snapshot.evaluate_gate(
            self._classification(pool, pool), len(pool), len(pool), len(pool), [], [],
        )
        self.assertEqual(reasons, [])

    def test_empty_pool_fails(self):
        reasons = snapshot.evaluate_gate(
            snapshot.Classification(), 0, 0, 0, [], [],
        )
        self.assertTrue(any("股票池为空" in reason for reason in reasons))

    def test_low_coverage_fails(self):
        pool = [f"{i:06d}" for i in range(1, 101)]
        valid = pool[:50]
        reasons = snapshot.evaluate_gate(
            self._classification(valid, pool), len(pool), len(valid), len(valid), [], [],
        )
        self.assertTrue(any("有效覆盖" in reason for reason in reasons))

    def test_single_unexplained_missing_is_tolerated(self):
        """少量未解释缺失不再让整批失败（阈值改为比例 + 绝对条数双门槛）。

        原先 MAX_UNEXPLAINED_RATIO=0.0，一只未解释缺失就整批失败。实测标定
        后放宽：8 只停牌股（占 5577 只的 0.14%）属正常波动。
        """
        pool = [f"{i:06d}" for i in range(1, 11)]
        valid = pool[:9]
        reasons = snapshot.evaluate_gate(
            self._classification(valid, pool, unexplained=["000010"]),
            len(pool), len(valid), len(valid), [], [],
        )
        self.assertFalse(any("无法解释" in reason for reason in reasons))

    def test_few_unexplained_missing_is_tolerated(self):
        """少量无法解释的缺失不应让整批失败。

        2026-11-03 实测：8 只沪深停牌股（000831、002717、601326…）因
        StockNoTradeDaily 在收盘后采集时无法识别（全零报价被 09:05 早盘门槛
        排除），会被判成「无法解释」。占股票池 0.14%，属正常波动。
        门槛改为「比例 + 绝对上限」：两者都超才失败。
        """
        pool = [f"{i:06d}" for i in range(1, 5578)]
        valid = pool[:-8]
        reasons = snapshot.evaluate_gate(
            self._classification(valid, pool, unexplained=pool[-8:]),
            len(pool), len(valid), len(valid), [], [],
        )
        self.assertFalse(any("无法解释" in reason for reason in reasons))

    def test_too_many_unexplained_missing_fails(self):
        """比例与条数都超才整批失败——防止接口只回了几百行被当成成功。"""
        pool = [f"{i:06d}" for i in range(1, 201)]
        valid = pool[:100]                       # 未解释 100 只 > 50 条上限
        reasons = snapshot.evaluate_gate(
            self._classification(valid, pool, unexplained=pool[100:]),
            len(pool), len(valid), len(valid), [], [],
        )
        self.assertTrue(any("无法解释" in reason for reason in reasons))

    def test_large_pool_small_unexplained_fails_on_count(self):
        """条数超上限时，即使比例很小也要失败（比例会被大池子稀释）。"""
        pool = [f"{i:06d}" for i in range(1, 5001)]
        valid = pool[:-60]                        # 未解释 60 只 > 50 条上限
        reasons = snapshot.evaluate_gate(
            self._classification(valid, pool, unexplained=pool[-60:]),
            len(pool), len(valid), len(valid), [], [],
        )
        self.assertTrue(any("无法解释" in reason for reason in reasons))

    def test_unexplained_ratio_limit_is_configurable(self):
        """比例上限必须大于 0：0 意味着任何一只未解释缺失都失败，等于没有容错。"""
        self.assertGreater(snapshot.MAX_UNEXPLAINED_RATIO, 0)

    def test_row_count_mismatch_fails(self):
        pool = ["000001"]
        reasons = snapshot.evaluate_gate(
            self._classification(pool, pool), 1, 2, 1, [], [],
        )
        self.assertTrue(any("total" in reason for reason in reasons))


class BatchFileTest(SimpleTestCase):
    """批次落盘：CSV 契约、原子发布、manifest 状态。"""

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="spot-snapshot-")
        self.addCleanup(shutil.rmtree, self.root, True)
        self.override = override_settings(BASE_DIR=self.root)
        self.override.enable()
        self.addCleanup(self.override.disable)

    def test_csv_matches_loader_contract(self):
        row = snapshot.normalize_row(_row())
        staging, manifest = snapshot.write_staging_batch(
            "b1", TARGET, [row], {"pool_codes": 1},
        )
        path = os.path.join(staging, "csv", "003816.csv")
        with open(path, "r", encoding="utf-8-sig", newline="") as handle:
            records = list(csv.reader(handle))
        self.assertEqual(records[0], list(snapshot.CSV_COLUMNS))
        self.assertEqual(records[1][0], "003816")
        # 日期格式必须与 save_to_csv 一致，装载器按这个格式解析
        self.assertEqual(records[1][1], "2026-11-03 00:00:00")
        self.assertEqual(records[1][2], "4.73")
        self.assertEqual(records[1][6], "204535500")
        self.assertEqual(manifest["state"], "ready")
        self.assertEqual(manifest["written_codes"], 1)

    def test_staging_is_invisible_before_publish(self):
        row = snapshot.normalize_row(_row())
        snapshot.write_staging_batch("b2", TARGET, [row], {})
        self.assertEqual(snapshot.iter_batches(), [])

    def test_publish_then_list(self):
        row = snapshot.normalize_row(_row())
        staging, _ = snapshot.write_staging_batch("b3", TARGET, [row], {"pool_codes": 1})
        final = snapshot.publish_batch(staging, TARGET, "b3")
        self.assertTrue(os.path.isdir(final))
        batches = snapshot.iter_batches()
        self.assertEqual(len(batches), 1)
        self.assertEqual(batches[0]["batch_id"], "b3")
        self.assertEqual(batches[0]["state"], "ready")

    def test_publish_refuses_existing_directory(self):
        row = snapshot.normalize_row(_row())
        staging, _ = snapshot.write_staging_batch("b4", TARGET, [row], {})
        snapshot.publish_batch(staging, TARGET, "b4")
        staging2, _ = snapshot.write_staging_batch("b4", TARGET, [row], {})
        with self.assertRaises(snapshot.SpotSnapshotError):
            snapshot.publish_batch(staging2, TARGET, "b4")

    def test_update_manifest_is_atomic_and_persisted(self):
        row = snapshot.normalize_row(_row())
        staging, _ = snapshot.write_staging_batch("b5", TARGET, [row], {})
        final = snapshot.publish_batch(staging, TARGET, "b5")
        updated = snapshot.update_manifest(final, state="loading", load_job_id="job-1")
        self.assertEqual(updated["state"], "loading")
        self.assertEqual(snapshot.read_manifest(final)["load_job_id"], "job-1")
        self.assertFalse(os.path.exists(os.path.join(final, "manifest.json.tmp")))

    def test_find_batch_by_target_date(self):
        row = snapshot.normalize_row(_row())
        staging, _ = snapshot.write_staging_batch("b6", TARGET, [row], {})
        snapshot.publish_batch(staging, TARGET, "b6")
        self.assertIsNotNone(snapshot.find_batch(TARGET))
        self.assertIsNone(snapshot.find_batch(date(2026, 11, 4)))

    def test_stale_staging_with_ready_manifest_is_cleaned(self):
        row = snapshot.normalize_row(_row())
        staging, _ = snapshot.write_staging_batch("b7", TARGET, [row], {})
        old = 0
        os.utime(staging, (old, old))
        self.assertEqual(snapshot.cleanup_staging(older_than_hours=1), 1)
        self.assertFalse(os.path.exists(staging))


class UniqueCodesTest(SimpleTestCase):
    """统计接口返回的唯一代码数。

    fetched.rows 是东财原始 dict（用 row.get("f12") 取代码），
    不是 NormalizedRow；早前误写成 row.code，取数成功后立刻抛
    AttributeError: 'dict' object has no attribute 'code'，快照 100% 失败。
    """

    def test_counts_unique_codes_from_raw_rows(self):
        from stocks.tasks.spot_snapshot_update import _count_unique_codes

        rows = [
            {"f12": "000001"},
            {"f12": "000001"},
            {"f12": "000002"},
            {"f12": None},
            {},
        ]
        self.assertEqual(_count_unique_codes(rows), 2)

    def test_empty_rows(self):
        from stocks.tasks.spot_snapshot_update import _count_unique_codes

        self.assertEqual(_count_unique_codes([]), 0)


# ---------------------------------------------------------------------------
# 2026-11-03 实现审查后的回归测试
#
# 覆盖三个 P1 与相关门槛修正：
#   1. 任务表读不出来时不许报成功（任务成功 ≠ 数据可信）；
#   2. 已有 LoadJob 在途时不得重复提交装载；
#   3. 行情时间覆盖不足时日期证明必须失效，且昨收对账能顶上；
#   4. 「无法解释缺失」的双门槛不能被大池子稀释掉。
# ---------------------------------------------------------------------------


def _normalized(code="000001", close=4.72, prev_close=4.76, quote_ts=QUOTE_TS):
    return snapshot.NormalizedRow(
        code=code, open=4.73, close=close, high=4.79, low=4.62,
        volume=100, amount=1000.0, turnover=0.005,
        quote_moment=(datetime.fromtimestamp(quote_ts) if quote_ts else None),
        raw={}, prev_close=prev_close,
    )


class QuoteDateCoverageTest(SimpleTestCase):
    """行情时间覆盖不足时，日期证明不能自动退化成「有一行对得上就算过」。"""

    def test_sparse_quote_dates_are_rejected(self):
        """5000 行只有 1 行带 f124，必须整批拒绝。

        原实现按「带 f124 的行里有多少属于目标日」判定，于是接口一旦不再返回
        f124（或只对个别股票返回），判据会退化成一行对得上就放行——正是 P0-2
        要防的「没有证明数据属于目标交易日」。
        """
        result = snapshot.Classification()
        result.quote_dates = {TARGET.isoformat(): 1}
        result.valid = [1] * 5000
        error = snapshot.verify_quote_date(result, TARGET)
        self.assertIsNotNone(error)
        self.assertIn("覆盖不足", error)

    def test_coverage_error_helper_matches_verifier(self):
        result = snapshot.Classification()
        result.quote_dates = {TARGET.isoformat(): 1}
        result.valid = [1] * 5000
        self.assertIsNotNone(snapshot.quote_date_coverage_error(result))
        result.valid = [1] * 5000
        result.quote_dates = {TARGET.isoformat(): 5000}
        self.assertIsNone(snapshot.quote_date_coverage_error(result))

    def test_full_coverage_still_passes(self):
        result = snapshot.Classification()
        result.quote_dates = {TARGET.isoformat(): 100}
        result.valid = [1] * 100
        self.assertIsNone(snapshot.verify_quote_date(result, TARGET))


class PrevCloseAlignmentTest(SimpleTestCase):
    """昨收对账：不依赖 f124 的独立日期证明。"""

    def _rows(self, count=40, stale=False):
        rows = []
        previous = {}
        for i in range(1, count + 1):
            code = f"{i:06d}"
            base = 10.0 + i
            close = base if stale else base - 0.5
            rows.append(_normalized(code=code, close=close, prev_close=base))
            previous[code] = base
        return rows, previous

    def test_todays_close_is_accepted(self):
        rows, previous = self._rows()
        self.assertIsNone(
            snapshot.verify_prev_close_alignment(rows, previous, TARGET)
        )

    def test_previous_day_leftover_is_rejected(self):
        """收盘价仍等于上一交易日收盘价 → 这是旧快照，必须拒绝。"""
        rows, previous = self._rows(stale=True)
        error = snapshot.verify_prev_close_alignment(rows, previous, TARGET)
        self.assertIsNotNone(error)
        self.assertIn("上一交易日", error)

    def test_too_few_samples_is_rejected(self):
        rows, previous = self._rows(count=3)
        error = snapshot.verify_prev_close_alignment(rows, previous, TARGET)
        self.assertIsNotNone(error)
        self.assertIn("样本不足", error)

    def test_rows_without_prev_close_are_not_samples(self):
        """没有 f18 的行不能参与对账——它们提供不了任何证据。"""
        rows = [_normalized(code=f"{i:06d}", prev_close=None) for i in range(1, 11)]
        error = snapshot.verify_prev_close_alignment(rows, {}, TARGET)
        self.assertIsNotNone(error)
        self.assertIn("样本不足", error)

    def test_scale_mismatch_is_rejected(self):
        """f18 与库里的历史收盘价口径不一致时不能作为证明。"""
        rows = [_normalized(code=f"{i:06d}", close=10.0, prev_close=99.0)
                for i in range(1, 11)]
        previous = {f"{i:06d}": 10.0 for i in range(1, 11)}
        error = snapshot.verify_prev_close_alignment(rows, previous, TARGET)
        self.assertIsNotNone(error)


class UnexplainedThresholdTest(SimpleTestCase):
    """「无法解释缺失」的双门槛不能被大池子稀释。"""

    def _classification(self, valid, pool, unexplained=()):
        result = snapshot.Classification()
        result.valid = list(valid)
        result.unexplained = list(unexplained)
        result.duplicate_codes = []
        result.invalid = []
        return result

    def test_large_pool_same_missing_count_still_fails(self):
        """池子变大不应让同样数量的缺失更容易通过。

        原实现用 AND（比例超 **且** 条数超才失败），池 20000 / 缺失 60 只时
        比例只有 0.30%，被判为放行——与「绝对条数防稀释」的意图正好相反。
        """
        pool = [f"{i:06d}" for i in range(1, 20001)]
        valid = pool[:-60]
        reasons = snapshot.evaluate_gate(
            self._classification(valid, pool, unexplained=pool[-60:]),
            len(pool), len(valid), len(valid), [], [],
        )
        self.assertTrue(any("无法解释" in reason for reason in reasons))

    def test_ratio_applies_once_missing_is_meaningful(self):
        """比例门槛只在缺失量足够多时生效，小池子缺一两只不算大面积缺失。"""
        pool = [f"{i:06d}" for i in range(1, 11)]
        valid = pool[:9]
        reasons = snapshot.evaluate_gate(
            self._classification(valid, pool, unexplained=["000010"]),
            len(pool), len(valid), len(valid), [], [],
        )
        self.assertFalse(any("无法解释" in reason for reason in reasons))

    def test_ratio_applies_with_enough_missing_rows(self):
        """缺失量足够多时，比例超限必须拦下（防止只回了几百行）。"""
        pool = [f"{i:06d}" for i in range(1, 101)]
        valid = pool[:90]
        reasons = snapshot.evaluate_gate(
            self._classification(valid, pool, unexplained=pool[90:]),
            len(pool), len(valid), len(valid), [], [],
        )
        self.assertTrue(any("无法解释" in reason for reason in reasons))


class TaskBindingTest(SimpleTestCase):
    """任务与 LoadJob 的关联：查不到就不能报成功。"""

    def _task(self):
        from stocks.tasks.spot_snapshot_update import SpotSnapshotTask

        task = SpotSnapshotTask(None)
        task.task_id = "task-1"
        return task

    def test_db_read_failure_is_not_success(self):
        """任务表读不出来时必须报失败。

        `load_job_id` 的回填是尽力而为的（`_update_task_load_state` 内部吞
        异常），任务表被锁或迁移未完成时回填会真的失败。此时报成功，界面显示
        成「下载完成但没入库」，恢复器也不知道该找哪个 job。
        """
        task = self._task()
        with patch("stocks.models.Task.objects.filter", side_effect=RuntimeError("db down")):
            self.assertFalse(task._verify_task_binding("job-1"))
        self.assertIn("load_job_id", task.last_error)

    def test_missing_task_row_is_not_success(self):
        task = self._task()
        with patch("stocks.models.Task.objects.filter") as filtered:
            filtered.return_value.values_list.return_value.first.return_value = None
            with patch(
                "stocks.tasks.tasksOrm.QtasksOrm.get_instance"
            ) as orm_factory:
                orm_factory.return_value.update_task_load_state.return_value = 0
                self.assertFalse(task._verify_task_binding("job-1"))
        self.assertIn("未能关联", task.last_error)

    def test_matching_job_id_passes(self):
        task = self._task()
        with patch("stocks.models.Task.objects.filter") as filtered:
            filtered.return_value.values_list.return_value.first.return_value = "job-1"
            self.assertTrue(task._verify_task_binding("job-1"))

    def test_conflicting_job_id_fails(self):
        task = self._task()
        with patch("stocks.models.Task.objects.filter") as filtered:
            filtered.return_value.values_list.return_value.first.return_value = "other-job"
            self.assertFalse(task._verify_task_binding("job-1"))
        self.assertIn("另一个 LoadJob", task.last_error)


class ResumeExistingTest(SimpleTestCase):
    """同日批次已存在时：不得重复提交装载。"""

    def _task(self):
        from stocks.tasks.spot_snapshot_update import SpotSnapshotTask

        task = SpotSnapshotTask(None)
        task.task_id = "task-1"
        return task

    def _manifest(self, state="loading"):
        return {
            "state": state,
            "batch_id": "b1",
            "load_job_id": "job-1",
            "load_attempts": 1,
            "directory": "/tmp/does-not-matter",
        }

    def _job(self, status):
        class FakeJob:
            def __init__(self):
                self.job_id = "job-1"
                self.status = status

        return FakeJob()

    def test_in_flight_job_is_not_resubmitted(self):
        """LoadJob 还在跑时必须幂等成功，不能再提交一次。

        装载链路是单并发的，重复提交会把同一个批次排到队尾，并让同一个
        append_path 被两个作业先后处理。
        """
        from stocks import spot_snapshot as snapshot
        from stocks.tasks.spot_snapshot_update import SpotSnapshotTask

        task = self._task()
        with patch.object(snapshot, "submit_load") as submit, \
             patch.object(SpotSnapshotTask, "_existing_load_job",
                          return_value=self._job("running")), \
             patch.object(SpotSnapshotTask, "_verify_task_binding", return_value=True):
            self.assertTrue(task._resume_existing(self._manifest(), TARGET))
        submit.assert_not_called()

    def test_queued_job_is_not_resubmitted(self):
        from stocks import spot_snapshot as snapshot
        from stocks.tasks.spot_snapshot_update import SpotSnapshotTask

        task = self._task()
        with patch.object(snapshot, "submit_load") as submit, \
             patch.object(SpotSnapshotTask, "_existing_load_job",
                          return_value=self._job("queued")), \
             patch.object(SpotSnapshotTask, "_verify_task_binding", return_value=True):
            self.assertTrue(task._resume_existing(self._manifest(), TARGET))
        submit.assert_not_called()

    def test_completed_job_is_bound_not_resubmitted(self):
        from stocks import spot_snapshot as snapshot
        from stocks.tasks.spot_snapshot_update import SpotSnapshotTask

        task = self._task()
        with patch.object(snapshot, "submit_load") as submit, \
             patch.object(snapshot, "update_manifest"), \
             patch.object(SpotSnapshotTask, "_existing_load_job",
                          return_value=self._job("completed")), \
             patch.object(SpotSnapshotTask, "_bind_completed", return_value=True):
            self.assertTrue(task._resume_existing(self._manifest(), TARGET))
        submit.assert_not_called()

    def test_failed_job_is_resubmitted(self):
        """LoadJob 失败时应当重提装载。"""
        from stocks import spot_snapshot as snapshot
        from stocks.tasks.spot_snapshot_update import SpotSnapshotTask

        task = self._task()
        with patch.object(snapshot, "submit_load", return_value="job-2") as submit, \
             patch.object(snapshot, "update_manifest"), \
             patch.object(SpotSnapshotTask, "_existing_load_job",
                          return_value=self._job("failed")), \
             patch.object(SpotSnapshotTask, "_verify_task_binding", return_value=True):
            self.assertTrue(task._resume_existing(self._manifest(), TARGET))
        submit.assert_called_once()

    def test_attempts_cap_blocks_further_submission(self):
        """重试次数达到上限后不再自动提交，交给人工。"""
        from stocks import spot_snapshot as snapshot
        from stocks.tasks.spot_snapshot_update import SpotSnapshotTask

        manifest = self._manifest(state="ready")
        manifest["load_attempts"] = snapshot.MAX_LOAD_ATTEMPTS
        task = self._task()
        with patch.object(snapshot, "submit_load") as submit, \
             patch.object(SpotSnapshotTask, "_existing_load_job", return_value=None):
            self.assertFalse(task._resume_existing(manifest, TARGET))
        submit.assert_not_called()
        self.assertIn("上限", task.last_error)


class BatchResetTest(SimpleTestCase):
    """批次复位：`needs_attention` 是自动重试的终点，必须有显式的复位入口。"""

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="spot-snapshot-reset-")
        self.addCleanup(shutil.rmtree, self.root, True)
        self.override = override_settings(BASE_DIR=self.root)
        self.override.enable()
        self.addCleanup(self.override.disable)

    def _batch(self, state="needs_attention"):
        batch_id = "spot_reset_test"
        target = date(2026, 11, 3)
        directory = snapshot.batch_dir(target, batch_id)
        os.makedirs(directory, exist_ok=True)
        # update_manifest 要求 manifest 已存在，先写一份初始的
        snapshot._atomic_write_text(
            os.path.join(directory, "manifest.json"),
            json.dumps({
                "schema_version": 1,
                "batch_id": batch_id,
                "target_date": target.isoformat(),
                "state": state,
                "load_attempts": 3,
                "load_job_id": "",
                "error_message": "装载失败三次",
            }, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        )
        return directory, batch_id

    def test_reset_returns_batch_to_ready(self):
        directory, batch_id = self._batch()
        updated = snapshot.reset_batch(directory)
        self.assertEqual(updated["state"], "ready")
        self.assertEqual(updated["load_attempts"], 0)
        self.assertEqual(updated["error_message"], "")

    def test_reset_rejects_states_that_need_no_reset(self):
        directory, _ = self._batch(state="completed")
        with self.assertRaises(snapshot.SpotSnapshotError):
            snapshot.reset_batch(directory)

    def test_load_failed_state_is_written(self):
        """状态机里的 load_failed 原本只被读、从不被写。"""
        directory, _ = self._batch(state="loading")
        snapshot.mark_batch_load_failed(directory, "导入失败")
        manifest = snapshot.read_manifest(directory)
        self.assertEqual(manifest["state"], "load_failed")
        self.assertIn("导入失败", manifest["error_message"])
