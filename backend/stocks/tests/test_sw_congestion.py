"""申万行业拥挤度计算与查询接口的测试。

覆盖三件最容易出错的地方：
1. 分位数定义（mid-rank）与并列值处理；
2. 一级/二级行业必须**各自独立聚合**，不能互相污染；
3. 接口的日期窗口与参数校验语义。
"""

import sys
import types
from datetime import date, datetime
from unittest.mock import patch

from django.test import SimpleTestCase

from stocks import sw_congestion
from stocks.sw_congestion import (
    CONGESTION_THRESHOLD,
    HISTORY_START,
    LEVEL_FIRST,
    LEVEL_SECOND,
    CongestionError,
    compute_rows,
    expanding_percentiles,
    industry_code,
    percentile,
    refresh,
)
from stocks.tasks.sw_congestion_update import sw_congestion_job
from stocks.trading_calendar import CalendarSyncError


class PercentileTests(SimpleTestCase):
    def test_empty_series_has_no_percentile(self):
        self.assertIsNone(percentile([], 1.0))

    def test_single_value_ranks_first(self):
        # 只有一个观测值时它既是最小也是最大，平均秩为 1 → 100 分位。
        self.assertEqual(percentile([5.0], 5.0), 100.0)

    def test_average_rank_handles_ties(self):
        # [1,2,2,3] 中 2 的名次区间是 [2,3]，平均秩 2.5 → 2.5/4 = 62.5%
        self.assertEqual(percentile([1.0, 2.0, 2.0, 3.0], 2.0), 62.5)

    def test_highest_value_is_100(self):
        self.assertEqual(percentile([1.0, 2.0, 3.0], 3.0), 100.0)

    def test_lowest_value_ranks_first(self):
        # 最小值名次为 1 → 1/3 ≈ 33.3%（不是 0：它确实排在历史序列的最低位）
        self.assertAlmostEqual(percentile([1.0, 2.0, 3.0], 1.0), 100.0 / 3.0)

    def test_percentile_is_monotonic(self):
        series = [1.0, 2.0, 3.0, 4.0]
        values = [percentile(series, v) for v in series]
        self.assertEqual(values, sorted(values))
        self.assertLess(values[0], values[-1])


class ExpandingPercentileTests(SimpleTestCase):
    """扩张窗口分位：历史值只由当日及以前的数据决定。"""

    SERIES = [3.0, 1.0, 2.0, 2.0, 5.0]

    def test_each_point_matches_percentile_of_its_prefix(self):
        result = expanding_percentiles(self.SERIES)

        for index, value in enumerate(self.SERIES):
            expected = percentile(sorted(self.SERIES[:index + 1]), value)
            self.assertAlmostEqual(result[index], expected, places=9)

    def test_future_values_do_not_change_history(self):
        past = expanding_percentiles([1.0, 2.0, 3.0])
        extended = expanding_percentiles([1.0, 2.0, 3.0, 100.0])

        self.assertEqual(past, extended[:3])

    def test_first_value_is_100(self):
        self.assertEqual(expanding_percentiles([5.0]), [100.0])

    def test_empty_series_has_no_percentiles(self):
        self.assertEqual(expanding_percentiles([]), [])


class IndustryCodeTests(SimpleTestCase):
    def test_level_one_uses_name(self):
        self.assertEqual(industry_code(LEVEL_FIRST, "传媒"), "L1:传媒")

    def test_level_two_uses_index_code(self):
        self.assertEqual(industry_code(LEVEL_SECOND, "801766.SI"), "L2:801766.SI")

    def test_unknown_level_rejected(self):
        with self.assertRaises(CongestionError):
            industry_code("3", "x")


class _FakeConn:
    """最小化的 ClickHouse 客户端替身：只回答两个固定查询。"""

    def __init__(self, daily_rows, code_map):
        self.daily_rows = daily_rows
        self.code_map = code_map
        self.inserted = []

    def execute_iter(self, sql, params=None):
        # 补上 grouping 标记列：一级行为 1、二级行为 0。
        rows = []
        for row in self.daily_rows:
            day, lvl1, lvl2, count, eq, ap = row
            rows.append((day, lvl1, lvl2, 1 if not lvl2 else 0, count, eq, ap))
        return iter(rows)

    def execute(self, sql, params=None):
        if "argMax(industry_name" in sql:
            return [(name, code) for name, code in self.code_map.items()]
        if sql.strip().upper().startswith("INSERT"):
            self.inserted.extend(params or [])
            return None
        return []

    def execute_iter_select(self):
        return iter(())


class ComputeRowsTests(SimpleTestCase):
    """一级与二级必须各自聚合：同一个二级只能往它自己那行写一次。"""

    def _conn(self):
        # 一天、一个一级（传媒）下挂两个二级（影视院线、数字媒体）。
        daily = [
            ("2026-01-05 00:00:00", "传媒", "", 130, 0.05, 4.0),
            ("2026-01-05 00:00:00", "传媒", "影视院线", 19, 0.12, 1.2),
            ("2026-01-05 00:00:00", "传媒", "数字媒体", 14, 0.08, 0.7),
        ]
        codes = {"影视院线": "801766.SI", "数字媒体": "801767.SI"}
        return _FakeConn(daily, codes)

    def test_each_industry_written_once_per_day(self):
        rows = compute_rows(self._conn(), start="2026-01-01", end="2026-01-05")

        # 1 个一级 + 2 个二级 = 3 行
        self.assertEqual(len(rows), 3)
        codes = [row[0] for row in rows]
        self.assertEqual(len(set(codes)), 3)
        self.assertIn("L1:传媒", codes)
        self.assertIn("L2:801766.SI", codes)
        self.assertIn("L2:801767.SI", codes)

    def test_first_level_uses_all_constituents_not_average_of_second_level(self):
        rows = compute_rows(self._conn(), start="2026-01-01", end="2026-01-05")
        first = next(row for row in rows if row[0] == "L1:传媒")

        # 一级等权换手率必须是 130 只成分股的均值 0.05，
        # 而不是两个二级均值 (0.12+0.08)/2 = 0.10。
        self.assertAlmostEqual(first[5], 0.05, places=6)
        self.assertEqual(first[9], 130)

    def test_second_level_carries_parent_and_count(self):
        rows = compute_rows(self._conn(), start="2026-01-01", end="2026-01-05")
        cinema = next(row for row in rows if row[0] == "L2:801766.SI")

        self.assertEqual(cinema[1], "影视院线")
        self.assertEqual(cinema[2], LEVEL_SECOND)
        self.assertEqual(cinema[3], "传媒")
        self.assertEqual(cinema[9], 19)

    def test_second_level_without_index_code_is_skipped(self):
        conn = _FakeConn(
            [
                ("2026-01-05 00:00:00", "传媒", "", 19, 0.12, 1.2),
                ("2026-01-05 00:00:00", "传媒", "影视院线", 19, 0.12, 1.2),
            ],
            {},   # 没有名称→代码映射
        )
        rows = compute_rows(conn, start="2026-01-01", end="2026-01-05")

        # 二级因缺少申万指数代码被跳过，只剩一级行业那一行。
        self.assertEqual([row[0] for row in rows], ["L1:传媒"])

    def test_empty_range_raises(self):
        conn = _FakeConn([], {})
        with self.assertRaises(CongestionError):
            compute_rows(conn, start="2026-01-01", end="2026-01-05")

    def test_historical_quantile_uses_only_data_available_that_day(self):
        """第一天的分位不能被第二天的高值压下去（否则回测就是前视）。

        旧口径把两天的值放在一起排序：第一天换手率 0.01 在 [0.01, 0.10]
        中排 50 分位。扩张窗口下第一天只有自己，应为 100 分位。
        """
        conn = _FakeConn(
            [
                ("2026-01-05 00:00:00", "传媒", "", 130, 0.01, 4.0),
                ("2026-01-06 00:00:00", "传媒", "", 130, 0.10, 4.0),
            ],
            {},
        )
        rows = compute_rows(conn, start="2026-01-01", end="2026-01-06")

        first_day = next(row for row in rows if row[4].day == 5)
        self.assertEqual(first_day[7], 100.0)
        self.assertEqual(first_day[8], 100.0)


class RefreshTests(SimpleTestCase):
    def test_refresh_writes_rows_and_reports_range(self):
        conn = _FakeConn(
            [
                ("2026-01-05 00:00:00", "传媒", "", 130, 0.05, 4.0),
                ("2026-01-06 00:00:00", "传媒", "", 130, 0.06, 4.1),
            ],
            {},
        )
        result = refresh(conn, start="2026-01-01", end="2026-01-06")

        self.assertEqual(result["rows"], 2)
        self.assertEqual(result["industries"], 1)
        self.assertEqual(result["dateStart"], "2026-01-05")
        self.assertEqual(result["dateEnd"], "2026-01-06")
        self.assertEqual(len(conn.inserted), 2)

    def test_date_column_is_datetime_not_string(self):
        conn = _FakeConn([("2026-01-05 00:00:00", "传媒", "", 130, 0.05, 4.0)], {})
        refresh(conn, start="2026-01-01", end="2026-01-06")

        self.assertIsInstance(conn.inserted[0][4], datetime)


class ThresholdTests(SimpleTestCase):
    def test_threshold_is_eighty(self):
        self.assertEqual(CONGESTION_THRESHOLD, 80.0)


class _ValidationConn:
    """按校验 SQL 返回固定结果，避免测试依赖 ClickHouse。"""

    def __init__(self, *, latest="2026-11-17", target_count=1,
                 daily_stocks=100, matched_stocks=96, industry_count=10,
                 second_level=True):
        self.latest = latest
        self.target_count = target_count
        self.daily_stocks = daily_stocks
        self.matched_stocks = matched_stocks
        self.industry_count = industry_count
        self.second_level = second_level

    def execute(self, sql, params=None):
        if "max(date) FROM stock_daily" in sql:
            return [(self.latest,)] if self.latest else []
        if "count() FROM stock_daily WHERE date" in sql:
            return [(self.target_count,)]
        if "count() FROM sw_industry_stocks" in sql:
            return [(self.industry_count,)]
        if "argMax(industry_name" in sql:
            return [("影视院线", "801766.SI")] if self.second_level else []
        # 分母查询：带 stock_info_v JOIN 的那条是沪深在册股票口径；
        # matched 那条是 uniqExact(code)+INNER JOIN sw_industry_stocks。
        if "uniqExact(d.code)" in sql and "stock_info_v" in sql:
            return [(self.daily_stocks,)]
        if "uniqExact(code)" in sql and "INNER JOIN" in sql:
            return [(self.matched_stocks,)]
        raise AssertionError(f"unexpected SQL: {sql}")


class ValidateCongestionSourcesTests(SimpleTestCase):
    CALENDAR = {date(2026, 11, 16): True, date(2026, 11, 17): True}
    NOW = datetime(2026, 11, 17, 18, 0)

    def _validate(self, conn, calendar=None, projected=None, now=None):
        with patch(
            "stocks.sw_congestion.get_published_calendar",
            return_value=calendar if calendar is not None else self.CALENDAR,
        ), patch(
            "stocks.sw_congestion.get_projected_days",
            return_value=projected or set(),
        ):
            return sw_congestion.validate_congestion_sources(
                conn, now=now or self.NOW,
            )

    def test_ready_when_target_daily_mapping_and_industry_are_complete(self):
        result = self._validate(_ValidationConn())

        self.assertTrue(result["ready"])
        self.assertEqual(result["status"], "ready")
        self.assertEqual(result["checks"]["targetDate"], "2026-11-17")
        self.assertEqual(result["checks"]["mappingRate"], 96.0)
        self.assertEqual(result["checks"]["minimumMappingRate"], 95.0)

    def test_stock_daily_behind_target_is_incomplete(self):
        result = self._validate(_ValidationConn(latest="2026-11-14"))

        self.assertEqual(result["status"], "incomplete")
        self.assertIn("落后于目标交易日", " ".join(result["issues"]))

    def test_target_date_without_daily_is_incomplete(self):
        result = self._validate(_ValidationConn(target_count=0))

        self.assertEqual(result["status"], "incomplete")
        self.assertFalse(result["checks"]["targetDateHasData"])

    def test_empty_industry_mapping_is_incomplete(self):
        result = self._validate(_ValidationConn(industry_count=0))

        self.assertEqual(result["status"], "incomplete")
        self.assertFalse(result["checks"]["industryMappingReady"])

    def test_empty_second_level_mapping_is_incomplete(self):
        result = self._validate(_ValidationConn(second_level=False))

        self.assertEqual(result["status"], "incomplete")
        self.assertFalse(result["checks"]["secondLevelMappingReady"])

    def test_mapping_rate_below_threshold_is_incomplete(self):
        result = self._validate(_ValidationConn(daily_stocks=100, matched_stocks=94))

        self.assertEqual(result["status"], "incomplete")
        self.assertFalse(result["ready"])
        self.assertIn("低于 95%", " ".join(result["issues"]))

    def test_beijing_stocks_excluded_from_denominator(self):
        """分母只数沪深在册股票，北交所行情不得把匹配率稀释到门槛以下。

        用方言 SQL 守门：分母查询必须 JOIN stock_info_v 且限定 market IN
        ('SH','SZ')，否则即便数值口径对，日后被改回全市场分母也会让本用例失败。
        """
        captured = []

        class RecordingConn(_ValidationConn):
            def execute(self, sql, params=None):
                if "uniqExact(d.code)" in sql and "stock_info_v" in sql:
                    captured.append(sql)
                return super().execute(sql, params=params)

        # 分母 5217（沪深）、matched 5215；北交所另有 355 只不在分母里。
        result = self._validate(RecordingConn(daily_stocks=5217, matched_stocks=5215))

        self.assertTrue(result["ready"])
        self.assertEqual(result["checks"]["mappingRate"], 99.96)
        self.assertEqual(result["checks"]["dailyStocks"], 5217)
        self.assertTrue(captured, "分母查询没有走 stock_info_v 口径")
        self.assertIn("market IN ('SH', 'SZ')", captured[0])

    def test_non_trading_day_falls_back_to_latest_open_day(self):
        """周末/节假日当天仍要按「最近一个已开市日」校验。

        2026-11-22（周六）就是这个场景：11-19、11-20 两天因源数据未就绪
        连续失败，周六若以「非交易日」跳过，这两天就永久漏在表外
        （sw_congestion 停在 11-18）。周末补算正是补缺口的时机。
        """
        calendar = {
            date(2026, 11, 20): True,
            date(2026, 11, 21): False,   # 周五假休
            date(2026, 11, 22): False,   # 周六
        }
        result = self._validate(
            _ValidationConn(latest="2026-11-20", target_count=1),
            calendar=calendar,
            now=datetime(2026, 11, 22, 10, 0),
        )

        self.assertTrue(result["ready"])
        self.assertEqual(result["status"], "ready")
        self.assertEqual(result["checks"]["targetDate"], "2026-11-20")

    def test_calendar_error_is_raised_for_caller_to_return_503(self):
        with patch(
            "stocks.sw_congestion.get_published_calendar",
            side_effect=CalendarSyncError("日历快照不可用"),
        ):
            with self.assertRaises(CalendarSyncError):
                sw_congestion.validate_congestion_sources(_ValidationConn(), now=self.NOW)


class SwCongestionJobPreflightTests(SimpleTestCase):
    READY = {
        "ready": True,
        "status": "ready",
        "message": "源数据完整，可以重算",
        "checks": {},
        "issues": [],
    }

    def _run(self, *, source_result=None, source_error=None, conn_error=None,
             force=False, stored_date=None):
        conn = object()
        with patch("stocks.tasks.sw_congestion_update.get_conn") as get_conn, \
             patch("stocks.tasks.sw_congestion_update.put_conn") as put_conn, \
             patch("stocks.tasks.sw_congestion_update.validate_congestion_sources") as validate, \
             patch("stocks.tasks.sw_congestion_update.latest_stored_date",
                   return_value=stored_date), \
             patch("stocks.tasks.sw_congestion_update.refresh") as refresh:
            if conn_error:
                get_conn.side_effect = conn_error
            else:
                get_conn.return_value = conn
            if source_error:
                validate.side_effect = source_error
            else:
                validate.return_value = source_result or self.READY
            refresh.return_value = {
                "rows": 3,
                "industries": 2,
                "dateStart": "2026-11-17",
                "dateEnd": "2026-11-17",
            }
            outcome = sw_congestion_job(force=force)
        return outcome, conn, put_conn, validate, refresh

    def test_ready_sources_trigger_full_history_refresh(self):
        outcome, conn, put_conn, validate, refresh = self._run()

        self.assertTrue(outcome.startswith("done:"))
        validate.assert_called_once_with(conn)
        refresh.assert_called_once_with(conn, start=HISTORY_START)
        put_conn.assert_called_once_with(conn)

    def test_incomplete_sources_fail_before_refresh(self):
        incomplete = {
            "ready": False,
            "status": "incomplete",
            "message": "源数据尚未完整",
            "checks": {},
            "issues": ["股票日线最新日期落后"],
        }
        outcome, conn, put_conn, _, refresh = self._run(source_result=incomplete)

        self.assertEqual(outcome, "failed: 源数据不完整：源数据尚未完整")
        refresh.assert_not_called()
        put_conn.assert_called_once_with(conn)

    def test_already_current_skips_refresh(self):
        """表内已覆盖到目标交易日时跳过重算。

        周末与节假日目标交易日不前进，不跳过就会每天把 66 万行全历史
        重算重写一遍。
        """
        sources = {
            "ready": True,
            "status": "ready",
            "message": "源数据完整，可以重算",
            "checks": {"targetDate": "2026-11-20"},
            "issues": [],
        }
        outcome, _, _, _, refresh = self._run(source_result=sources,
                                              stored_date="2026-11-20")

        self.assertEqual(outcome, "noop: 已是最新（覆盖到 2026-11-20）")
        refresh.assert_not_called()

    def test_force_recomputes_even_when_current(self):
        """手动入口强制重算：用户明确要求补算时不能被「已是最新」挡住。"""
        sources = {
            "ready": True,
            "status": "ready",
            "message": "源数据完整，可以重算",
            "checks": {"targetDate": "2026-11-20"},
            "issues": [],
        }
        outcome, conn, _, _, refresh = self._run(source_result=sources, force=True,
                                                 stored_date="2026-11-20")

        self.assertTrue(outcome.startswith("done:"))
        refresh.assert_called_once_with(conn, start=HISTORY_START)

    def test_calendar_error_fails_before_refresh(self):
        outcome, conn, put_conn, _, refresh = self._run(
            source_error=CalendarSyncError("日历快照不可用"),
        )

        self.assertEqual(outcome, "failed: 交易日历不可用：日历快照不可用")
        refresh.assert_not_called()
        put_conn.assert_called_once_with(conn)

    def test_connection_failure_does_not_touch_unbound_connection(self):
        outcome, _, put_conn, _, refresh = self._run(conn_error=RuntimeError("连接池不可用"))

        self.assertEqual(outcome, "failed: 连接池不可用")
        refresh.assert_not_called()
        put_conn.assert_not_called()
