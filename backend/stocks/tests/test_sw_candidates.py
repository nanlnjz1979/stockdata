"""板块机会筛选的计算与接口测试。

覆盖四类边界：
1. 分组与排序：过热优先、默认不把「板块内强势」当正向；
2. 计算层：as-of 日期回退、硬筛开关、统计计数；
3. 接口层：参数校验与错误语义（400 / 404 / 503）；
4. 契约层：示例文件必须符合 sw-candidates v1 schema。
"""

import json
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase
from rest_framework.test import APIClient

from stocks import sw_candidates
from views import sw_candidates_api as api

URL = "/api/stocks/sw/candidates"
CONTRACT_DIR = Path(__file__).resolve().parents[2] / "contracts" / "sw-candidates" / "v1"


class _FakeConn:
    """按查询类型返回预置数据的假连接。

    复杂的个股指标 SQL 不做逐字解析，计算测试里直接 patch 三个读取函数；
    这里只负责行业、拥挤度、指数与「最新交易日」查询。
    """

    def __init__(self, as_of, industries, index_map):
        self.as_of = as_of
        self.industries = industries
        self.index_map = index_map

    def execute(self, sql, params=None):
        text = " ".join(str(sql).split())
        if "max(toDate(date))" in text:
            return [(self.as_of,)]
        if "sw_industry_stocks" in text:
            return [(name, code)
                    for name, codes in self.industries.items()
                    for code in codes]
        if "sw_industry_data" in text:
            return [(name, f"{index}.SI")
                    for name, index in self.index_map.items()]
        if "sw_congestion" in text:
            rows = []
            for offset in range(60, -1, -1):
                day = self.as_of - timedelta(days=offset)
                for name in self.industries:
                    # 当日值最低 → 拥挤度分位接近 0，相位为「预热」。
                    value = float(offset) if offset else 0.5
                    rows.append((day, name, value, value))
            return rows
        if "sw_index" in text:
            rows = []
            for name, index in self.index_map.items():
                for offset in range(60, -1, -1):
                    day = self.as_of - timedelta(days=offset)
                    rows.append((index, day, 100.0 + (60 - offset) * 0.1))
            return rows
        return []


class GroupRuleTests(SimpleTestCase):
    """分组判定：正向候选 / 中性 / 已过热 / 其余。"""

    def test_not_crowded_and_moderate_is_positive_group(self):
        rules = {"notCrowded": True, "moderateGain": True,
                 "fundamental": False, "relStrong": False}
        self.assertEqual(sw_candidates._group_of(rules, False), "notCrowded")

    def test_overheated_wins_over_other_rules(self):
        rules = {"notCrowded": True, "moderateGain": True,
                 "fundamental": True, "relStrong": True}
        self.assertEqual(sw_candidates._group_of(rules, True), "overheated")

    def test_moderate_only_is_neutral_group(self):
        rules = {"notCrowded": False, "moderateGain": True,
                 "fundamental": False, "relStrong": False}
        self.assertEqual(sw_candidates._group_of(rules, False), "moderate")

    def test_rel_strong_alone_never_enters_positive_group(self):
        """「板块内强势」被研究证伪为负向，不能单独构成正向候选。"""
        rules = {"notCrowded": False, "moderateGain": False,
                 "fundamental": False, "relStrong": True}
        self.assertEqual(sw_candidates._group_of(rules, False), "other")

    def test_disabled_grouping_rules_do_not_label_candidates(self):
        rules = {"notCrowded": True, "moderateGain": True,
                 "fundamental": False, "relStrong": False}
        self.assertEqual(
            sw_candidates._group_of(
                rules, False, enable_not_crowded=False,
                enable_moderate_gain=False),
            "other")


class AverageRankTests(SimpleTestCase):
    """平均秩分位口径与 sw_congestion.percentile 一致。"""

    def test_rank_uses_average_rank_for_ties(self):
        values = [1.0, 2.0, 2.0, 3.0]
        self.assertAlmostEqual(sw_candidates._average_rank(values, 2.0), 62.5)
        self.assertAlmostEqual(sw_candidates._average_rank(values, 1.0), 25.0)
        self.assertAlmostEqual(sw_candidates._average_rank(values, 3.0), 100.0)

    def test_rank_matches_the_industry_congestion_implementation(self):
        from stocks.sw_congestion import percentile

        values = [1.0, 2.0, 2.0, 3.0, 5.0]
        for probe in values:
            self.assertAlmostEqual(
                sw_candidates._average_rank(values, probe),
                percentile(values, probe),
                msg=probe)

    def test_empty_history_returns_none(self):
        self.assertIsNone(sw_candidates._average_rank([], 1.0))


class ComputeCandidatesTests(SimpleTestCase):
    """计算层：as-of 回退、分组、硬筛与统计计数。"""

    AS_OF = date(2026, 11, 20)
    INDUSTRIES = {"半导体": ["300001", "300002", "300003"]}
    INDEX_MAP = {"半导体": "801702"}

    def _metrics(self):
        return {
            "300001": {"r20": 0.06, "self_q": 30.0, "single_share": 0.2,
                       "amt20": 1.2e9, "close": 20.0},
            "300002": {"r20": 0.20, "self_q": 95.0, "single_share": 0.2,
                       "amt20": 1.5e9, "close": 30.0},
            "300003": {"r20": 0.18, "self_q": 85.0, "single_share": 0.6,
                       "amt20": 8.0e8, "close": 15.0},
        }

    def _compute(self, **overrides):
        conn = _FakeConn(self.AS_OF, self.INDUSTRIES, self.INDEX_MAP)
        with patch.object(sw_candidates, "_load_stock_metrics_via_ch",
                          return_value=self._metrics()), \
                patch.object(sw_candidates, "_load_financials",
                             return_value={
                                 "300001": (0.12, 1.0e8),
                                 "300002": (-0.03, -2.0e8),
                                 "300003": (0.08, 5.0e7),
                             }), \
                patch.object(sw_candidates, "_load_stock_names",
                             return_value={"300001": "甲科技",
                                           "300002": "乙科技",
                                           "300003": "丙科技"}):
            return sw_candidates.compute_candidates(conn, level="2", **overrides)

    def test_groups_by_enabled_rules_and_keeps_overheated_as_warning(self):
        payload = self._compute()

        groups = {row["code"]: row["group"] for row in payload["stocks"]}
        self.assertEqual(groups["300001"], "notCrowded")
        self.assertEqual(groups["300002"], "overheated")
        self.assertEqual(groups["300003"], "other")
        self.assertEqual(payload["summary"]["candidateCount"], 1)
        self.assertEqual(payload["summary"]["overheatedCount"], 1)

    def test_stock_rows_expose_name_and_rule_evidence(self):
        payload = self._compute()
        row = next(item for item in payload["stocks"] if item["code"] == "300001")

        self.assertEqual(row["name"], "甲科技")
        self.assertTrue(row["rules"]["notCrowded"])
        self.assertTrue(row["rules"]["moderateGain"])
        self.assertTrue(row["rules"]["fundamental"])
        self.assertFalse(row["rules"]["relStrong"])
        self.assertFalse(row["overheated"])

    def test_fundamental_toggle_is_a_hard_filter(self):
        payload = self._compute(enable_fundamental=True)

        codes = [row["code"] for row in payload["stocks"]]
        self.assertIn("300001", codes)
        # 300002 现金流为负，硬筛后不再作为过热警示出现。
        self.assertNotIn("300002", codes)
        self.assertEqual(payload["summary"]["overheatedCount"], 0)

    def test_relative_strength_toggle_is_a_hard_filter(self):
        payload = self._compute(enable_rel_strong=True)

        # 相对强度 ≥15pct 的只有 300002 / 300003（行业 20 日涨幅约 1.9%）；
        # 300003 属 other 组，排在过热的 300002 之前。
        codes = [row["code"] for row in payload["stocks"]]
        self.assertEqual(codes, ["300003", "300002"])

    def test_non_trading_day_falls_back_to_latest_available_day(self):
        conn = _FakeConn(self.AS_OF, self.INDUSTRIES, self.INDEX_MAP)
        with patch.object(sw_candidates, "_load_stock_metrics_via_ch",
                          return_value={}), \
                patch.object(sw_candidates, "_load_financials", return_value={}), \
                patch.object(sw_candidates, "_load_stock_names", return_value={}):
            payload = sw_candidates.compute_candidates(
                conn, level="2", end=date(2026, 11, 22))  # 周日

        self.assertEqual(payload["asOf"], "2026-11-20")

    def test_positive_candidates_sort_low_crowding_first(self):
        # 同一组内自身换手分位低的排前面，而不是涨幅最高的。
        conn = _FakeConn(self.AS_OF, {"半导体": ["300001", "300004"]},
                         self.INDEX_MAP)
        metrics = {
            "300001": {"r20": 0.18, "self_q": 40.0, "single_share": 0.2,
                       "amt20": 1.0e9, "close": 20.0},
            "300004": {"r20": 0.05, "self_q": 10.0, "single_share": 0.2,
                       "amt20": 1.0e9, "close": 10.0},
        }
        with patch.object(sw_candidates, "_load_stock_metrics_via_ch",
                          return_value=metrics), \
                patch.object(sw_candidates, "_load_financials", return_value={}), \
                patch.object(sw_candidates, "_load_stock_names", return_value={}):
            payload = sw_candidates.compute_candidates(conn, level="2")

        self.assertEqual([row["code"] for row in payload["stocks"]],
                         ["300004", "300001"])


class ModerateGainNullShareTests(SimpleTestCase):
    """「涨幅温和」规则：20 日总涨幅不为正时不得判为通过。

    研究脚本在统计分桶时把「单日贡献占比无定义」（20 日总涨幅 <= 0）算作
    通过，但展示层不能给下跌的票打上「涨幅温和」的标签——真实数据里这一条
    影响面不小（全市场 95 条样本中 58 条），因此在这里钉住口径。
    """

    AS_OF = date(2026, 11, 20)
    INDUSTRIES = {"半导体": ["300001", "300002"]}
    INDEX_MAP = {"半导体": "801702"}

    def _compute(self, metrics):
        conn = _FakeConn(self.AS_OF, self.INDUSTRIES, self.INDEX_MAP)
        with patch.object(sw_candidates, "_load_stock_metrics_via_ch",
                          return_value=metrics), \
                patch.object(sw_candidates, "_load_financials", return_value={}), \
                patch.object(sw_candidates, "_load_stock_names", return_value={}):
            return sw_candidates.compute_candidates(conn, level="2")

    def test_falling_stock_does_not_pass_moderate_gain(self):
        metrics = {
            # 20 日跌 15%，单日贡献占比无定义（None）
            "300001": {"r20": -0.15, "self_q": 20.0, "single_share": None,
                       "amt20": 1.0e9, "close": 10.0},
            # 20 日涨 5%，单日贡献 30%
            "300002": {"r20": 0.05, "self_q": 80.0, "single_share": 0.3,
                       "amt20": 1.0e9, "close": 20.0},
        }
        payload = self._compute(metrics)
        rows = {row["code"]: row for row in payload["stocks"]}

        self.assertFalse(rows["300001"]["rules"]["moderateGain"])
        # 自身换手分位低仍然是唯一被证实的正向层，分组不受影响。
        self.assertEqual(rows["300001"]["group"], "notCrowded")
        self.assertTrue(rows["300002"]["rules"]["moderateGain"])
        self.assertEqual(rows["300002"]["group"], "moderate")


class SwCandidatesViewTests(TestCase):
    """接口层：参数校验与错误语义。"""

    def setUp(self):
        self.client = APIClient()

    def test_rejects_invalid_level(self):
        response = self.client.get(URL, {"level": "3"})
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")

    def test_rejects_invalid_date(self):
        response = self.client.get(URL, {"date": "2026-13-40"})
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")

    def test_rejects_out_of_range_threshold(self):
        response = self.client.get(URL, {"selfQuantileMax": "150"})
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.data["code"], "INVALID_ARGUMENT")

    def test_returns_contract_envelope(self):
        payload = {
            "asOf": "2026-11-20",
            "industries": [{
                "name": "半导体", "indexCode": "801702",
                "phase": "预热", "congestion": 30.2, "momentum20": 4.1,
            }],
            "stocks": [{
                "code": "300308", "name": "中际旭创", "industry": "半导体",
                "indexCode": "801702",
                "industryPhase": "预热", "industryCongestion": 30.2,
                "return20": 6.2, "relStrength": -1.8,
                "selfTurnoverQuantile": 38.0, "singleDayShare": 0.2,
                "amount20": 1.8e9, "roe": 0.12, "operatingCashFlow": 1.0e8,
                "rules": {"notCrowded": True, "moderateGain": True,
                          "fundamental": True, "relStrong": False},
                "overheated": False, "group": "notCrowded",
            }],
            "summary": {
                "industryCount": 1, "studyIndustryCount": 1,
                "candidateCount": 1, "overheatedCount": 0, "returnedCount": 1,
            },
        }
        with patch("views.sw_candidates_api.get_conn"), \
                patch("views.sw_candidates_api.put_conn"), \
                patch("views.sw_candidates_api.compute_candidates", return_value=payload) as compute:
            response = self.client.get(URL, {"level": "2"})

        self.assertEqual(response.status_code, 200)
        data = response.data
        self.assertEqual(data["contractVersion"], "1.1.0")
        self.assertTrue(data["success"])
        self.assertEqual(data["market"], "CN_A")
        self.assertEqual(data["asOf"], "2026-11-20")
        self.assertEqual(len(data["stocks"]), 1)
        self.assertEqual(data["stocks"][0]["group"], "notCrowded")
        self.assertEqual(data["summary"]["candidateCount"], 1)
        self.assertIn("thresholds", data)
        # 默认：不拥挤/涨幅温和开启，基本面/相对强度关闭。
        self.assertTrue(data["thresholds"]["enableNotCrowded"])
        self.assertTrue(data["thresholds"]["enableModerateGain"])
        self.assertFalse(data["thresholds"]["enableFundamental"])
        self.assertFalse(data["thresholds"]["enableRelStrong"])
        self.assertTrue(compute.call_args.kwargs["enable_not_crowded"])

    def test_missing_industries_returns_404(self):
        payload = {"asOf": "2026-11-20", "industries": [], "stocks": [],
                   "summary": {"returnedCount": 0}}
        with patch("views.sw_candidates_api.get_conn"), \
                patch("views.sw_candidates_api.put_conn"), \
                patch("views.sw_candidates_api.compute_candidates", return_value=payload):
            response = self.client.get(URL)

        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.data["code"], "SW_CANDIDATES_NOT_FOUND")

    def test_computation_failure_returns_503(self):
        with patch("views.sw_candidates_api.get_conn"), \
                patch("views.sw_candidates_api.put_conn"), \
                patch("views.sw_candidates_api.compute_candidates",
                      side_effect=sw_candidates.CandidateError("拥挤度数据不可用")):
            response = self.client.get(URL)

        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.data["code"], "SW_CANDIDATES_UNAVAILABLE")


class ContractExampleTests(SimpleTestCase):
    """契约样例必须符合 schema（结构与必填字段）。"""

    def _load(self, name):
        return json.loads((CONTRACT_DIR / "examples" / name).read_text(encoding="utf-8"))

    def test_success_example_has_required_fields(self):
        example = self._load("success.json")
        for field in ("contractVersion", "success", "market", "asOf",
                      "industries", "stocks", "summary", "thresholds"):
            self.assertIn(field, example)
        self.assertEqual(example["contractVersion"], "1.1.0")
        self.assertTrue(example["success"])

    def test_error_example_has_required_fields(self):
        example = self._load("error.json")
        for field in ("contractVersion", "success", "code", "message"):
            self.assertIn(field, example)
        self.assertFalse(example["success"])

    def test_stock_entries_expose_rule_evidence(self):
        example = self._load("success.json")
        for stock in example.get("stocks", []):
            self.assertIn("name", stock)
            self.assertIn("rules", stock)
            for rule in ("notCrowded", "moderateGain", "fundamental", "relStrong"):
                self.assertIn(rule, stock["rules"])
            self.assertIn(stock["group"],
                          {"notCrowded", "moderate", "overheated", "other"})
