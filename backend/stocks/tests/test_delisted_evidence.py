"""退市原因判定规则的测试。

判定依据是终止上市决定书正文里的情形描述，条款号会随板块和年份变化，
不能按条款号归类，所以这里只测情形描述的匹配。
"""

from django.test import SimpleTestCase

from stocks.delisted_evidence import (
    MODEL_REASON,
    REASON_LABEL,
    classify_reason,
    is_decision_announcement,
    is_pt_name,
    is_reason_bearing_announcement,
)


class ClassifyReasonTests(SimpleTestCase):
    def _classify(self, text):
        return classify_reason(text)

    def test_par_value(self):
        key, _ = self._classify(
            "你公司股票在 2024 年 4 月 8 日至 2024 年 5 月 8 日期间，"
            "连续二十个交易日的股票收盘价均低于 1 元，触及终止上市情形。"
        )
        self.assertEqual(key, "par_value")

    def test_par_value_by_face_value_wording(self):
        key, _ = self._classify(
            "股票已连续20个交易日（2019年7月22日-2019年8月16日）"
            "收盘价格均低于股票面值（即1元）"
        )
        self.assertEqual(key, "par_value")

    def test_financial_by_revenue_threshold(self):
        key, _ = self._classify(
            "年度报告显示，公司2025年度净利润为负且营业收入低于3亿元。"
        )
        self.assertEqual(key, "financial")

    def test_financial_by_consecutive_losses(self):
        key, _ = self._classify("本公司2001、2002和2003年度已经连续三年亏损")
        self.assertEqual(key, "financial")

    def test_financial_by_two_year_losses(self):
        key, _ = self._classify("根据审计报告，本公司已经连续两年亏损")
        self.assertEqual(key, "financial")

    def test_financial_by_negative_net_assets(self):
        key, _ = self._classify(
            "因公司2017年度经审计的净资产为负值，根据上市规则第13.2.1条规定"
        )
        self.assertEqual(key, "financial")

    def test_normative_by_missing_annual_report(self):
        key, _ = self._classify(
            "你公司未按规定披露2005年年度报告，根据上市规则第14.3.1条的规定"
        )
        self.assertEqual(key, "normative")

    def test_normative_by_missing_audited_interim_report(self):
        key, _ = self._classify(
            "公司不能在规定的时间内披露经审计的2006年半年度报告"
        )
        self.assertEqual(key, "normative")

    def test_major_violation(self):
        key, _ = self._classify(
            "公司2021年至2023年年度报告信息披露存在虚假记载，"
            "虚假记载的营业收入金额合计达到5亿元以上"
        )
        self.assertEqual(key, "major_violation")

    def test_merger(self):
        key, _ = self._classify(
            "广州药业以新增A股股份换股吸收合并广州白云山制药股份有限公司"
        )
        self.assertEqual(key, "merger")

    def test_voluntary(self):
        key, _ = self._classify(
            "经本公司1999年度第二次临时股东大会审议通过，并经中国证监会批准"
        )
        self.assertEqual(key, "voluntary")

    def test_trading(self):
        key, _ = self._classify("你公司股票因触及交易类强制退市情形被作出终止上市决定")
        self.assertEqual(key, "trading")

    def test_shareholding(self):
        key, _ = self._classify(
            "金马集团由社会公众持有的股份已低于公司股份总数的10%，"
            "股权分布已不再符合上市条件"
        )
        self.assertEqual(key, "shareholding")

    def test_unknown_text_falls_back_to_other(self):
        key, matched = self._classify("一段与退市原因无关的公告正文")
        self.assertEqual(key, "other")
        self.assertEqual(matched, "")

    def test_empty_text_falls_back_to_other(self):
        key, _ = self._classify("")
        self.assertEqual(key, "other")

    def test_boilerplate_false_positive_is_not_a_reason(self):
        # 公告免责声明里的固定措辞不能被当成退市原因
        key, _ = self._classify(
            "本公司及董事会全体成员保证公告内容真实、准确和完整，"
            "并对公告中的任何虚假记载、误导性陈述或者重大遗漏承担责任"
        )
        self.assertEqual(key, "other")

    def test_every_reason_key_has_label_and_model_mapping(self):
        for key, label in REASON_LABEL.items():
            self.assertTrue(label)
            self.assertIn(key, MODEL_REASON)
            self.assertIn(MODEL_REASON[key], {"par_value", "merger", "voluntary", "other"})


class AnnouncementTitleTests(SimpleTestCase):
    def test_decision_announcement(self):
        self.assertTrue(is_decision_announcement("关于收到股票终止上市决定的公告"))

    def test_delisting_notice(self):
        self.assertTrue(is_decision_announcement("关于股票终止上市的公告"))

    def test_legacy_title(self):
        self.assertTrue(is_decision_announcement("股票终止上市公告"))
        self.assertTrue(is_decision_announcement("深圳中浩（集团）股份有限公司股票终止上市公告"))

    def test_legacy_announcement_book(self):
        self.assertTrue(
            is_decision_announcement("海南民源现代农业发展股份有限公司终止股票上市公告书")
        )

    def test_risk_warning_is_not_decision(self):
        self.assertFalse(
            is_decision_announcement("关于公司股票可能被终止上市的风险提示性公告")
        )
        self.assertFalse(
            is_decision_announcement("关于公司股票进入退市整理期交易的第十次风险提示公告")
        )

    def test_prior_notice_is_not_decision(self):
        self.assertFalse(
            is_decision_announcement("关于收到深圳证券交易所事先告知书的公告")
        )

    def test_reason_bearing_accepts_risk_warning(self):
        self.assertTrue(
            is_reason_bearing_announcement("关于公司股票可能被终止上市的风险提示性公告")
        )
        self.assertTrue(is_reason_bearing_announcement("关于公司股票进行退市风险警示的公告"))
        self.assertFalse(is_reason_bearing_announcement("2024年年度报告"))


class PtNameTests(SimpleTestCase):
    def test_pt_prefix(self):
        self.assertTrue(is_pt_name("PT金田Ａ"))
        self.assertTrue(is_pt_name("PT水仙"))

    def test_not_pt(self):
        self.assertFalse(is_pt_name("*ST石化A"))
        self.assertFalse(is_pt_name("退市华嵘"))
        self.assertFalse(is_pt_name(""))
