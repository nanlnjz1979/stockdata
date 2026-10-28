"""退市登记管理 API 的契约测试。"""

import json
from datetime import date, timedelta
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.utils import timezone

from stocks.delisted import create_pending
from stocks.models import (
    DelistedStock,
    DelistedStockEvent,
    StockNoTradeDaily,
    StockNoTradeSyncRun,
    StockReviewDismissal,
)
from views.delisted_api import list_candidates


class DelistedApiTestCase(TestCase):
    OPEN_DAYS = [
        date(2026, 10, 19),
        date(2026, 10, 20),
        date(2026, 10, 21),
        date(2026, 10, 22),
        date(2026, 10, 23),
        date(2026, 10, 26),
    ]
    TODAY = date(2026, 10, 26)

    def setUp(self):
        self.calendar_patcher = patch(
            "views.delisted_api.load_open_days", return_value=(self.OPEN_DAYS, True)
        )
        self.today_patcher = patch("views.delisted_api._today", return_value=self.TODAY)
        self.stocks_patcher = patch(
            "views.delisted_api.StockInfo.get_all_stocks",
            return_value=[
                {"code": "600200", "name": "江苏吴中", "market": "SH"},
                {"code": "000001", "name": "平安银行", "market": "SZ"},
            ],
        )
        self.calendar_patcher.start()
        self.today_patcher.start()
        self.stocks_patcher.start()
        self.addCleanup(self.calendar_patcher.stop)
        self.addCleanup(self.today_patcher.stop)
        self.addCleanup(self.stocks_patcher.stop)

    def payload(self, **overrides):
        payload = {
            "code": "600200",
            "name": "江苏吴中",
            "market": "sh",
            "last_trade_date": "2025-12-29",
            "delist_date": "2025-12-30",
            "reason": "par_value",
            "evidence_url": "https://example.com/notice",
            "note": "连续无成交，已核对公告",
            "operator": "tester",
        }
        payload.update(overrides)
        return payload

    def create_candidate_coverage(self, code="600200", days=None, market="sh"):
        days = list(days or self.OPEN_DAYS[1:])
        codes = [code, "000001"]
        for index, day in enumerate(days, start=1):
            StockNoTradeSyncRun.objects.create(
                trade_date=day,
                market=market,
                attempt_no=1,
                status="success",
                expected_count=len(codes),
                returned_unique_count=len(codes),
                no_trade_count=1,
                expected_codes=json.dumps(codes),
                finished_at=timezone.now(),
            )
            StockNoTradeDaily.objects.create(
                trade_date=day,
                market=market,
                code=code,
                volume=0,
                quote_time="09:00:00",
            )

    def post_json(self, path, payload):
        return self.client.post(
            path, data=json.dumps(payload), content_type="application/json"
        )

    def patch_json(self, path, payload):
        return self.client.patch(
            path, data=json.dumps(payload), content_type="application/json"
        )


class CandidateTests(DelistedApiTestCase):
    def test_list_candidates_uses_five_complete_trading_days(self):
        self.create_candidate_coverage()

        items = list_candidates(today=self.TODAY)

        self.assertEqual(len(items), 1)
        item = items[0]
        self.assertEqual(item["code"], "600200")
        self.assertEqual(item["name"], "江苏吴中")
        self.assertEqual(item["market"], "sh")
        self.assertEqual(item["consecutive_days"], 5)
        self.assertEqual(item["no_trade_since"], "2026-10-20")
        self.assertEqual(item["last_trade_date"], "2026-10-19")
        self.assertEqual(item["observed_through"], "2026-10-26")
        self.assertEqual(item["registry_status"], "unregistered")
        self.assertTrue(item["candidate_token"])

    def test_candidate_requires_latest_coverage_day_and_contiguous_runs(self):
        self.create_candidate_coverage(days=self.OPEN_DAYS[:5])
        self.assertEqual(list_candidates(today=self.TODAY), [])

    def test_candidate_merges_existing_pending_record(self):
        self.create_candidate_coverage()
        pending = create_pending(
            self.payload(last_trade_date="2026-10-19", delist_date=None)
        )

        items = list_candidates(today=self.TODAY)

        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["registry_status"], "pending")
        self.assertEqual(items[0]["record_updated_at"], pending["updated_at"])

    def test_candidate_excludes_confirmed_and_active_dismissal(self):
        self.create_candidate_coverage()
        confirmed = create_pending(
            self.payload(last_trade_date="2026-10-19", delist_date=None)
        )
        DelistedStock.objects.filter(code="600200").update(status="confirmed")
        self.assertEqual(list_candidates(today=self.TODAY), [])

        DelistedStock.objects.filter(code="600200").delete()
        StockReviewDismissal.objects.create(
            code="600200", dismissed_until=self.TODAY, note="已知停牌"
        )
        self.assertEqual(list_candidates(today=self.TODAY), [])

    def test_candidates_endpoint_returns_coverage_metadata(self):
        self.create_candidate_coverage()
        response = self.client.get("/api/stocks/delisted/candidates")

        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(body["count"], 1)
        self.assertEqual(body["latest_complete_date"], "2026-10-26")
        self.assertEqual(body["items"][0]["registry_status"], "unregistered")


class ListAndSummaryTests(DelistedApiTestCase):
    def test_list_filters_sorts_and_paginates(self):
        create_pending(self.payload(code="600200", name="江苏吴中"))
        create_pending(self.payload(code="000001", name="平安银行", market="sz"))
        DelistedStock.objects.filter(code="000001").update(status="confirmed")

        response = self.client.get(
            "/api/stocks/delisted?status=confirmed&market=sz&q=平安&sort=updated_at&page=1&page_size=20"
        )

        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual([item["code"] for item in body["items"]], ["000001"])
        self.assertEqual(body["page"], {"number": 1, "size": 20, "total": 1})
        self.assertEqual(body["counts"]["pending"], 1)
        self.assertEqual(body["counts"]["confirmed"], 1)

    def test_list_rejects_invalid_page_size_and_sort(self):
        for query in ("page_size=10", "sort=code", "updated_since=2026-99-99"):
            with self.subTest(query=query):
                response = self.client.get(f"/api/stocks/delisted?{query}")
                self.assertEqual(response.status_code, 400)

    def test_summary_returns_registry_and_candidate_counts(self):
        create_pending(self.payload(code="600200"))
        create_pending(self.payload(code="000001", market="sz"))
        DelistedStock.objects.filter(code="000001").update(status="confirmed")
        self.create_candidate_coverage(code="300001")

        response = self.client.get("/api/stocks/delisted/summary")

        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(body["counts"]["pending"], 1)
        self.assertEqual(body["counts"]["confirmed"], 1)
        self.assertEqual(body["counts"]["revoked"], 0)
        self.assertEqual(body["counts"]["candidates"], 1)


class WriteEndpointTests(DelistedApiTestCase):
    def test_create_returns_201_and_duplicate_returns_409(self):
        response = self.post_json("/api/stocks/delisted", self.payload())
        self.assertEqual(response.status_code, 201)
        self.assertEqual(response.json()["item"]["status"], "pending")

        duplicate = self.post_json("/api/stocks/delisted", self.payload())
        self.assertEqual(duplicate.status_code, 409)
        self.assertEqual(duplicate.json()["code"], "duplicate_code")

    def test_logged_in_user_overrides_payload_operator(self):
        user = get_user_model().objects.create_user(username="reviewer", password="x")
        self.client.force_login(user)
        response = self.post_json(
            "/api/stocks/delisted", self.payload(operator="forged")
        )
        self.assertEqual(response.status_code, 201)
        self.assertEqual(response.json()["item"]["created_by"], "reviewer")

    def test_update_success_and_stale_conflict(self):
        created = create_pending(self.payload())
        path = "/api/stocks/delisted/600200"
        updated = self.patch_json(
            path,
            {
                "name": "江苏吴中（更新）",
                "expected_updated_at": created["updated_at"],
                "operator": "reviewer",
            },
        )
        self.assertEqual(updated.status_code, 200)
        self.assertEqual(updated.json()["item"]["name"], "江苏吴中（更新）")

        stale = self.patch_json(
            path,
            {
                "name": "并发覆盖",
                "expected_updated_at": created["updated_at"],
                "operator": "reviewer",
            },
        )
        self.assertEqual(stale.status_code, 409)
        self.assertEqual(stale.json()["code"], "stale_record")

    def test_confirm_pending_returns_200_and_event(self):
        created = create_pending(self.payload())
        response = self.post_json(
            "/api/stocks/delisted/600200/confirm",
            {
                "expected_updated_at": created["updated_at"],
                "acknowledged": True,
                "operator": "reviewer",
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["item"]["status"], "confirmed")
        self.assertEqual(
            DelistedStockEvent.objects.filter(code="600200", action="confirmed").count(),
            1,
        )

    def test_direct_candidate_confirm_creates_confirmed_record_atomically(self):
        self.create_candidate_coverage()
        candidate = list_candidates(today=self.TODAY)[0]
        response = self.post_json(
            "/api/stocks/delisted/600200/confirm",
            {
                "candidate_token": candidate["candidate_token"],
                "name": "江苏吴中",
                "market": "sh",
                "last_trade_date": "2026-10-19",
                "delist_date": "2026-10-27",
                "reason": "par_value",
                "evidence_url": "https://example.com/notice",
                "note": "已核对退市公告",
                "operator": "reviewer",
                "acknowledged": True,
            },
        )

        self.assertEqual(response.status_code, 201)
        item = DelistedStock.objects.get(code="600200")
        self.assertEqual(item.status, "confirmed")
        self.assertEqual(item.source, "candidate")
        self.assertEqual(
            list(DelistedStockEvent.objects.filter(code="600200").values_list("action", flat=True)),
            ["confirmed", "created"],
        )

    def test_candidate_token_remains_valid_after_page_dwell_time(self):
        self.create_candidate_coverage()
        with patch("django.core.signing.time.time", return_value=1_700_000_000):
            candidate = list_candidates(today=self.TODAY)[0]

        with patch("django.core.signing.time.time", return_value=1_700_000_120):
            response = self.post_json(
                "/api/stocks/delisted/600200/confirm",
                {
                    "candidate_token": candidate["candidate_token"],
                    "name": "江苏吴中",
                    "market": "sh",
                    "last_trade_date": "2026-10-19",
                    "delist_date": "2026-10-27",
                    "reason": "par_value",
                    "evidence_url": "https://example.com/notice",
                    "note": "已核对退市公告",
                    "operator": "reviewer",
                    "acknowledged": True,
                },
            )

        self.assertEqual(response.status_code, 201)
        self.assertEqual(DelistedStock.objects.get(code="600200").status, "confirmed")

    def test_stale_candidate_token_returns_409_without_record(self):
        self.create_candidate_coverage()
        response = self.post_json(
            "/api/stocks/delisted/600200/confirm",
            {
                "candidate_token": "invalid-token",
                "name": "江苏吴中",
                "market": "sh",
                "last_trade_date": "2026-10-19",
                "reason": "par_value",
                "evidence_url": "https://example.com/notice",
                "note": "已核对退市公告",
                "operator": "reviewer",
                "acknowledged": True,
            },
        )
        self.assertEqual(response.status_code, 409)
        self.assertEqual(response.json()["code"], "candidate_stale")
        self.assertFalse(DelistedStock.objects.filter(code="600200").exists())

    def test_revoke_requires_specific_note_and_updates_record(self):
        created = create_pending(self.payload())
        confirmed = self.post_json(
            "/api/stocks/delisted/600200/confirm",
            {
                "expected_updated_at": created["updated_at"],
                "acknowledged": True,
                "operator": "reviewer",
            },
        ).json()["item"]
        response = self.post_json(
            "/api/stocks/delisted/600200/revoke",
            {
                "note": "公司公告更正，恢复上市状态",
                "expected_updated_at": confirmed["updated_at"],
                "operator": "reviewer",
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["item"]["status"], "revoked")

    def test_ignore_candidate_accepts_only_supported_days(self):
        self.create_candidate_coverage()
        invalid = self.post_json(
            "/api/stocks/delisted/candidates/600200/ignore",
            {"days": 14, "note": "已知停牌", "operator": "tester"},
        )
        self.assertEqual(invalid.status_code, 400)

        response = self.post_json(
            "/api/stocks/delisted/candidates/600200/ignore",
            {"days": 7, "note": "重组停牌，已知", "operator": "tester"},
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["dismissed_until"], "2026-11-02")
        self.assertEqual(list_candidates(today=self.TODAY), [])

    def test_events_returns_descending_audit_timeline(self):
        created = create_pending(self.payload())
        self.post_json(
            "/api/stocks/delisted/600200/confirm",
            {
                "expected_updated_at": created["updated_at"],
                "acknowledged": True,
                "operator": "reviewer",
            },
        )
        response = self.client.get("/api/stocks/delisted/600200/events")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            [event["action"] for event in response.json()["items"]],
            ["confirmed", "created"],
        )

    def test_delete_requires_dry_run_or_matching_confirm_code(self):
        create_pending(self.payload())
        preview = self.client.delete("/api/stocks/delisted/600200?dry_run=1&operator=tester")
        self.assertEqual(preview.status_code, 200)
        self.assertTrue(preview.json()["dry_run"])
        self.assertTrue(DelistedStock.objects.filter(code="600200").exists())

        blocked = self.client.delete(
            "/api/stocks/delisted/600200?operator=tester&confirm_code=600201"
        )
        self.assertEqual(blocked.status_code, 400)

        deleted = self.client.delete(
            "/api/stocks/delisted/600200?operator=tester&confirm_code=600200"
        )
        self.assertEqual(deleted.status_code, 200)
        self.assertFalse(DelistedStock.objects.filter(code="600200").exists())
        self.assertTrue(
            DelistedStockEvent.objects.filter(code="600200", action="deleted").exists()
        )


class TodayHelperTests(TestCase):
    """``_today`` 必须在项目的 ``USE_TZ=False`` 配置下可用。

    之前的实现用 ``django.utils.timezone.localdate()``，在 ``USE_TZ=False``
    时会对 naive datetime 调用 ``localtime()`` 并抛
    ``ValueError: localtime() cannot be applied to a naive datetime``。
    既有测试用 ``patch`` 替换了 ``_today``，把这个 bug 一起掩盖了。
    """

    def test_today_returns_local_date_without_patching(self):
        from views import delisted_api

        value = delisted_api._today()
        self.assertIsInstance(value, date)
        self.assertEqual(value, timezone.now().date())

    def test_candidates_work_without_patching_today(self):
        from views import delisted_api

        with patch("views.delisted_api.load_open_days", return_value=([], True)):
            items = delisted_api.list_candidates()
        self.assertEqual(items, [])


class ListRouteTests(DelistedApiTestCase):
    """``/api/stocks/delisted`` 必须命中列表视图。

    ``<str:code>`` 路由一旦排在列表路径之前，``/api/stocks/delisted`` 会被
    当成 code 解析，列表接口就永远返回「证券代码必须是 6 位数字」。
    """

    def test_list_endpoint_is_not_shadowed_by_code_route(self):
        create_pending(self.payload())
        response = self.client.get("/api/stocks/delisted?page=1&page_size=20")
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(body["page"]["total"], 1)
        self.assertEqual(body["items"][0]["code"], "600200")

    def test_detail_route_still_matches_six_digit_code(self):
        create_pending(self.payload())
        # 详情视图是 DELETE-only，GET 返回 405 说明路由没被列表路径吞掉
        response = self.client.get("/api/stocks/delisted/600200")
        self.assertEqual(response.status_code, 405)
