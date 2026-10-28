"""退市登记主数据、审计事件与受控删除的服务层测试。"""

from datetime import date, timedelta
from io import StringIO

from django.core.management import call_command
from django.test import TestCase
from django.utils import timezone

from stocks.delisted import (
    DelistedConflict,
    confirm_delisted,
    create_pending,
    delete_delisted,
    list_events,
    revoke_delisted,
    update_pending,
)
from stocks.models import DelistedStock, DelistedStockEvent


class DelistedServiceTests(TestCase):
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

    def test_confirm_writes_record_and_event_atomically(self):
        item = create_pending(self.payload())
        confirmed = confirm_delisted(
            "600200",
            {
                "reason": "par_value",
                "evidence_url": "https://example.com/notice",
                "note": "已核对公告",
                "operator": "reviewer",
                "acknowledged": True,
                "expected_updated_at": item["updated_at"],
            },
        )

        self.assertEqual(confirmed.status, "confirmed")
        self.assertEqual(confirmed.source, "manual")
        events = list_events("600200")
        self.assertEqual([event["action"] for event in events], ["confirmed", "created"])
        self.assertEqual(events[0]["from_status"], "pending")
        self.assertEqual(events[0]["to_status"], "confirmed")
        self.assertEqual(events[0]["operator"], "reviewer")

    def test_duplicate_code_is_rejected(self):
        create_pending(self.payload())
        with self.assertRaises(DelistedConflict) as ctx:
            create_pending(self.payload(name="另一条"))
        self.assertEqual(ctx.exception.code, "duplicate_code")
        self.assertEqual(DelistedStock.objects.filter(code="600200").count(), 1)

    def test_stale_update_is_rejected_without_mutating_record_or_event(self):
        item = create_pending(self.payload())
        update_pending(
            "600200",
            {
                **self.payload(name="江苏吴中（更新）"),
                "expected_updated_at": item["updated_at"],
            },
        )
        event_count = DelistedStockEvent.objects.filter(code="600200").count()

        with self.assertRaises(DelistedConflict) as ctx:
            update_pending(
                "600200",
                {
                    **self.payload(name="并发覆盖"),
                    "expected_updated_at": item["updated_at"],
                },
            )

        self.assertEqual(ctx.exception.code, "stale_record")
        self.assertEqual(DelistedStock.objects.get(code="600200").name, "江苏吴中（更新）")
        self.assertEqual(DelistedStockEvent.objects.filter(code="600200").count(), event_count)

    def test_confirmed_record_cannot_be_updated_in_place(self):
        item = create_pending(self.payload())
        confirm_delisted(
            "600200",
            {
                **self.payload(operator="reviewer"),
                "acknowledged": True,
                "expected_updated_at": item["updated_at"],
            },
        )
        current = DelistedStock.objects.get(code="600200")
        with self.assertRaises(DelistedConflict) as ctx:
            update_pending(
                "600200",
                {
                    **self.payload(name="不应写入"),
                    "expected_updated_at": current.updated_at.isoformat(),
                },
            )
        self.assertEqual(ctx.exception.code, "stale_record")

    def test_confirm_requires_explicit_acknowledgement_and_evidence(self):
        item = create_pending(self.payload())
        for change in (
            {"acknowledged": False},
            {"evidence_url": ""},
            {"reason": ""},
            {"note": "   "},
            {"operator": ""},
        ):
            with self.subTest(change=change), self.assertRaises(DelistedConflict):
                confirm_delisted(
                    "600200",
                    {
                        **self.payload(operator="reviewer"),
                        "acknowledged": True,
                        "expected_updated_at": item["updated_at"],
                        **change,
                    },
                )
        self.assertEqual(DelistedStock.objects.get(code="600200").status, "pending")

    def test_revoke_rejects_vague_reason_and_keeps_status(self):
        item = create_pending(self.payload())
        confirmed = confirm_delisted(
            "600200",
            {
                **self.payload(operator="reviewer"),
                "acknowledged": True,
                "expected_updated_at": item["updated_at"],
            },
        )
        for note in ("", "   ", "误操作", " 误操作 "):
            with self.subTest(note=note), self.assertRaises(DelistedConflict):
                revoke_delisted(
                    "600200",
                    {
                        "note": note,
                        "operator": "reviewer",
                        "expected_updated_at": confirmed["updated_at"],
                    },
                )
        self.assertEqual(DelistedStock.objects.get(code="600200").status, "confirmed")

    def test_revoke_writes_revoked_event_and_allows_reregistration(self):
        item = create_pending(self.payload())
        confirmed = confirm_delisted(
            "600200",
            {
                **self.payload(operator="reviewer"),
                "acknowledged": True,
                "expected_updated_at": item["updated_at"],
            },
        )
        revoked = revoke_delisted(
            "600200",
            {
                "note": "公司公告更正，恢复上市状态",
                "operator": "reviewer",
                "expected_updated_at": confirmed["updated_at"],
            },
        )
        self.assertEqual(revoked.status, "revoked")

        restored = update_pending(
            "600200",
            {
                **self.payload(name="重新核验"),
                "expected_updated_at": revoked["updated_at"],
            },
        )
        self.assertEqual(restored.status, "pending")
        self.assertEqual(list_events("600200")[0]["action"], "updated")

    def test_delete_requires_dry_run_or_matching_confirmation_code(self):
        create_pending(self.payload())

        preview = delete_delisted(
            "600200", operator="operator", confirm_code=None, dry_run=True
        )
        self.assertTrue(preview["dry_run"])
        self.assertEqual(DelistedStock.objects.filter(code="600200").count(), 1)

        with self.assertRaises(DelistedConflict):
            delete_delisted(
                "600200", operator="operator", confirm_code="600201", dry_run=False
            )
        self.assertEqual(DelistedStock.objects.filter(code="600200").count(), 1)

        result = delete_delisted(
            "600200", operator="operator", confirm_code="600200", dry_run=False
        )
        self.assertFalse(result["dry_run"])
        self.assertFalse(DelistedStock.objects.filter(code="600200").exists())
        self.assertEqual(list_events("600200")[0]["action"], "deleted")

    def test_create_validates_code_market_and_evidence_protocol(self):
        invalid_payloads = (
            self.payload(code="60020"),
            self.payload(code="60020A"),
            self.payload(market="hk"),
            self.payload(evidence_url="javascript:alert(1)"),
            self.payload(last_trade_date=None),
            self.payload(reason="unknown"),
            self.payload(note=" "),
            self.payload(operator=" "),
        )
        for payload in invalid_payloads:
            with self.subTest(payload=payload), self.assertRaises(DelistedConflict):
                create_pending(payload)
        self.assertFalse(DelistedStock.objects.exists())

    def test_update_changed_fields_is_json_snapshot(self):
        item = create_pending(self.payload())
        updated = update_pending(
            "600200",
            {
                **self.payload(name="新简称", note="补充核验说明"),
                "expected_updated_at": item["updated_at"],
            },
        )
        event = DelistedStockEvent.objects.get(code="600200", action="updated")
        self.assertIn('"name"', event.changed_fields)
        self.assertEqual(updated.name, "新简称")


class DelistedManagementCommandTests(TestCase):
    def test_add_confirm_list_history_and_remove(self):
        out = StringIO()
        call_command(
            "delisted",
            "add",
            "600200",
            "--name",
            "江苏吴中",
            "--market",
            "sh",
            "--last-trade-date",
            "2025-12-29",
            "--reason",
            "par_value",
            "--evidence-url",
            "https://example.com/notice",
            "--note",
            "连续无成交",
            "--by",
            "tester",
            stdout=out,
        )
        self.assertTrue(DelistedStock.objects.filter(code="600200", status="pending").exists())

        call_command(
            "delisted",
            "confirm",
            "600200",
            "--delist-date",
            "2025-12-30",
            "--evidence-url",
            "https://example.com/notice",
            "--note",
            "已核对公告",
            "--by",
            "reviewer",
            "--acknowledged",
            stdout=out,
        )
        self.assertEqual(DelistedStock.objects.get(code="600200").status, "confirmed")

        call_command("delisted", "list", stdout=out)
        call_command("delisted", "history", "600200", stdout=out)
        text = out.getvalue()
        self.assertIn("600200", text)
        self.assertIn("confirmed", text)

        call_command(
            "delisted",
            "remove",
            "600200",
            "--dry-run",
            "--by",
            "operator",
            stdout=out,
        )
        self.assertTrue(DelistedStock.objects.filter(code="600200").exists())

        call_command(
            "delisted",
            "remove",
            "600200",
            "--confirm",
            "--by",
            "operator",
            stdout=out,
        )
        self.assertFalse(DelistedStock.objects.filter(code="600200").exists())
        self.assertTrue(
            DelistedStockEvent.objects.filter(code="600200", action="deleted").exists()
        )

    def test_add_existing_code_is_idempotent_and_updates_pending(self):
        out = StringIO()
        args = (
            "delisted",
            "add",
            "600200",
            "--name",
            "江苏吴中",
            "--market",
            "sh",
            "--last-trade-date",
            "2025-12-29",
            "--reason",
            "par_value",
            "--evidence-url",
            "https://example.com/notice",
            "--note",
            "连续无成交",
            "--by",
            "tester",
        )
        call_command(*args, stdout=out)
        first = DelistedStock.objects.get(code="600200")
        call_command(
            "delisted",
            "add",
            "600200",
            "--name",
            "江苏吴中（更新）",
            "--market",
            "sh",
            "--last-trade-date",
            "2025-12-29",
            "--reason",
            "par_value",
            "--evidence-url",
            "https://example.com/notice",
            "--note",
            "更新说明",
            "--by",
            "tester",
            stdout=out,
        )
        self.assertEqual(DelistedStock.objects.filter(code="600200").count(), 1)
        self.assertEqual(DelistedStock.objects.get(code="600200").name, "江苏吴中（更新）")
        self.assertNotEqual(first.updated_at, DelistedStock.objects.get(code="600200").updated_at)
