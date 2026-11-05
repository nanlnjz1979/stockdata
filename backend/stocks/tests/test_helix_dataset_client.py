"""Helix automatic registration client tests."""

import json
from unittest.mock import Mock

from django.test import SimpleTestCase

from stocks.helix_dataset_client import sync_manifest
from stocks.tests.bundle_fixture import make_test_bundle


MANIFEST = {
    "datasetId": "cn-etf-daily",
    "releaseVersion": "2026-10-28",
    "manifestHash": "sha256:abc",
    "sourceType": "clickhouse",
    "schemaVersion": "v2",
    "adjustmentModes": ["none", "qfq", "hfq"],
    "capabilities": {"backtestDailyExecution": True, "catalogOnly": False},
    "coverage": {"start": "2015-01-01", "end": "2026-10-28"},
    "components": {
        "daily": {
            "database": "default",
            "tables": {
                "none": "etf_daily_v",
                "qfq": "etf_daily_qfq_v",
                "hfq": "etf_daily_hfq_v",
            },
        },
    },
    "sourceCutoffs": {"etf_daily": "101", "etf_fq_factor": "102"},
    "executionMappings": {
        "daily": {
            "none": "release_20261028_etf_daily_v",
            "qfq": "release_20261028_etf_daily_qfq_v",
            "hfq": "release_20261028_etf_daily_hfq_v",
        },
        "auxiliary": {},
    },
    "qualityStatus": "passed",
    "market": "CN_A_ETF",
    "frequency": "1d",
    "timeZone": "Asia/Shanghai",
    "storageMode": "versioned_view",
    "generatedAt": "2026-10-28T20:00:00+08:00",
    "latestCompleteTradingDate": "2026-10-28",
    "commonBacktestEnd": "2026-10-28",
    "pointInTime": {"financials": False, "indexConstituents": False},
}
ENV = {
    "HELIX_API_BASE_URL": "https://helix.example/",
    "HELIX_ADMIN_EMAIL": "admin@example.com",
    "HELIX_ADMIN_PASSWORD": "super-secret",
}


def response(status, payload=None):
    result = Mock()
    result.status_code = status
    result.json.return_value = payload or {}
    result.text = json.dumps(payload or {})
    return result


class HelixDatasetClientTests(SimpleTestCase):
    def test_missing_credentials_returns_blocked_without_network(self):
        session = Mock()
        result = sync_manifest(MANIFEST, environ={}, session=session)

        self.assertEqual(result["status"], "blocked")
        session.post.assert_not_called()

    def test_registers_and_publishes_new_version(self):
        session = Mock()
        session.post.side_effect = [
            response(200, {"accessToken": "token-value"}),
            response(201, {"id": "cn-etf-daily"}),
            response(200, {"lifecycleStatus": "ready"}),
        ]
        session.get.return_value = response(200, {"items": [], "total": 0, "pageSize": 100})

        result = sync_manifest(MANIFEST, environ=ENV, session=session)

        self.assertEqual(result["status"], "published")
        self.assertEqual(result["lifecycleStatus"], "ready")
        self.assertEqual(session.post.call_count, 3)
        registration = session.post.call_args_list[1].kwargs["json"]
        self.assertEqual(registration["id"], "cn-etf-daily")
        self.assertEqual(registration["adjustmentMode"], "hfq")
        self.assertEqual(registration["manifestJson"]["schemaVersion"], "v2")
        self.assertEqual(registration["storageMode"], "versioned_view")
        self.assertNotIn("super-secret", repr(result))
        self.assertNotIn("token-value", repr(result))

    def test_publish_without_ready_lifecycle_is_blocked(self):
        session = Mock()
        session.post.side_effect = [
            response(200, {"accessToken": "token-value"}),
            response(201, {"id": "cn-etf-daily"}),
            response(200, {"lifecycleStatus": "registered"}),
        ]
        session.get.return_value = response(200, {"items": [], "total": 0, "pageSize": 100})

        result = sync_manifest(MANIFEST, environ=ENV, session=session)

        self.assertEqual(result["status"], "blocked")
        self.assertIn("registered", result["reason"])
        self.assertNotIn("lifecycleStatus", result)

    def test_ready_same_hash_is_idempotent(self):
        session = Mock()
        session.post.return_value = response(200, {"accessToken": "token-value"})
        session.get.return_value = response(200, {
            "items": [{
                "id": "cn-etf-daily",
                "version": "2026-10-28",
                "manifestHash": "sha256:abc",
                "lifecycleStatus": "ready",
            }],
            "total": 1,
            "pageSize": 100,
        })

        result = sync_manifest(MANIFEST, environ=ENV, session=session)

        self.assertEqual(result["status"], "already_published")
        self.assertEqual(session.post.call_count, 1)

    def test_registered_same_hash_is_published(self):
        session = Mock()
        session.post.side_effect = [
            response(200, {"accessToken": "token-value"}),
            response(200, {"lifecycleStatus": "ready"}),
        ]
        session.get.return_value = response(200, {
            "items": [{
                "id": "cn-etf-daily",
                "version": "2026-10-28",
                "manifestHash": "sha256:abc",
                "lifecycleStatus": "registered",
            }],
            "total": 1,
            "pageSize": 100,
        })

        result = sync_manifest(MANIFEST, environ=ENV, session=session)

        self.assertEqual(result["status"], "published")
        self.assertEqual(session.post.call_count, 2)

    def test_same_version_different_hash_is_conflict(self):
        session = Mock()
        session.post.return_value = response(200, {"accessToken": "token-value"})
        session.get.return_value = response(200, {
            "items": [{
                "id": "cn-etf-daily",
                "version": "2026-10-28",
                "manifestHash": "sha256:different",
                "lifecycleStatus": "registered",
            }],
            "total": 1,
            "pageSize": 100,
        })

        result = sync_manifest(MANIFEST, environ=ENV, session=session)

        self.assertEqual(result["status"], "conflict")
        self.assertEqual(session.post.call_count, 1)

    def test_mfa_challenge_is_blocked(self):
        session = Mock()
        session.post.return_value = response(202, {"mfaRequired": True})

        result = sync_manifest(MANIFEST, environ=ENV, session=session)

        self.assertEqual(result["status"], "blocked")
        self.assertIn("MFA", result["reason"])

    def test_http_error_does_not_echo_response_body_or_password(self):
        session = Mock()
        session.post.return_value = response(
            401, {"error": "bad password super-secret", "token": "token-value"},
        )

        result = sync_manifest(MANIFEST, environ=ENV, session=session)

        self.assertEqual(result["status"], "failed")
        self.assertNotIn("super-secret", repr(result))
        self.assertNotIn("token-value", repr(result))


class BundleSyncTests(SimpleTestCase):
    """Helix 同步对组合清单不改 HTTP 契约，仅把身份 hash 改读 bundleHash。"""

    def test_bundle_hash_is_used_for_idempotency(self):
        bundle = make_test_bundle()
        session = Mock()
        session.post.return_value = response(200, {"accessToken": "token-value"})
        session.get.return_value = response(200, {
            "items": [{
                "id": bundle["datasetId"],
                "version": bundle["releaseVersion"],
                "manifestHash": bundle["bundleHash"],
                "lifecycleStatus": "ready",
            }],
            "total": 1,
            "pageSize": 100,
        })

        result = sync_manifest(bundle, environ=ENV, session=session)

        self.assertEqual(result["status"], "already_published")
        self.assertEqual(session.post.call_count, 1)

    def test_bundle_registration_request_carries_bundle_hash(self):
        bundle = make_test_bundle()
        session = Mock()
        session.post.side_effect = [
            response(200, {"accessToken": "token-value"}),
            response(201, {"id": bundle["datasetId"]}),
            response(200, {"lifecycleStatus": "ready"}),
        ]
        session.get.return_value = response(200, {"items": [], "total": 0, "pageSize": 100})

        result = sync_manifest(bundle, environ=ENV, session=session)

        self.assertEqual(result["status"], "published")
        registration = session.post.call_args_list[1].kwargs["json"]
        self.assertEqual(registration["manifestHash"], bundle["bundleHash"])
        self.assertEqual(registration["storageMode"], "bundle")
        self.assertEqual(registration["schemaVersion"], "dataset-bundle-v1")
