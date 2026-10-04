"""告警通知测试。

两个重点：

1. webhook 是旁路——未配置时静默跳过，任何失败都不得抛给调用方。
2. 每日任务只在里程碑日推送，避免 90 天刷 90 条导致告警被忽略。
"""

import json
from datetime import date, timedelta
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase

from stocks.notifications import (
    ALERT_WEBHOOK_ENV,
    is_configured,
    send_alert,
    webhook_url,
)
from stocks.tasks.trading_calendar import ALERT_MILESTONE_DAYS, _alert_if_expiring
from stocks.trading_calendar import supported_calendar_end


class WebhookConfigTests(SimpleTestCase):
    def test_unconfigured_returns_none(self):
        with patch.dict("os.environ", {ALERT_WEBHOOK_ENV: ""}, clear=False):
            self.assertIsNone(webhook_url())
            self.assertFalse(is_configured())

    def test_whitespace_only_treated_as_unconfigured(self):
        with patch.dict("os.environ", {ALERT_WEBHOOK_ENV: "   "}, clear=False):
            self.assertIsNone(webhook_url())

    def test_configured_url_returned(self):
        with patch.dict("os.environ", {ALERT_WEBHOOK_ENV: "https://hook.example/x"},
                        clear=False):
            self.assertEqual(webhook_url(), "https://hook.example/x")
            self.assertTrue(is_configured())


class SendAlertTests(SimpleTestCase):
    def test_unconfigured_does_not_send(self):
        with patch.dict("os.environ", {ALERT_WEBHOOK_ENV: ""}, clear=False):
            with patch("requests.post") as post:
                self.assertFalse(send_alert("t", "m"))
                self.assertFalse(post.called)

    def test_sends_json_payload(self):
        response = MagicMock(status_code=200, text="ok")
        with patch.dict("os.environ", {ALERT_WEBHOOK_ENV: "https://hook.example/x"},
                        clear=False):
            with patch("requests.post", return_value=response) as post:
                self.assertTrue(send_alert("标题", "正文", extra={"days": 3}))
        payload = json.loads(post.call_args.kwargs["data"].decode("utf-8"))
        self.assertEqual(payload["source"], "stockdata")
        self.assertEqual(payload["title"], "标题")
        self.assertEqual(payload["message"], "正文")
        self.assertIn("正文", payload["text"])   # 机器人多读 text
        self.assertEqual(payload["extra"], {"days": 3})

    def test_proxies_disabled(self):
        response = MagicMock(status_code=200, text="ok")
        with patch.dict("os.environ", {ALERT_WEBHOOK_ENV: "https://hook.example/x"},
                        clear=False):
            with patch("requests.post", return_value=response) as post:
                send_alert("t", "m")
        self.assertEqual(post.call_args.kwargs["proxies"], {"http": None, "https": None})

    def test_network_error_is_swallowed(self):
        with patch.dict("os.environ", {ALERT_WEBHOOK_ENV: "https://hook.example/x"},
                        clear=False):
            with patch("requests.post", side_effect=OSError("network down")):
                self.assertFalse(send_alert("t", "m"))   # 不抛异常

    def test_http_error_status_returns_false(self):
        response = MagicMock(status_code=500, text="boom")
        with patch.dict("os.environ", {ALERT_WEBHOOK_ENV: "https://hook.example/x"},
                        clear=False):
            with patch("requests.post", return_value=response):
                self.assertFalse(send_alert("t", "m"))


class ExpiryAlertTests(SimpleTestCase):
    """每日任务的推送时机。"""

    def _run(self, state, days):
        with patch("stocks.tasks.trading_calendar.calendar_expiry_info") as info, \
             patch("stocks.tasks.trading_calendar.send_alert") as alert:
            info.return_value = {
                "state": state, "days_remaining": days,
                "message": f"剩 {days} 天",
                "coverage_end": supported_calendar_end().isoformat(),
            }
            _alert_if_expiring()
            return alert

    def test_no_alert_when_far_from_expiry(self):
        self.assertFalse(self._run("ok", 300).called)

    def test_no_alert_on_non_milestone_day(self):
        # 剩 88 天属临近区间但非里程碑，不推送，避免每日刷屏
        self.assertFalse(self._run("expiring_soon", 88).called)

    def test_alert_on_milestone_days(self):
        for days in ALERT_MILESTONE_DAYS:
            self.assertTrue(self._run("expiring_soon", days).called,
                            f"剩 {days} 天应推送")

    def test_expired_alerts_every_day(self):
        # 过期后依赖日历的检查正在失效，需持续提醒
        for days in (-1, -5, -30):
            self.assertTrue(self._run("expired", days).called)

    def test_expired_uses_error_level(self):
        alert = self._run("expired", -1)
        self.assertEqual(alert.call_args.kwargs["level"], "error")

    def test_expiring_uses_warning_level(self):
        alert = self._run("expiring_soon", 7)
        self.assertEqual(alert.call_args.kwargs["level"], "warning")

    def test_milestone_days_are_sane(self):
        self.assertTrue(all(d >= 0 for d in ALERT_MILESTONE_DAYS))
        self.assertEqual(sorted(ALERT_MILESTONE_DAYS, reverse=True),
                         list(ALERT_MILESTONE_DAYS))
