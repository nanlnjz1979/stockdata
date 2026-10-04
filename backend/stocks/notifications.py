"""可选的 webhook 告警。

设计原则：

- **不绑定渠道**。企业微信、钉钉、Server酱、自建接口都接受一个 URL 的 POST，
  因此这里只发通用 JSON，不引入任何 SDK、不处理各家签名差异。
- **未配置即静默跳过**。未设 STOCKDATA_ALERT_WEBHOOK 时不报错、不提示，
  退化为纯日志告警。
- **失败绝不影响调用方**。告警是旁路：网络不通、对方返回 500、超时，都只记
  日志。定时任务不能因为告警发不出去而失败。
"""

import json
import logging
import os
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)

ALERT_WEBHOOK_ENV = "STOCKDATA_ALERT_WEBHOOK"
DEFAULT_TIMEOUT_SECONDS = 5


def webhook_url() -> Optional[str]:
    """返回已配置的 webhook URL；未配置返回 None。"""
    value = (os.getenv(ALERT_WEBHOOK_ENV) or "").strip()
    return value or None


def is_configured() -> bool:
    return webhook_url() is not None


def send_alert(title: str, message: str, *, level: str = "warning",
               extra: Optional[Dict[str, Any]] = None) -> bool:
    """发送告警。返回是否发送成功；未配置时返回 False 且不报错。

    调用方无需处理异常——本函数自行吞掉所有错误并记日志。
    """
    url = webhook_url()
    if not url:
        logger.debug("未配置 %s，跳过 webhook 告警", ALERT_WEBHOOK_ENV)
        return False

    payload: Dict[str, Any] = {
        "source": "stockdata",
        "level": level,
        "title": title,
        # 同时给出 text 字段：多数机器人（企业微信/钉钉/Server酱）直接读 text
        "text": f"[{level}] {title}\n{message}",
        "message": message,
    }
    if extra:
        payload["extra"] = extra

    try:
        import requests

        response = requests.post(
            url,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            timeout=DEFAULT_TIMEOUT_SECONDS,
            # 与项目其余出网逻辑一致：显式禁用代理，避免继承客户端代理设置
            proxies={"http": None, "https": None},
        )
    except Exception as exc:
        logger.warning("webhook 告警发送失败（网络异常）: %s", exc)
        return False

    if response.status_code >= 400:
        # 多数机器人把业务错误放在 body 里而 HTTP 仍是 200，故两者都记
        logger.warning(
            "webhook 告警返回异常状态 %s: %s",
            response.status_code, (response.text or "")[:200],
        )
        return False

    logger.info("webhook 告警已发送: %s", title)
    return True
