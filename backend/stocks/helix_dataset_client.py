"""把 stockdata 已发布 Manifest 幂等登记并发布到 Helix。

本地发布与远端同步是两个阶段：远端网络、权限、MFA 或凭据不可用时，本地不可变
Manifest 仍应成功落盘；调用方通过返回的 ``registration`` 状态看到远端结果。

安全约束：只从环境变量读取管理员凭据，不在异常、日志或返回体中回显密码、令牌
和响应正文。登录返回 202 表示 MFA/强制改密等需要人工完成的中间态，直接标记
blocked，不尝试绕过。
"""

from __future__ import annotations

import os
from typing import Any, Mapping, MutableMapping, Optional

import requests

from stocks.dataset_registration import (
    artifact_hash as _artifact_hash,
    build_registration_request,
)


class HelixDatasetClientError(RuntimeError):
    """远端登记失败；消息已经脱敏，可安全记录。"""


def _safe_result(status: str, reason: str, **extra: Any) -> dict:
    payload = {"status": status, "reason": reason[:500]}
    payload.update(extra)
    return payload


def _response_json(response) -> Mapping[str, Any]:
    try:
        value = response.json()
    except (ValueError, TypeError):
        return {}
    return value if isinstance(value, Mapping) else {}


def _status_error(action: str, response) -> HelixDatasetClientError:
    # 不拼接响应正文：服务端错误可能回显请求内容或其它敏感数据。
    return HelixDatasetClientError(f"Helix {action} 失败，HTTP {response.status_code}")


def _find_existing(session, base_url: str, token: str, dataset_id: str,
                   version: str) -> Optional[Mapping[str, Any]]:
    page = 1
    while True:
        response = session.get(
            f"{base_url}/api/v1/admin/datasets",
            params={"datasetId": dataset_id, "page": page, "pageSize": 100},
            headers={"Authorization": f"Bearer {token}"},
            timeout=20,
        )
        if response.status_code != 200:
            raise _status_error("查询数据集版本", response)
        payload = _response_json(response)
        items = payload.get("items", [])
        if not isinstance(items, list):
            raise HelixDatasetClientError("Helix 数据集列表响应格式不合法")
        for item in items:
            if isinstance(item, Mapping) and item.get("id") == dataset_id and item.get("version") == version:
                return item
        total = int(payload.get("total", 0) or 0)
        page_size = int(payload.get("pageSize", 100) or 100)
        if page * page_size >= total or not items:
            return None
        page += 1


def _publish(session, base_url: str, token: str, dataset_id: str, version: str) -> Mapping[str, Any]:
    response = session.post(
        f"{base_url}/api/v1/admin/datasets/{dataset_id}/versions/{version}/publish",
        headers={"Authorization": f"Bearer {token}"},
        json={"reason": "stockdata automatic dataset publication"},
        timeout=20,
    )
    if response.status_code not in (200, 201):
        raise _status_error("发布数据集版本", response)
    return _response_json(response)


def _published_result(published: Mapping[str, Any], reason: str) -> dict:
    """Only report success after Helix confirms the immutable version is ready."""
    lifecycle = str(published.get("lifecycleStatus", "")).strip()
    if lifecycle != "ready":
        return _safe_result(
            "blocked",
            f"Helix 发布接口已返回，但版本生命周期为 {lifecycle or 'unknown'}，需人工确认",
        )
    return _safe_result("published", reason, lifecycleStatus="ready")


def sync_manifest(
    manifest: Mapping[str, Any],
    *,
    environ: Optional[Mapping[str, str]] = None,
    session=None,
) -> dict:
    """登记并发布一个 Manifest；返回结构化状态，不抛出网络/权限错误。

    幂等规则：
    - 同 id/version/manifestHash：已 ready 则 already_published，registered 则继续发布；
    - 同 id/version 不同 hash：conflict，绝不覆盖不可变版本；
    - 远端不存在：登记后只发布本次刚登记的版本。
    """
    env = environ if environ is not None else os.environ
    base_url = str(env.get("HELIX_API_BASE_URL", "")).strip().rstrip("/")
    email = str(env.get("HELIX_ADMIN_EMAIL", "")).strip()
    password = str(env.get("HELIX_ADMIN_PASSWORD", ""))
    if not base_url or not email or not password:
        return _safe_result(
            "blocked",
            "未配置 HELIX_API_BASE_URL/HELIX_ADMIN_EMAIL/HELIX_ADMIN_PASSWORD，已保留本地发布",
        )

    client = session or requests.Session()
    dataset_id = str(manifest.get("datasetId", "")).strip()
    version = str(manifest.get("releaseVersion", "")).strip()
    # 与登记导出共用同一 hash 提取规则：组合清单读 bundleHash，
    # 普通 Manifest 读 manifestHash；Helix 侧字段仍叫 manifestHash。
    manifest_hash = _artifact_hash(manifest)
    if not dataset_id or not version or not manifest_hash:
        return _safe_result("failed", "Manifest 缺少 datasetId/releaseVersion/manifestHash")

    try:
        login = client.post(
            f"{base_url}/api/v1/auth/login",
            json={"email": email, "password": password},
            timeout=20,
        )
        if login.status_code == 202:
            return _safe_result("blocked", "Helix 管理员登录要求 MFA 或强制改密，需人工完成")
        if login.status_code != 200:
            raise _status_error("管理员登录", login)
        access_token = str(_response_json(login).get("accessToken", "")).strip()
        if not access_token:
            raise HelixDatasetClientError("Helix 登录成功但未返回 accessToken")

        existing = _find_existing(client, base_url, access_token, dataset_id, version)
        if existing is not None:
            existing_hash = str(existing.get("manifestHash", "")).strip()
            if existing_hash != manifest_hash:
                return _safe_result(
                    "conflict",
                    "Helix 已存在同 id/version 但 manifestHash 不同，拒绝覆盖不可变版本",
                )
            lifecycle = str(existing.get("lifecycleStatus", "")).strip()
            if lifecycle == "ready":
                return _safe_result("already_published", "Helix 版本已发布且 hash 一致")
            if lifecycle != "registered":
                return _safe_result(
                    "blocked",
                    f"Helix 版本 hash 一致但生命周期为 {lifecycle or 'unknown'}，不能自动发布",
                )
            published = _publish(client, base_url, access_token, dataset_id, version)
            return _published_result(published, "Helix 既有 registered 版本已发布")

        registration = build_registration_request(
            manifest,
            service_status="available",
        )
        response = client.post(
            f"{base_url}/api/v1/admin/datasets",
            headers={"Authorization": f"Bearer {access_token}"},
            json=registration,
            timeout=20,
        )
        if response.status_code not in (200, 201):
            raise _status_error("登记数据集版本", response)
        published = _publish(client, base_url, access_token, dataset_id, version)
        return _published_result(published, "已登记并发布到 Helix")
    except (requests.RequestException, HelixDatasetClientError) as exc:
        message = str(exc)
        # 防止第三方异常意外包含 URL 查询串、令牌或口令。
        for secret in (password,):
            if secret:
                message = message.replace(secret, "[redacted]")
        return _safe_result("failed", message)
