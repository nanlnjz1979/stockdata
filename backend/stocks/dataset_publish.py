"""数据集 Manifest 的落盘与发布。

职责：把构建好的 Manifest 持久化为不可变产物，并登记到 stockdata 侧的版本表，
供 Helix 管理员按 ``datasetId + version + manifestHash`` 登记。

不可变性是这里的核心约束：**版本一旦发布就不能修改**。数据修复必须新建版本
（新 version + 新 hash），历史 RunSpec 不回写。因此：

- 目标文件已存在即拒绝发布（``VersionAlreadyPublished``），不覆盖、不追加。
- 写入后重新读取校验，确认落盘内容与内存一致。
- 版本表按 (dataset_id, version) 唯一，重复发布被拒绝。

落盘路径：``{base_dir}/datasets/{datasetId}/releases/{version}/manifest.json``，
与契约文档推荐的路径一致。datasetId 与 version 都做标识符校验并走 safe_join，
防止 ``../`` 之类穿越。
"""

import json
import logging
import os
import re
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Dict, List, Mapping, Optional

from django.conf import settings

from stocks.dataset_manifest import verify_manifest
from stocks.manifest_hash import ManifestError

logger = logging.getLogger(__name__)

VERSION_TABLE = "dataset_manifest_versions"

# 数据集 ID 允许小写字母、数字、连字符与下划线；版本允许数字、字母、点、连字符。
DATASET_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
VERSION_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")

MANIFEST_FILENAME = "manifest.json"

VERSION_TABLE_DDL = f"""CREATE TABLE IF NOT EXISTS {VERSION_TABLE} (
    dataset_id LowCardinality(String),
    version String,
    manifest_hash String,
    coverage_start Date,
    coverage_end Date,
    quality_status LowCardinality(String),
    storage_mode LowCardinality(String),
    manifest_json String,
    manifest_path String,
    published_at DateTime64(3)
) ENGINE = ReplacingMergeTree(published_at)
ORDER BY (dataset_id, version)"""


class PublishError(RuntimeError):
    """发布无法完成。"""


class VersionAlreadyPublished(PublishError):
    """该 datasetId + version 已发布，拒绝覆盖（版本不可变）。"""


@dataclass(frozen=True)
class PublishedVersion:
    """版本表中的一条记录。"""

    dataset_id: str
    version: str
    manifest_hash: str
    coverage_start: date
    coverage_end: date
    quality_status: str
    storage_mode: str
    manifest_path: str
    published_at: datetime

    def as_dict(self) -> Dict[str, Any]:
        return {
            "datasetId": self.dataset_id,
            "version": self.version,
            "manifestHash": self.manifest_hash,
            "coverageStart": self.coverage_start.isoformat(),
            "coverageEnd": self.coverage_end.isoformat(),
            "qualityStatus": self.quality_status,
            "storageMode": self.storage_mode,
            "manifestPath": self.manifest_path,
            "publishedAt": self.published_at.isoformat(),
        }


def _validate_identifier(value: str, pattern: re.Pattern, field_name: str) -> str:
    if not isinstance(value, str) or not pattern.match(value):
        raise PublishError(f"{field_name} 格式不合法: {value!r}")
    return value


def manifest_dir(base_dir: Optional[str], dataset_id: str, version: str) -> str:
    """返回某版本的 Manifest 目录，并确保落在 datasets 根内。"""
    _validate_identifier(dataset_id, DATASET_ID_PATTERN, "datasetId")
    _validate_identifier(version, VERSION_PATTERN, "version")

    root = os.path.join(str(base_dir or settings.BASE_DIR), "datasets")
    target = os.path.abspath(os.path.join(root, dataset_id, "releases", version))
    root_abs = os.path.abspath(root)
    # 双保险：模式校验已挡住穿越，这里再确认最终路径确实在根内
    if not (target == root_abs or target.startswith(root_abs + os.sep)):
        raise PublishError(f"目标路径越出 datasets 根目录: {target}")
    return target


def ensure_version_table(conn) -> None:
    conn.execute(VERSION_TABLE_DDL)


def find_published(conn, dataset_id: str, version: str) -> Optional[PublishedVersion]:
    """查询某版本是否已发布；不存在返回 None。"""
    ensure_version_table(conn)
    rows = conn.execute(
        f"""SELECT dataset_id, version, manifest_hash, coverage_start, coverage_end,
                   quality_status, storage_mode, manifest_path, published_at
            FROM {VERSION_TABLE}
            WHERE dataset_id = %(dataset_id)s AND version = %(version)s
            ORDER BY published_at DESC LIMIT 1""",
        {"dataset_id": dataset_id, "version": version},
    )
    if not rows:
        return None
    row = rows[0]
    return PublishedVersion(
        dataset_id=row[0], version=row[1], manifest_hash=row[2],
        coverage_start=row[3], coverage_end=row[4], quality_status=row[5],
        storage_mode=row[6], manifest_path=row[7], published_at=row[8],
    )


def list_published(conn, dataset_id: Optional[str] = None) -> List[PublishedVersion]:
    """列出已发布版本，可按数据集过滤。"""
    ensure_version_table(conn)
    where = "WHERE dataset_id = %(dataset_id)s" if dataset_id else ""
    rows = conn.execute(
        f"""SELECT dataset_id, version, manifest_hash, coverage_start, coverage_end,
                   quality_status, storage_mode, manifest_path, published_at
            FROM {VERSION_TABLE} {where}
            ORDER BY dataset_id, published_at DESC""",
        {"dataset_id": dataset_id} if dataset_id else {},
    )
    return [
        PublishedVersion(
            dataset_id=r[0], version=r[1], manifest_hash=r[2],
            coverage_start=r[3], coverage_end=r[4], quality_status=r[5],
            storage_mode=r[6], manifest_path=r[7], published_at=r[8],
        )
        for r in rows or []
    ]


def publish_manifest(conn, manifest: Mapping[str, Any],
                     base_dir: Optional[str] = None) -> PublishedVersion:
    """把 Manifest 落盘并登记，返回发布记录。

    版本不可变：目标文件已存在、或版本表已有同 (dataset_id, version) 记录时，
    抛 VersionAlreadyPublished。
    """
    verify_manifest(manifest)

    dataset_id = manifest["datasetId"]
    version = manifest["releaseVersion"]
    _validate_identifier(dataset_id, DATASET_ID_PATTERN, "datasetId")
    _validate_identifier(version, VERSION_PATTERN, "version")

    existing = find_published(conn, dataset_id, version)
    if existing is not None:
        raise VersionAlreadyPublished(
            f"{dataset_id}@{version} 已发布（hash={existing.manifest_hash}），"
            "版本不可变；如需修正数据请发布新版本"
        )

    target_dir = manifest_dir(base_dir, dataset_id, version)
    target_path = os.path.join(target_dir, MANIFEST_FILENAME)

    if os.path.exists(target_path):
        # 磁盘已有产物但版本表没有：属于不一致状态，不擅自覆盖
        raise VersionAlreadyPublished(
            f"目标文件已存在但未登记: {target_path}；请人工确认后再处理"
        )

    os.makedirs(target_dir, exist_ok=True)
    payload = json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True)
    with open(target_path, "w", encoding="utf-8") as handle:
        handle.write(payload)

    # 落盘后重新读取校验，确认内容与内存一致
    with open(target_path, "r", encoding="utf-8") as handle:
        reloaded = json.load(handle)
    verify_manifest(reloaded)
    if reloaded.get("manifestHash") != manifest.get("manifestHash"):
        raise PublishError("落盘后 manifestHash 与内存不一致，发布中止")

    published_at = datetime.now()
    try:
        conn.execute(
            f"""INSERT INTO {VERSION_TABLE}
                (dataset_id, version, manifest_hash, coverage_start, coverage_end,
                 quality_status, storage_mode, manifest_json, manifest_path, published_at)
                VALUES""",
            [(
                dataset_id,
                version,
                manifest["manifestHash"],
                date.fromisoformat(manifest["coverage"]["start"]),
                date.fromisoformat(manifest["coverage"]["end"]),
                manifest.get("qualityStatus", ""),
                manifest.get("storageMode", ""),
                json.dumps(manifest, ensure_ascii=False, sort_keys=True),
                target_path,
                published_at,
            )],
        )
    except Exception:
        # 登记失败：回滚刚落盘的文件，保证「文件存在 ⟺ 已登记」。
        # 否则文件残留而版本表无记录，后续对该版本的发布会被误判为孤儿文件永久拒绝。
        try:
            os.remove(target_path)
            logger.warning("登记版本失败，已回滚 Manifest 文件: %s", target_path)
        except OSError:
            logger.error("登记版本失败且回滚 Manifest 文件失败: %s", target_path, exc_info=True)
        raise

    logger.info("数据集 Manifest 已发布 dataset=%s version=%s hash=%s path=%s",
                dataset_id, version, manifest["manifestHash"], target_path)

    return PublishedVersion(
        dataset_id=dataset_id, version=version,
        manifest_hash=manifest["manifestHash"],
        coverage_start=date.fromisoformat(manifest["coverage"]["start"]),
        coverage_end=date.fromisoformat(manifest["coverage"]["end"]),
        quality_status=manifest.get("qualityStatus", ""),
        storage_mode=manifest.get("storageMode", ""),
        manifest_path=target_path, published_at=published_at,
    )


def read_published_manifest(record: PublishedVersion) -> Dict[str, Any]:
    """从磁盘读回已发布的 Manifest 原文。

    hash 覆盖 generatedAt 等字段，无法事后重算，故必须读原文而非重建。
    """
    if not record.manifest_path or not os.path.exists(record.manifest_path):
        raise PublishError(f"Manifest 文件不存在: {record.manifest_path}")
    with open(record.manifest_path, "r", encoding="utf-8") as handle:
        manifest = json.load(handle)
    verify_manifest(manifest)
    if manifest.get("manifestHash") != record.manifest_hash:
        raise ManifestError(
            f"磁盘上的 Manifest 与版本表登记不一致: "
            f"表={record.manifest_hash} 文件={manifest.get('manifestHash')}"
        )
    return manifest
