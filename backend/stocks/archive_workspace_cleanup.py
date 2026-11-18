"""backup_exports 工作目录的保留期清理。

装载任务（LoadJob）和归档任务（DataArchiveJob）都会在
``data/backup_exports/<job_id>/`` 下留一份 source/merged/load/rollback 现场。
任务完成后它只剩排查价值，但没有保留期限也没有容量上限，跑得越多堆得越大
（2026-11-18 实测 234 个目录、约 101 GiB），所以这里统一按「终态 + 保留期」
回收。

设计要点：

* 只删「明确终态且已过保留期」的目录；活跃、待恢复、未知状态一律保留。
* 成功保留 3 天、失败保留 14 天：失败现场要多留一段时间便于排查。
* 没有任务记录只剩目录的「孤儿」，按目录 mtime 给 3 天宽限期，避免删掉
  刚建好、还没写数据库记录的工作目录。
* 计划（plan）与执行（apply）分离，dry_run 只算不删。
* 单个目录删除失败只记数，不中断整批。

删除是不可逆操作，因此所有判断都偏向「不确定就保留」。
"""

import logging
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional

from django.conf import settings

logger = logging.getLogger(__name__)

SUCCESS_RETENTION_DAYS = 3
FAILURE_RETENTION_DAYS = 14
ORPHAN_GRACE_DAYS = 3

# 只有这些状态算「已结束、可以进入保留期判定」；其余（含 needs_recovery、
# 各种 committing / loading 中间态、queued / running）一律当作仍需现场。
TERMINAL_SUCCESS = frozenset({'completed'})
TERMINAL_FAILURE = frozenset({
    'failed', 'partial', 'source_changed', 'validation_failed',
    'export_failed', 'load_failed', 'cancelled',
})
# needs_recovery 必须人工确认现场，单独列出，保证它不会被误判为失败而清理。
MANUAL_RECOVERY = frozenset({'needs_recovery'})
# 活跃状态：这些任务还需要现场，任何情况下都不清理。
ACTIVE_STATUSES = frozenset({'queued', 'running'})


def _aware(value: Optional[datetime], default: datetime) -> datetime:
    """把可能来自 ORM 的时间统一成带时区的 datetime。"""
    if value is None:
        return default
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def _terminal_time(job: Any, now: datetime) -> datetime:
    """终态时间：优先 ended_at，其次 updated_at，最后退回 created_at。"""
    return _aware(
        getattr(job, 'ended_at', None) or getattr(job, 'updated_at', None)
        or getattr(job, 'created_at', None),
        now,
    )


def _status_and_time(job: Any, now: datetime):
    return str(getattr(job, 'status', '') or '').strip().lower(), _terminal_time(job, now)


def build_cleanup_plan(
    *,
    root: Path,
    now: datetime,
    dirs: Iterable[str],
    load_jobs: Mapping[str, Any],
    archive_jobs: Mapping[str, Any],
    success_retention_days: int = SUCCESS_RETENTION_DAYS,
    failure_retention_days: int = FAILURE_RETENTION_DAYS,
    orphan_grace_days: int = ORPHAN_GRACE_DAYS,
) -> List[Dict[str, Any]]:
    """计算每个工作目录的处置决定，不做任何删除。

    ``load_jobs`` / ``archive_jobs`` 是 job_id -> 任务对象的映射，可注入以便
    单元测试；生产调用由 :func:`cleanup_workspaces` 从两张表读取。
    """
    root = Path(root)
    now = _aware(now, now)
    plan: List[Dict[str, Any]] = []

    for name in dirs:
        path = root / name
        item: Dict[str, Any] = {
            'job_id': name,
            'path': path,
            'action': 'keep',
            'reason': 'unknown',
            'age_days': None,
            'retention_days': None,
        }

        # 装载记录优先：它是这 234 个目录的主要来源，且与归档 job_id 冲突时
        # 必须以正在执行的装载任务为准。
        job = load_jobs.get(name)
        if job is not None:
            status, terminal_at = _status_and_time(job, now)
            if status in ACTIVE_STATUSES or status in MANUAL_RECOVERY:
                item['reason'] = 'active' if status in ACTIVE_STATUSES else 'needs_recovery'
                plan.append(item)
                continue
            if status in TERMINAL_SUCCESS:
                retention = success_retention_days
                expired_reason = 'completed_expired'
            elif status in TERMINAL_FAILURE:
                retention = failure_retention_days
                expired_reason = 'failed_expired'
            else:
                # 不在白名单的状态（含未来新增的中间态）一律保留。
                item['reason'] = 'active'
                plan.append(item)
                continue
        else:
            job = archive_jobs.get(name)
            if job is not None:
                status, terminal_at = _status_and_time(job, now)
                if status in MANUAL_RECOVERY:
                    item['reason'] = 'needs_recovery'
                    plan.append(item)
                    continue
                if status in TERMINAL_SUCCESS:
                    retention = success_retention_days
                    expired_reason = 'completed_expired'
                elif status in TERMINAL_FAILURE:
                    retention = failure_retention_days
                    expired_reason = 'failed_expired'
                else:
                    item['reason'] = 'active'
                    plan.append(item)
                    continue
            else:
                # 孤儿目录：以目录 mtime 作为最后修改时间，给宽限期。
                try:
                    mtime = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
                except OSError:
                    item['reason'] = 'stat_failed'
                    plan.append(item)
                    continue
                age_days = max(0, int((now - mtime).total_seconds() // 86400))
                item['age_days'] = age_days
                item['retention_days'] = orphan_grace_days
                if age_days >= orphan_grace_days:
                    item['action'] = 'delete'
                    item['reason'] = 'orphan_expired'
                else:
                    item['reason'] = 'orphan_recent'
                plan.append(item)
                continue

        age_days = max(0, int((now - terminal_at).total_seconds() // 86400))
        item['age_days'] = age_days
        item['retention_days'] = retention
        if age_days >= retention:
            item['action'] = 'delete'
            item['reason'] = expired_reason
        else:
            item['reason'] = 'recent'
        plan.append(item)

    return plan


def _dir_size(path: Path) -> int:
    total = 0
    try:
        for child in path.rglob('*'):
            if child.is_file():
                try:
                    total += child.stat().st_size
                except OSError:
                    pass
    except OSError:
        pass
    return total


def apply_cleanup_plan(plan: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> Dict[str, Any]:
    """按计划删目录。``dry_run=True`` 只统计不删。"""
    stats = {
        'scanned': 0,
        'removed': 0,
        'would_remove': 0,
        'kept': 0,
        'freed_bytes': 0,
        'errors': 0,
        'removed_ids': [],
        'error_ids': [],
    }
    for item in plan:
        stats['scanned'] += 1
        if item.get('action') != 'delete':
            stats['kept'] += 1
            continue
        if dry_run:
            stats['would_remove'] += 1
            continue
        path = Path(item['path'])
        job_id = str(item.get('job_id') or path.name)
        size = _dir_size(path)
        try:
            shutil.rmtree(path)
        except OSError:
            stats['errors'] += 1
            stats['error_ids'].append(job_id)
            logger.warning('[工作区清理] 删除失败 job=%s path=%s', job_id, path, exc_info=True)
            continue
        stats['removed'] += 1
        stats['freed_bytes'] += size
        stats['removed_ids'].append(job_id)
        logger.info('[工作区清理] 已删除 job=%s 释放 %d 字节 原因=%s',
                    job_id, size, item.get('reason'))
    return stats


def cleanup_workspaces(
    *,
    root: Optional[Path] = None,
    now: Optional[datetime] = None,
    dry_run: bool = False,
    success_retention_days: int = SUCCESS_RETENTION_DAYS,
    failure_retention_days: int = FAILURE_RETENTION_DAYS,
    orphan_grace_days: int = ORPHAN_GRACE_DAYS,
) -> Dict[str, Any]:
    """生产入口：读两张任务表，算计划并执行；供定时任务与手动接口调用。"""
    from stocks.models import DataArchiveJob, LoadJob

    base = Path(root) if root is not None else (
        Path(settings.BASE_DIR) / 'data' / 'backup_exports'
    )
    moment = _aware(now or datetime.now(timezone.utc), datetime.now(timezone.utc))
    if not base.is_dir():
        return {'scanned': 0, 'removed': 0, 'would_remove': 0, 'kept': 0,
                'freed_bytes': 0, 'errors': 0, 'removed_ids': [], 'error_ids': [],
                'root_missing': True}

    # 只扫描直接子目录：工作目录始终是 backup_exports/<job_id>。
    dirs = sorted(p.name for p in base.iterdir() if p.is_dir())
    load_jobs = {row.job_id: row for row in LoadJob.objects.all().only(
        'job_id', 'status', 'ended_at', 'updated_at', 'created_at')}
    archive_jobs = {row.job_id: row for row in DataArchiveJob.objects.all().only(
        'job_id', 'status', 'ended_at', 'created_at')}

    plan = build_cleanup_plan(
        root=base,
        now=moment,
        dirs=dirs,
        load_jobs=load_jobs,
        archive_jobs=archive_jobs,
        success_retention_days=success_retention_days,
        failure_retention_days=failure_retention_days,
        orphan_grace_days=orphan_grace_days,
    )
    stats = apply_cleanup_plan(plan, dry_run=dry_run)
    stats['root'] = str(base)
    logger.info('[工作区清理] 完成 dry_run=%s scanned=%s removed=%s kept=%s errors=%s freed=%s',
                dry_run, stats['scanned'], stats['removed'], stats['kept'],
                stats['errors'], stats['freed_bytes'])
    return stats


def archive_workspace_cleanup_job(dry_run: bool = False) -> Dict[str, Any]:
    """定时任务入口：每天跑一次，回收过期的归档/装载工作目录。"""
    return cleanup_workspaces(dry_run=dry_run)
