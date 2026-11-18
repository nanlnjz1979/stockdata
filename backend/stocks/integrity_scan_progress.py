"""数据巡检阶段、进度和 API 快照的纯函数模型。

本模块不访问数据库、不启动线程。任务层负责在阶段边界写入内存状态，
视图层负责把状态或 IntegrityRun 规范化为同一份前端快照。
"""

import json
import math
from datetime import datetime
from typing import Optional

from django.utils import timezone

STAGE_PREPARING = 'preparing'
STAGE_CROSS_TABLE = 'cross_table'
STAGE_SCANNING = 'scanning'
STAGE_SUMMARIZING = 'summarizing'
STAGE_DONE = 'done'
STAGE_UNKNOWN = 'unknown'

STAGE_ORDER = (
    STAGE_PREPARING,
    STAGE_CROSS_TABLE,
    STAGE_SCANNING,
    STAGE_SUMMARIZING,
)

STAGE_LABELS = {
    STAGE_PREPARING: '准备数据',
    STAGE_CROSS_TABLE: '跨表检查',
    STAGE_SCANNING: '扫描股票',
    STAGE_SUMMARIZING: '汇总结果',
    STAGE_DONE: '已完成',
    STAGE_UNKNOWN: '阶段信息不可用',
}

STATUS_LABELS = {
    'queued': '排队中',
    'running': '运行中',
    'success': '已完成',
    'stopped': '已停止',
    'failed': '运行失败',
    'interrupted': '运行中断',
}

STATUS_MESSAGES = {
    'queued': '巡检已排队',
    'running': '巡检进行中',
    'success': '巡检完成',
    'stopped': '巡检已停止',
    'failed': '巡检运行失败',
    'interrupted': '服务端已无对应执行线程，可重新发起巡检',
}

_UNFINISHED_STATUSES = {'queued', 'running'}


def _json_object(raw_summary: str) -> dict:
    try:
        value = json.loads(raw_summary or '{}')
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def merge_run_summary(raw_summary: str, updates: dict) -> str:
    """合并已有摘要，避免覆盖巡检逻辑原先写入的字段。"""
    summary = _json_object(raw_summary)
    summary.update(updates)
    return json.dumps(summary, ensure_ascii=False)


def _as_datetime(value) -> Optional[datetime]:
    if value is None or value == '':
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    except (TypeError, ValueError):
        return None


def _iso(value) -> Optional[str]:
    parsed = _as_datetime(value)
    return parsed.isoformat() if parsed else None


def _elapsed_seconds(started_at, ended_at=None, now=None) -> Optional[int]:
    started = _as_datetime(started_at)
    if not started:
        return None
    ended = _as_datetime(ended_at) or now or timezone.now()
    if started.tzinfo is None and ended.tzinfo is not None:
        started = timezone.make_aware(started)
    elif started.tzinfo is not None and ended.tzinfo is None:
        ended = timezone.make_aware(ended)
    return max(0, int((ended - started).total_seconds()))


def pass_rate(checked: int, passed: int, errors: int) -> Optional[float]:
    effective = int(checked or 0) - int(errors or 0)
    if effective <= 0:
        return None
    return round(int(passed or 0) / effective * 100, 1)


def stage_progress(stage: str, checked: int, total: int) -> Optional[float]:
    checked = int(checked or 0)
    total = int(total or 0)
    if stage == STAGE_SCANNING:
        if total <= 0:
            return 0.0
        return round(min(100.0, max(0.0, checked / total * 100)), 1)
    if stage == STAGE_DONE:
        return 100.0
    return None


def overall_progress(stage: str, checked: int, total: int) -> Optional[float]:
    checked = int(checked or 0)
    total = int(total or 0)
    if stage == STAGE_PREPARING:
        return 0.0
    if stage == STAGE_CROSS_TABLE:
        return 5.0
    if stage == STAGE_SCANNING:
        if total <= 0:
            return 15.0
        return round(15.0 + min(80.0, max(0.0, checked / total * 80.0)), 1)
    if stage == STAGE_SUMMARIZING:
        return 95.0
    if stage == STAGE_DONE:
        return 100.0
    if stage == STAGE_UNKNOWN and checked > 0 and total > 0:
        return round(15.0 + min(80.0, checked / total * 80.0), 1)
    return None


def eta_seconds(stage: str, checked: int, total: int,
                stage_started_at, now=None) -> Optional[int]:
    checked = int(checked or 0)
    total = int(total or 0)
    if stage != STAGE_SCANNING or checked < 20 or total <= checked:
        return None
    started = _as_datetime(stage_started_at)
    if not started:
        return None
    current = _as_datetime(now) or timezone.now()
    if started.tzinfo is None and current.tzinfo is not None:
        started = timezone.make_aware(started)
    elif started.tzinfo is not None and current.tzinfo is None:
        current = timezone.make_aware(current)
    elapsed = (current - started).total_seconds()
    if elapsed < 10:
        return None
    rate = checked / elapsed
    if rate <= 0:
        return None
    return int(math.ceil((total - checked) / rate))


def display_status(status: str, worker_active: bool) -> str:
    status = status or 'queued'
    if status in _UNFINISHED_STATUSES and not worker_active:
        return 'interrupted'
    return status


def _build_snapshot(
    *,
    run_id,
    running: bool,
    stopping: bool,
    status: str,
    total: int,
    checked: int,
    passed: int,
    warning: int,
    failed: int,
    errors: int,
    explained: int = 0,
    stage: str,
    started_at,
    stage_started_at,
    ended_at,
    message: str,
    dataset_checked: bool,
    dataset_issue_count: int,
    stage_timings: Optional[dict],
    elapsed: Optional[int],
    now=None,
) -> dict:
    now = now or timezone.now()
    stage = stage if stage in STAGE_LABELS else STAGE_UNKNOWN
    shown_status = display_status(status, running)
    if shown_status == 'interrupted':
        message = STATUS_MESSAGES['interrupted']
    elif not message:
        message = STATUS_MESSAGES.get(shown_status, shown_status)
    return {
        'run_id': run_id,
        'running': bool(running),
        'stopping': bool(stopping),
        'status': status,
        'display_status': shown_status,
        'stage': stage,
        'stage_label': STAGE_LABELS[stage],
        'stage_progress': stage_progress(stage, checked, total),
        'overall_progress': overall_progress(stage, checked, total),
        'total': int(total or 0),
        'checked': int(checked or 0),
        'passed': int(passed or 0),
        'warning': int(warning or 0),
        'failed': int(failed or 0),
        'explained': int(explained or 0),
        'errors': int(errors or 0),
        'pass_rate': pass_rate(checked, passed, errors),
        'dataset_checked': bool(dataset_checked),
        'dataset_issue_count': int(dataset_issue_count or 0),
        'started_at': _iso(started_at),
        'stage_started_at': _iso(stage_started_at),
        'ended_at': _iso(ended_at),
        'elapsed_seconds': elapsed if elapsed is not None else _elapsed_seconds(
            started_at, ended_at, now=now
        ),
        'eta_seconds': eta_seconds(stage, checked, total, stage_started_at, now=now)
        if running else None,
        'message': message,
        'stale': shown_status == 'interrupted',
        'stage_timings': stage_timings if isinstance(stage_timings, dict) else {},
    }


def snapshot_from_state(state: dict, now=None) -> dict:
    running = bool(state.get('running'))
    status = state.get('status') or ('running' if running else 'success')
    stage = state.get('stage') or STAGE_PREPARING
    return _build_snapshot(
        run_id=state.get('run_id'),
        running=running,
        stopping=bool(state.get('stopping')),
        status=status,
        total=state.get('total') or 0,
        checked=state.get('checked') or 0,
        passed=state.get('passed') or 0,
        warning=state.get('warning') or 0,
        failed=state.get('failed') or 0,
        explained=state.get('explained') or 0,
        errors=state.get('errors') or 0,
        stage=stage,
        started_at=state.get('started_at'),
        stage_started_at=state.get('stage_started_at'),
        ended_at=state.get('ended_at'),
        message=state.get('message') or '',
        dataset_checked=bool(state.get('dataset_checked')),
        dataset_issue_count=state.get('dataset_issue_count') or 0,
        stage_timings=state.get('stage_timings') or {},
        elapsed=None,
        now=now,
    )


def snapshot_from_run(run, now=None) -> dict:
    summary = _json_object(getattr(run, 'summary', ''))
    stage = summary.get('final_stage')
    if not stage:
        stage = STAGE_DONE if run.status == 'success' else STAGE_UNKNOWN
    timings = summary.get('stage_timings') or {}
    stage_timing = timings.get(stage) or {}
    elapsed = summary.get('elapsed_seconds')
    if not isinstance(elapsed, int):
        elapsed = _elapsed_seconds(run.started, run.finished, now=now)
    message = summary.get('failure_message') or STATUS_MESSAGES.get(run.status, run.status)
    return _build_snapshot(
        run_id=run.id,
        running=False,
        stopping=False,
        status=run.status,
        total=run.total,
        checked=run.checked,
        passed=run.passed,
        warning=run.warning,
        failed=run.failed,
        explained=getattr(run, 'explained', 0),
        errors=run.errors,
        stage=stage,
        started_at=run.started,
        stage_started_at=stage_timing.get('started_at'),
        ended_at=run.finished,
        message=message,
        dataset_checked=bool(summary.get('dataset_checked')),
        dataset_issue_count=summary.get('dataset_issue_count') or 0,
        stage_timings=timings,
        elapsed=elapsed,
        now=now,
    )
