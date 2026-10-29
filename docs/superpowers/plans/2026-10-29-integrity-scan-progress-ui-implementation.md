# 数据巡检进度与状态面板 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 把“数据状态”页的数据巡检卡片改造成单一快照驱动的运行面板，清楚展示四阶段、总体进度、扫描进度、结果指标、耗时、ETA、历史运行和可读的问题明细。

**Architecture:** 后端新增纯函数进度模型，统一计算阶段、百分比、通过率、ETA、展示状态和旧运行降级；巡检线程在阶段边界更新现有内存控制状态，并把阶段耗时合并写入现有 `IntegrityRun.summary` JSON；API 继续保留旧字段并增加规范化快照。前端新增可单测的纯展示辅助模块，`status-update.js` 只通过一个 `renderScanState(snapshot)` 更新巡检卡片；历史选择和后台轮询分开处理，避免历史视图被实时状态覆盖。

**Tech Stack:** Django 4 / Django REST Framework、Python 3.9、原生 HTML/CSS/JavaScript（经典脚本、无构建步骤）、Django TestCase、Node.js 内置 `node:test`。

## Global Constraints

- 设计规格：`docs/superpowers/specs/2026-10-29-integrity-scan-progress-ui-design.md`。
- 阶段固定为：`preparing → cross_table → scanning → summarizing → done`；旧运行可为 `unknown`。
- 总体进度区间固定为：`preparing 0–5%`、`cross_table 5–15%`、`scanning 15–95%`、`summarizing 95–100%`、`done 100%`。
- 用户可见状态固定为：`queued / running / success / stopped / failed / interrupted`；`interrupted` 仅是 API 展示状态，不新增数据库枚举或迁移。
- 百分比字段范围均为 `0–100`，保留一位小数；`stage_progress`、`pass_rate`、`eta_seconds` 可为 `null`。
- `pass_rate = passed / (checked - errors)`；分母小于等于 0 时返回 `null`。
- ETA 只在 `scanning`、`checked >= 20`、扫描阶段已运行至少 10 秒、`total > checked` 且速率大于 0 时返回，向上取整；结束后为 `null`。
- 不改变巡检规则、严重度、告警、导出、补数任务、接口路径和下方两个工具 Tab 的业务功能。
- 不新增数据库字段或迁移；只合并 `IntegrityRun.summary` 中已有 JSON。
- 多线程计数更新复用 `_ctrl['lock']`；不新增数据库写压力。
- 前端继续使用 1.5 秒轮询，不引入 WebSocket；历史视图不得被后台轮询覆盖。
- 前端是经典脚本，不使用 ES module 构建链；纯辅助模块必须同时支持浏览器全局和 Node `require`。
- 当前工作树包含大量无关改动。`frontend/index.html`、`frontend/js/status-update.js`、`frontend/styles.css` 中已有用户改动，禁止整文件 `git add`；只能通过 `git add -p` 选择本功能 hunk，并在提交前检查 `git diff --cached`。
- 基线命令已确认可用：

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test stocks.tests.test_integrity_scan -v 2
node --check ../frontend/js/status-update.js
```

- 基线结果：巡检后端 51 个测试全部通过；Python 3.9.6；Node 26.8.2。

---

## File Structure

**Backend**

- Create `backend/stocks/integrity_scan_progress.py`
  - 纯函数进度模型：阶段常量、百分比、ETA、通过率、展示状态、运行/内存快照、JSON 摘要合并。
  - 不访问数据库、不启动线程、不依赖前端。
- Modify `backend/stocks/tasks/IntegrityScanTask.py`
  - 在阶段边界更新 `_ctrl['state']`。
  - 使用控制锁更新多线程计数。
  - 合并阶段摘要并持久化最终阶段。
  - 状态查询返回规范化快照，并识别无执行线程的未结束运行。
- Modify `backend/views/integrity_scan_views.py`
  - 历史列表和运行详情复用 `snapshot_from_run()`，新增阶段、百分比、耗时、通过率和 `display_status`。
- Create `backend/stocks/tests/test_integrity_scan_progress.py`
  - 覆盖纯进度模型和旧运行降级。
- Modify `backend/stocks/tests/test_integrity_scan.py`
  - 覆盖阶段顺序、摘要合并、并发计数、失败/停止收尾和 API 快照。

**Frontend**

- Create `frontend/js/integrity-scan-ui.js`
  - 浏览器/Node 双用纯函数：状态文案、耗时、百分比、运行选项、阶段时间线、问题明细映射、历史视图判断。
- Create `frontend/tests/integrity-scan-ui.test.js`
  - 使用 `node:test` 锁定纯前端展示规则。
- Create `backend/stocks/tests/test_integrity_scan_ui.py`
  - 静态契约测试：关键 DOM ID、脚本加载顺序、单一渲染入口、历史保护、问题筛选/展开和响应式 CSS 选择器。
- Modify `frontend/index.html`
  - 重构巡检卡片 DOM；把运行选择器移到巡检头部；增加严重度筛选；加载新辅助脚本。
- Modify `frontend/js/status-update.js`
  - 替换 `initIntegrityScan` 的状态渲染、历史选择、轮询和问题明细逻辑。
- Modify `frontend/styles.css`
  - 增加巡检面板、时间线、指标组、问题文本、响应式和主题样式；只给下方 Tab 增加从属间距。

---

## Public Interfaces

### Backend progress module

`backend/stocks/integrity_scan_progress.py` 必须导出：

```python
STAGE_PREPARING = 'preparing'
STAGE_CROSS_TABLE = 'cross_table'
STAGE_SCANNING = 'scanning'
STAGE_SUMMARIZING = 'summarizing'
STAGE_DONE = 'done'
STAGE_UNKNOWN = 'unknown'
STAGE_ORDER = (STAGE_PREPARING, STAGE_CROSS_TABLE, STAGE_SCANNING, STAGE_SUMMARIZING)
STAGE_LABELS: Dict[str, str]
STATUS_LABELS: Dict[str, str]

def merge_run_summary(raw_summary: str, updates: dict) -> str
def pass_rate(checked: int, passed: int, errors: int) -> Optional[float]
def stage_progress(stage: str, checked: int, total: int) -> Optional[float]
def overall_progress(stage: str, checked: int, total: int) -> Optional[float]
def eta_seconds(stage: str, checked: int, total: int,
                stage_started_at, now=None) -> Optional[int]
def display_status(status: str, worker_active: bool) -> str
def snapshot_from_state(state: dict, now=None) -> dict
def snapshot_from_run(run, now=None) -> dict
```

### API snapshot

状态接口和运行摘要必须至少包含：

```json
{
  "run_id": 20,
  "running": true,
  "stopping": false,
  "status": "running",
  "display_status": "running",
  "stage": "scanning",
  "stage_label": "扫描股票",
  "stage_progress": 24.9,
  "overall_progress": 34.9,
  "total": 4959,
  "checked": 1234,
  "passed": 1100,
  "warning": 120,
  "failed": 12,
  "errors": 2,
  "pass_rate": 98.9,
  "dataset_checked": true,
  "dataset_issue_count": 2,
  "started_at": "2026-10-29T17:00:16+08:00",
  "stage_started_at": "2026-10-29T17:00:21+08:00",
  "ended_at": null,
  "elapsed_seconds": 42,
  "eta_seconds": 108,
  "message": "正在扫描股票",
  "stale": false,
  "stage_timings": {}
}
```

历史列表额外保留 `trigger`、`finished_at`、`created_at`。

### Frontend helper module

`frontend/js/integrity-scan-ui.js` 必须暴露全局 `IntegrityScanUI`，并支持 `module.exports`。导出：

```javascript
{
  STAGES,
  STATUS_META,
  statusMeta(snapshot),
  formatDuration(seconds),
  formatPercent(value),
  runOptionLabel(run),
  stageTimeline(snapshot),
  findingView(finding),
  shouldRenderSummary(selectedRunId, snapshot),
  isActiveRun(snapshot)
}
```

---

## Task 1: Backend Progress Model

**Files:**
- Create: `backend/stocks/integrity_scan_progress.py`
- Test: `backend/stocks/tests/test_integrity_scan_progress.py`

**Interfaces:**
- Consumes: Django `timezone.now()` and plain `IntegrityRun`-like objects.
- Produces: all public functions listed under “Backend progress module”; Tasks 2 and 3 consume them.

- [ ] **Step 1: Write the failing progress-model tests**

Create `backend/stocks/tests/test_integrity_scan_progress.py`:

```python
import json
from datetime import datetime, timedelta
from types import SimpleNamespace

from django.test import SimpleTestCase
from django.utils import timezone

from stocks.integrity_scan_progress import (
    STAGE_CROSS_TABLE,
    STAGE_DONE,
    STAGE_SCANNING,
    STAGE_UNKNOWN,
    eta_seconds,
    merge_run_summary,
    overall_progress,
    pass_rate,
    snapshot_from_run,
    stage_progress,
)


class ProgressMathTests(SimpleTestCase):
    def test_pass_rate_excludes_errors(self):
        self.assertEqual(pass_rate(100, 90, 10), 100.0)
        self.assertEqual(pass_rate(100, 90, 0), 90.0)

    def test_pass_rate_is_null_without_effective_checks(self):
        self.assertIsNone(pass_rate(10, 0, 10))
        self.assertIsNone(pass_rate(0, 0, 0))

    def test_scanning_progress_maps_into_overall_range(self):
        self.assertEqual(stage_progress(STAGE_SCANNING, 25, 100), 25.0)
        self.assertEqual(overall_progress(STAGE_SCANNING, 25, 100), 35.0)
        self.assertEqual(overall_progress(STAGE_CROSS_TABLE, 0, 100), 5.0)
        self.assertEqual(overall_progress(STAGE_DONE, 100, 100), 100.0)

    def test_eta_requires_samples_and_ten_seconds(self):
        now = timezone.make_aware(datetime(2026, 10, 29, 17, 0, 12))
        started = now - timedelta(seconds=12)
        self.assertEqual(
            eta_seconds(STAGE_SCANNING, 20, 100, started, now=now),
            48,
        )
        self.assertIsNone(
            eta_seconds(STAGE_SCANNING, 19, 100, started, now=now)
        )
        self.assertIsNone(
            eta_seconds(STAGE_SCANNING, 20, 100, now - timedelta(seconds=9), now=now)
        )
        self.assertIsNone(eta_seconds(STAGE_DONE, 100, 100, started, now=now))


class SummarySnapshotTests(SimpleTestCase):
    def test_merge_run_summary_preserves_existing_fields(self):
        merged = merge_run_summary(
            json.dumps({'calendar_available': True, 'existing': 'keep'}),
            {'final_stage': 'done'},
        )
        self.assertEqual(
            json.loads(merged),
            {'calendar_available': True, 'existing': 'keep', 'final_stage': 'done'},
        )

    def test_merge_run_summary_degrades_invalid_json(self):
        self.assertEqual(
            json.loads(merge_run_summary('not-json', {'final_stage': 'done'})),
            {'final_stage': 'done'},
        )

    def test_old_success_run_is_treated_as_complete(self):
        started = timezone.make_aware(datetime(2026, 10, 29, 17, 0, 0))
        run = SimpleNamespace(
            id=7,
            status='success',
            total=10,
            checked=10,
            passed=9,
            warning=1,
            failed=0,
            errors=0,
            started=started,
            finished=started + timedelta(seconds=90),
            summary='',
        )
        snapshot = snapshot_from_run(run, now=started + timedelta(seconds=90))
        self.assertEqual(snapshot['stage'], STAGE_DONE)
        self.assertEqual(snapshot['overall_progress'], 100.0)
        self.assertEqual(snapshot['elapsed_seconds'], 90)
        self.assertEqual(snapshot['display_status'], 'success')

    def test_old_stopped_run_uses_scanning_fallback(self):
        run = SimpleNamespace(
            id=8,
            status='stopped',
            total=10,
            checked=5,
            passed=4,
            warning=1,
            failed=0,
            errors=0,
            started=None,
            finished=None,
            summary='{}',
        )
        snapshot = snapshot_from_run(run)
        self.assertEqual(snapshot['stage'], STAGE_UNKNOWN)
        self.assertEqual(snapshot['overall_progress'], 55.0)
        self.assertEqual(snapshot['display_status'], 'stopped')

    def test_unfinished_database_run_without_worker_is_interrupted(self):
        run = SimpleNamespace(
            id=9,
            status='running',
            total=10,
            checked=3,
            passed=3,
            warning=0,
            failed=0,
            errors=0,
            started=None,
            finished=None,
            summary='{}',
        )
        snapshot = snapshot_from_run(run)
        self.assertEqual(snapshot['display_status'], 'interrupted')
        self.assertTrue(snapshot['stale'])
        self.assertIsNone(snapshot['eta_seconds'])
```

- [ ] **Step 2: Run the test to verify it fails**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test stocks.tests.test_integrity_scan_progress -v 2
```

Expected: FAIL with `ModuleNotFoundError: No module named 'stocks.integrity_scan_progress'`.

- [ ] **Step 3: Implement the progress model**

Create `backend/stocks/integrity_scan_progress.py`:

```python
"""数据巡检阶段、进度和 API 快照的纯函数模型。

本模块不访问数据库、不启动线程。任务层负责在阶段边界写入内存状态，
视图层负责把状态或 IntegrityRun 规范化为同一份前端快照。
"""

import json
import math
from datetime import datetime
from typing import Dict, Optional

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
    except (TypeError, ValueError, json.JSONDecodeError):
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
    except ValueError:
        return None


def _iso(value) -> Optional[str]:
    parsed = _as_datetime(value)
    return parsed.isoformat() if parsed else None


def _elapsed_seconds(started_at, ended_at=None, now=None) -> Optional[int]:
    started = _as_datetime(started_at)
    if not started:
        return None
    ended = _as_datetime(ended_at) or now or timezone.now()
    return max(0, int((ended - started).total_seconds()))


def _number(value) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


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
    current = now or timezone.now()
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
```

- [ ] **Step 4: Run the progress-model tests**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test stocks.tests.test_integrity_scan_progress -v 2
```

Expected: PASS, 8 tests.

- [ ] **Step 5: Commit**

```bash
cd /Users/nan/git/stockdata
git add backend/stocks/integrity_scan_progress.py backend/stocks/tests/test_integrity_scan_progress.py
git commit -m "feat: add integrity scan progress model"
```

Expected: commit contains only these two new files.

---

## Task 2: Runtime Stage Tracking and Summary Persistence

**Files:**
- Modify: `backend/stocks/tasks/IntegrityScanTask.py:46-66,481-648,649-705`
- Test: `backend/stocks/tests/test_integrity_scan.py`

**Interfaces:**
- Consumes: `merge_run_summary()` and stage constants from Task 1.
- Produces: `_transition_stage(stage, status=None, message=None, **updates)`, `_finish_scan_state(status, message)`, normalized live state fields, and persisted `stage_timings/final_stage/elapsed_seconds/failure_message`.

- [ ] **Step 1: Write failing runtime tests**

Add these imports near the top of `backend/stocks/tests/test_integrity_scan.py`:

```python
from datetime import timedelta
from django.utils import timezone
```

Add this class before `ScanApiTests`:

```python
class ScanProgressRuntimeTests(TestCase):
    """阶段顺序、摘要合并和并发计数。"""

    def tearDown(self):
        IntegrityScanTask._ctrl['state'].update({
            'running': False,
            'run_id': None,
            'thread': None,
            'status': 'success',
            'stage': 'done',
        })
        IntegrityScanTask._ctrl['thread'] = None
        IntegrityScanTask._ctrl['stop_event'].clear()

    def test_stage_order_and_summary_merge(self):
        run = IntegrityRun.objects.create(
            trigger='manual',
            status=IntegrityRun.STATUS_QUEUED,
            summary=json.dumps({'existing': 'keep'}),
        )
        observed = []

        def cross_table(conn, calendar, latest_open):
            observed.append(IntegrityScanTask._ctrl['state']['stage'])
            return None

        def check_one(conn, code, name, calendar, latest_open):
            observed.append(IntegrityScanTask._ctrl['state']['stage'])
            return None

        with patch.object(IntegrityScanTask, 'get_conn', lambda: object()), \
             patch.object(IntegrityScanTask, 'put_conn', lambda conn: None), \
             patch.object(IntegrityScanTask, '_load_calendar_dates', return_value={}), \
             patch.object(IntegrityScanTask, '_check_cross_table', side_effect=cross_table), \
             patch.object(IntegrityScanTask, '_check_one', side_effect=check_one):
            IntegrityScanTask.run_scan(run.id, ['600000'], {'600000': 'A'})

        run.refresh_from_db()
        summary = json.loads(run.summary)
        self.assertEqual(observed, ['cross_table', 'scanning'])
        self.assertEqual(summary['existing'], 'keep')
        self.assertEqual(summary['final_stage'], 'done')
        self.assertTrue(summary['dataset_checked'])
        self.assertIn('preparing', summary['stage_timings'])
        self.assertIn('cross_table', summary['stage_timings'])
        self.assertIn('scanning', summary['stage_timings'])
        self.assertIn('summarizing', summary['stage_timings'])

    def test_parallel_workers_do_not_lose_counts(self):
        run = IntegrityRun.objects.create(trigger='manual', status=IntegrityRun.STATUS_QUEUED)
        codes = [f'{index:06d}' for index in range(200)]

        with patch.object(IntegrityScanTask, 'get_conn', lambda: object()), \
             patch.object(IntegrityScanTask, 'put_conn', lambda conn: None), \
             patch.object(IntegrityScanTask, '_load_calendar_dates', return_value={}), \
             patch.object(IntegrityScanTask, '_check_cross_table', return_value=None), \
             patch.object(IntegrityScanTask, '_check_one', return_value=None):
            IntegrityScanTask.run_scan(run.id, codes, {})

        run.refresh_from_db()
        self.assertEqual(run.checked, 200)
        self.assertEqual(run.passed, 200)
        self.assertEqual(run.errors, 0)
```

Modify `ShutdownRaceTests.test_submit_after_shutdown_marks_run_failed` to assert:

```python
        summary = json.loads(run.summary)
        self.assertEqual(summary['final_stage'], 'scanning')
        self.assertEqual(run.status, IntegrityRun.STATUS_FAILED)
        self.assertTrue(summary['failure_message'])
```

- [ ] **Step 2: Run the focused tests to verify they fail**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan.ScanProgressRuntimeTests \
  stocks.tests.test_integrity_scan.ShutdownRaceTests -v 2
```

Expected: FAIL because `stage`, `stage_timings`, `final_stage` and `failure_message` are missing.

- [ ] **Step 3: Add imports and state fields**

At the top of `IntegrityScanTask.py`, import:

```python
from stocks.integrity_scan_progress import (
    STAGE_CROSS_TABLE,
    STAGE_DONE,
    STAGE_PREPARING,
    STAGE_SCANNING,
    STAGE_SUMMARIZING,
    merge_run_summary,
)
```

Extend `_ctrl['state']`:

```python
        'status': 'success',
        'stage': 'done',
        'stage_started_at': None,
        'stage_timings': {},
        'dataset_checked': False,
        'dataset_issue_count': 0,
```

- [ ] **Step 4: Add stage transition helpers**

Insert after `get_scan_ctrl()`:

```python
def _transition_stage(stage, status=None, message=None, **updates):
    """原子更新阶段，并关闭上一个阶段的计时。"""
    now = timezone.now()
    with _ctrl['lock']:
        state = _ctrl['state']
        previous = state.get('stage')
        timings = dict(state.get('stage_timings') or {})
        if previous and previous in timings and not timings[previous].get('ended_at'):
            timings[previous] = {
                **timings[previous],
                'ended_at': now.isoformat(),
            }
        timing = dict(timings.get(stage) or {})
        timing.setdefault('started_at', now.isoformat())
        timing['ended_at'] = None
        timings[stage] = timing
        state.update({
            'stage': stage,
            'stage_started_at': now.isoformat(),
            'stage_timings': timings,
        })
        if status:
            state['status'] = status
        if message:
            state['message'] = message
        state.update(updates)
    return now


def _finish_scan_state(status, message):
    """结束当前阶段并返回持久化摘要所需的快照。"""
    now = timezone.now()
    with _ctrl['lock']:
        state = _ctrl['state']
        stage = state.get('stage') or STAGE_PREPARING
        timings = dict(state.get('stage_timings') or {})
        if stage in timings and not timings[stage].get('ended_at'):
            timings[stage] = {
                **timings[stage],
                'ended_at': now.isoformat(),
            }
        state.update({
            'running': False,
            'stopping': False,
            'status': status,
            'message': message,
            'ended_at': now.isoformat(),
            'stage_timings': timings,
        })
        return {
            'stage': stage,
            'stage_timings': timings,
            'ended_at': now,
            'started_at': state.get('started_at'),
        }
```

- [ ] **Step 5: Replace `run_scan` body with staged execution**

Replace `run_scan()` with the following structure. Keep `_check_one`, `_check_cross_table`, `_persist_findings` and alert behavior unchanged.

```python
def run_scan(run_id: int, codes: List[str], name_map: Dict[str, str]) -> None:
    """执行一次巡检。在独立线程中运行。"""
    from stocks.models import IntegrityRun

    run = IntegrityRun.objects.get(pk=run_id)
    started_at = timezone.now()
    run.status = IntegrityRun.STATUS_RUNNING
    run.started = started_at
    run.total = len(codes)
    run.save(update_fields=['status', 'started', 'total'])

    with _ctrl['lock']:
        _ctrl['state'].update({
            'run_id': run_id,
            'running': True,
            'stopping': False,
            'status': IntegrityRun.STATUS_RUNNING,
            'stage': STAGE_PREPARING,
            'stage_started_at': started_at.isoformat(),
            'stage_timings': {
                STAGE_PREPARING: {
                    'started_at': started_at.isoformat(),
                    'ended_at': None,
                }
            },
            'dataset_checked': False,
            'dataset_issue_count': 0,
            'total': len(codes),
            'checked': 0,
            'passed': 0,
            'warning': 0,
            'failed': 0,
            'errors': 0,
            'message': '正在准备数据',
            'started_at': started_at,
            'ended_at': None,
        })

    calendar = None
    latest_open = None
    dataset_finding = None
    counters = {'checked': 0, 'passed': 0, 'warning': 0, 'failed': 0, 'errors': 0}
    completed = False
    failure_message = None
    pending_findings: List[dict] = []
    findings_lock = threading.Lock()
    FLUSH_BATCH = 200

    def worker(code: str) -> None:
        if _ctrl['stop_event'].is_set():
            return
        conn = None
        errored = False
        try:
            conn = get_conn()
            finding = _check_one(conn, code, name_map.get(code, ''), calendar, latest_open)
        except Exception as exc:
            logger.error("[巡检] 检查 %s 失败: %s", code, exc)
            finding = None
            errored = True
        finally:
            if conn:
                put_conn(conn)

        with _ctrl['lock']:
            counters['checked'] += 1
            if errored:
                counters['errors'] += 1
            elif finding is None:
                counters['passed'] += 1
            elif finding['severity'] == SEVERITY_FAILED:
                counters['failed'] += 1
            else:
                counters['warning'] += 1
            _ctrl['state'].update(counters)

        if finding is not None:
            with findings_lock:
                pending_findings.append(finding)

    def flush_pending() -> None:
        with findings_lock:
            batch = list(pending_findings)
            pending_findings.clear()
        if batch:
            try:
                _persist_findings(run_id, batch)
            except Exception as exc:
                logger.error("[巡检] 批量落库失败（%d 条）: %s", len(batch), exc)

    try:
        _transition_stage(
            STAGE_PREPARING,
            status=IntegrityRun.STATUS_RUNNING,
            message='正在准备数据',
        )
        calendar = _load_calendar_dates()
        latest_open = _latest_open_day(calendar, _projected_days() if calendar else None)
        if calendar is None:
            logger.warning("[巡检] 交易日历不可用，连续性检查将跳过（不据工作日推断）")

        _transition_stage(
            STAGE_CROSS_TABLE,
            status=IntegrityRun.STATUS_RUNNING,
            message='正在检查跨表一致性',
        )
        try:
            dconn = get_conn()
            try:
                dataset_finding = _check_cross_table(dconn, calendar, latest_open)
            finally:
                put_conn(dconn)
        except Exception as exc:
            logger.error("[巡检] 跨表一致性检查失败: %s", exc)

        dataset_issue_count = len(dataset_finding['issues']) if dataset_finding else 0
        if dataset_finding is not None:
            try:
                _persist_findings(run_id, [dataset_finding])
            except Exception as exc:
                logger.error("[巡检] 跨表 finding 落库失败: %s", exc)

        _transition_stage(
            STAGE_SCANNING,
            status=IntegrityRun.STATUS_RUNNING,
            message='正在扫描股票',
            dataset_checked=True,
            dataset_issue_count=dataset_issue_count,
        )

        max_workers = max(1, min(DEFAULT_SCAN_WORKERS, len(codes) or 1))
        interrupted = False
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            for code in codes:
                if _ctrl['stop_event'].is_set():
                    interrupted = True
                    break
                try:
                    executor.submit(worker, code)
                except RuntimeError as exc:
                    logger.warning("[巡检] 无法继续提交检查任务（进程关闭中）: %s", exc)
                    interrupted = True
                    break
                with findings_lock:
                    buffered = len(pending_findings)
                if buffered >= FLUSH_BATCH:
                    flush_pending()
        flush_pending()
        completed = not interrupted

        _transition_stage(
            STAGE_SUMMARIZING,
            status=IntegrityRun.STATUS_RUNNING,
            message='正在汇总巡检结果',
        )
    except Exception as exc:
        failure_message = f'巡检执行异常: {exc}'
        logger.exception("[巡检] 执行异常: %s", exc)
    finally:
        stopped = _ctrl['stop_event'].is_set()
        final_status_value = final_status(
            stopped=stopped,
            completed=completed and failure_message is None,
            total=run.total or 0,
            checked=counters['checked'],
            errors=counters['errors'],
        )

        if final_status_value == IntegrityRun.STATUS_SUCCESS:
            _transition_stage(
                STAGE_DONE,
                status=IntegrityRun.STATUS_SUCCESS,
                message='巡检完成',
            )
            finish_message = '巡检完成'
        elif final_status_value == IntegrityRun.STATUS_STOPPED:
            finish_message = '巡检已停止'
        else:
            finish_message = '巡检运行失败'

        finished = _finish_scan_state(final_status_value, finish_message)
        run.refresh_from_db()
        run.status = final_status_value
        run.finished = finished['ended_at']
        run.checked = counters['checked']
        run.passed = counters['passed']
        run.warning = counters['warning']
        run.failed = counters['failed']
        run.errors = counters['errors']
        elapsed = int((finished['ended_at'] - started_at).total_seconds())
        run.summary = merge_run_summary(run.summary, {
            'calendar_available': calendar is not None,
            'latest_open_day': latest_open.isoformat() if latest_open else None,
            'max_date_gap_days': MAX_DATE_GAP_DAYS,
            'stale_days_threshold': STALE_DAYS_THRESHOLD,
            'dataset_checked': True,
            'dataset_issue_count': (
                len(dataset_finding['issues']) if dataset_finding else 0
            ),
            'stage_timings': finished['stage_timings'],
            'final_stage': finished['stage'],
            'elapsed_seconds': elapsed,
            'failure_message': failure_message,
        })
        run.save(update_fields=[
            'status', 'finished', 'checked', 'passed', 'warning', 'failed',
            'errors', 'summary',
        ])

        with _ctrl['lock']:
            _ctrl['thread'] = None

        logger.info(
            "[巡检结束] run=%s status=%s stage=%s checked=%d passed=%d "
            "warning=%d failed=%d errors=%d",
            run_id, final_status_value, finished['stage'], counters['checked'],
            counters['passed'], counters['warning'], counters['failed'],
            counters['errors'],
        )
```

- [ ] **Step 6: Initialize queued stage in `start_scan()`**

Inside the first `_ctrl['lock']` block of `start_scan()`, after setting `running=True`, add:

```python
        now = timezone.now()
        _ctrl['state'].update({
            'status': IntegrityRun.STATUS_QUEUED,
            'stage': STAGE_PREPARING,
            'stage_started_at': now.isoformat(),
            'stage_timings': {
                STAGE_PREPARING: {
                    'started_at': now.isoformat(),
                    'ended_at': None,
                }
            },
            'dataset_checked': False,
            'dataset_issue_count': 0,
            'started_at': now,
            'ended_at': None,
        })
```

When thread creation succeeds, also set the queued run id and keep `running=True` until `run_scan()` takes over.

- [ ] **Step 7: Run focused and existing integrity tests**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test stocks.tests.test_integrity_scan -v 2
```

Expected: PASS. Existing persistence, cross-table, alert, shutdown and final-status tests remain green.

- [ ] **Step 8: Commit**

```bash
cd /Users/nan/git/stockdata
git add backend/stocks/tasks/IntegrityScanTask.py backend/stocks/tests/test_integrity_scan.py
git diff --cached --check
git diff --cached --stat
git commit -m "feat: track integrity scan stages"
```

Expected: only task runtime and its tests are committed.

---

## Task 3: API Snapshot and Interrupted Detection

**Files:**
- Modify: `backend/views/integrity_scan_views.py:35-49`
- Modify: `backend/stocks/tasks/IntegrityScanTask.py:708-744`
- Test: `backend/stocks/tests/test_integrity_scan.py`

**Interfaces:**
- Consumes: `snapshot_from_state()` and `snapshot_from_run()` from Task 1; live state from Task 2.
- Produces: the normalized API fields in the Public Interfaces section and `display_status='interrupted'` for abandoned unfinished runs.

- [ ] **Step 1: Write failing API tests**

In `ScanApiTests.test_runs_list`, add:

```python
        item = data['items'][0]
        self.assertEqual(item['display_status'], 'success')
        self.assertEqual(item['stage'], 'done')
        self.assertEqual(item['overall_progress'], 100.0)
        self.assertEqual(item['pass_rate'], 33.3)
        self.assertIsNotNone(item['elapsed_seconds'])
```

Add a new test class after `ScanApiTests`:

```python
class ScanStatusSnapshotTests(TestCase):
    def tearDown(self):
        IntegrityScanTask._ctrl['state'].update({
            'running': False,
            'run_id': None,
            'status': 'success',
            'stage': 'done',
        })
        IntegrityScanTask._ctrl['thread'] = None

    def test_abandoned_running_run_is_reported_interrupted(self):
        run = IntegrityRun.objects.create(
            trigger='manual',
            status=IntegrityRun.STATUS_RUNNING,
            total=100,
            checked=20,
            passed=20,
            started=timezone.now() - timedelta(seconds=30),
            summary=json.dumps({
                'final_stage': 'scanning',
                'stage_timings': {
                    'scanning': {
                        'started_at': (timezone.now() - timedelta(seconds=20)).isoformat(),
                        'ended_at': None,
                    }
                },
            }),
        )
        response = self.client.get('/api/stocks/integrity/scan/current')
        data = response.json()['data']
        self.assertEqual(data['run_id'], run.id)
        self.assertEqual(data['display_status'], 'interrupted')
        self.assertFalse(data['running'])
        self.assertIsNone(data['eta_seconds'])
        self.assertTrue(data['stale'])

    def test_active_in_memory_run_returns_live_snapshot(self):
        now = timezone.now()
        IntegrityScanTask._ctrl['state'].update({
            'run_id': 99,
            'running': True,
            'stopping': False,
            'status': IntegrityRun.STATUS_RUNNING,
            'stage': 'scanning',
            'stage_started_at': (now - timedelta(seconds=20)).isoformat(),
            'stage_timings': {},
            'total': 100,
            'checked': 20,
            'passed': 20,
            'warning': 0,
            'failed': 0,
            'errors': 0,
            'message': '正在扫描股票',
            'started_at': now - timedelta(seconds=30),
            'ended_at': None,
        })
        response = self.client.get('/api/stocks/integrity/scan/current')
        data = response.json()['data']
        self.assertTrue(data['running'])
        self.assertEqual(data['display_status'], 'running')
        self.assertGreater(data['eta_seconds'], 0)
```

- [ ] **Step 2: Run the API tests to verify they fail**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan.ScanApiTests \
  stocks.tests.test_integrity_scan.ScanStatusSnapshotTests -v 2
```

Expected: FAIL because `display_status`, `stage`, `overall_progress` and `stale` are absent.

- [ ] **Step 3: Serialize history summaries through the progress model**

In `backend/views/integrity_scan_views.py`, import:

```python
from stocks.integrity_scan_progress import snapshot_from_run
```

Replace `_run_summary()` with:

```python
def _run_summary(run: IntegrityRun) -> dict:
    snapshot = snapshot_from_run(run)
    return {
        **snapshot,
        'trigger': run.trigger,
        'finished_at': snapshot['ended_at'],
        'created_at': run.created_at.isoformat() if run.created_at else None,
    }
```

- [ ] **Step 4: Normalize live and historical status responses**

In `IntegrityScanTask.py`, import:

```python
from stocks.integrity_scan_progress import snapshot_from_run, snapshot_from_state
```

Replace `get_scan_status()` with:

```python
def get_scan_status(run_id: Optional[int] = None) -> dict:
    """查询巡检进度；无活动线程的未结束运行按 interrupted 展示。"""
    from stocks.models import IntegrityRun

    with _ctrl['lock']:
        running = bool(_ctrl['state'].get('running'))
        current_run_id = _ctrl['state'].get('run_id')
        state = dict(_ctrl['state'])

    if running and (run_id is None or run_id == current_run_id):
        return {'success': True, 'data': snapshot_from_state(state)}

    if run_id is None:
        abandoned = IntegrityRun.objects.filter(
            status__in=(IntegrityRun.STATUS_QUEUED, IntegrityRun.STATUS_RUNNING)
        ).order_by('-id').first()
        if abandoned:
            return {'success': True, 'data': snapshot_from_run(abandoned)}

    target_id = run_id or current_run_id
    if not target_id:
        return {
            'success': True,
            'data': {
                'run_id': None,
                'running': False,
                'status': 'success',
                'display_status': 'success',
                'message': '空闲',
                'stage': 'unknown',
                'stage_label': '阶段信息不可用',
                'overall_progress': None,
                'pass_rate': None,
                'eta_seconds': None,
            },
        }

    run = IntegrityRun.objects.filter(pk=target_id).first()
    if not run:
        return {'success': False, 'message': '未找到该次巡检'}
    return {'success': True, 'data': snapshot_from_run(run)}
```

- [ ] **Step 5: Run API and task tests**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan_progress \
  stocks.tests.test_integrity_scan -v 2
```

Expected: PASS. `test_scan_status_returns_idle_when_none` may need the test database to contain no unfinished run; test isolation already guarantees that.

- [ ] **Step 6: Commit**

```bash
cd /Users/nan/git/stockdata
git add backend/views/integrity_scan_views.py \
  backend/stocks/tasks/IntegrityScanTask.py \
  backend/stocks/tests/test_integrity_scan.py
git diff --cached --check
git commit -m "feat: expose integrity scan progress snapshots"
```

---

## Task 4: Frontend Display Helpers

**Files:**
- Create: `frontend/js/integrity-scan-ui.js`
- Create: `frontend/tests/integrity-scan-ui.test.js`

**Interfaces:**
- Consumes: API snapshots from Task 3.
- Produces: global/module `IntegrityScanUI`; Tasks 5-8 consume it.

- [ ] **Step 1: Write the failing Node tests**

Create `frontend/tests/integrity-scan-ui.test.js`:

```javascript
const test = require('node:test');
const assert = require('node:assert/strict');

const ui = require('../js/integrity-scan-ui.js');

test('formats duration and percentage consistently', () => {
  assert.equal(ui.formatDuration(42), '00:42');
  assert.equal(ui.formatDuration(196), '03:16');
  assert.equal(ui.formatDuration(3723), '01:02:03');
  assert.equal(ui.formatDuration(null), '—');
  assert.equal(ui.formatPercent(34.94), '34.9%');
  assert.equal(ui.formatPercent(null), '—');
});

test('labels active and completed run options', () => {
  assert.equal(
    ui.runOptionLabel({
      run_id: 20,
      display_status: 'running',
      overall_progress: 34.9,
      elapsed_seconds: 42,
    }),
    '#20 · 运行中 · 34.9% · 已运行 00:42',
  );
  assert.equal(
    ui.runOptionLabel({
      run_id: 18,
      display_status: 'success',
      overall_progress: 100,
      elapsed_seconds: 196,
    }),
    '#18 · 已完成 · 耗时 03:16',
  );
});

test('builds a four-stage timeline', () => {
  const timeline = ui.stageTimeline({
    stage: 'scanning',
    display_status: 'running',
  });
  assert.deepEqual(
    timeline.items.map(item => item.state),
    ['completed', 'completed', 'running', 'pending'],
  );
});

test('marks old runs without stage data as unavailable', () => {
  const timeline = ui.stageTimeline({
    stage: 'unknown',
    display_status: 'stopped',
  });
  assert.equal(timeline.unavailable, true);
  assert.deepEqual(timeline.items.map(item => item.state), [
    'pending', 'pending', 'pending', 'pending',
  ]);
});

test('maps the dataset finding to user-facing copy', () => {
  assert.deepEqual(
    ui.findingView({
      code: '__dataset__',
      name: '数据集一致性',
      status: 'partial',
      severity: 'warning',
      total_records: 0,
    }),
    {
      code: '跨表检查',
      name: '数据集一致性',
      status: '部分完整',
      severity: '警告',
      recordCount: '—',
    },
  );
});

test('protects a selected historical view from live snapshots', () => {
  assert.equal(ui.shouldRenderSummary(18, { run_id: 20 }), false);
  assert.equal(ui.shouldRenderSummary(20, { run_id: 20 }), true);
  assert.equal(ui.shouldRenderSummary(null, { run_id: 20 }), true);
});
```

- [ ] **Step 2: Run the tests to verify they fail**

Run:

```bash
cd /Users/nan/git/stockdata
node --test frontend/tests/integrity-scan-ui.test.js
```

Expected: FAIL with `Cannot find module '../js/integrity-scan-ui.js'`.

- [ ] **Step 3: Implement the frontend helper module**

Create `frontend/js/integrity-scan-ui.js`:

```javascript
(function(root, factory) {
  const api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  if (root) root.IntegrityScanUI = api;
})(typeof globalThis !== 'undefined' ? globalThis : this, function() {
  'use strict';

  const STAGES = [
    { id: 'preparing', label: '准备数据' },
    { id: 'cross_table', label: '跨表检查' },
    { id: 'scanning', label: '扫描股票' },
    { id: 'summarizing', label: '汇总结果' },
  ];

  const STATUS_META = {
    queued: { label: '排队中', tone: 'neutral', icon: 'ri-time-line' },
    running: { label: '运行中', tone: 'running', icon: 'ri-loader-4-line' },
    success: { label: '已完成', tone: 'success', icon: 'ri-checkbox-circle-fill' },
    stopped: { label: '已停止', tone: 'warning', icon: 'ri-pause-circle-fill' },
    failed: { label: '运行失败', tone: 'error', icon: 'ri-error-warning-fill' },
    interrupted: { label: '运行中断', tone: 'error', icon: 'ri-link-unlink' },
  };

  function statusMeta(snapshot) {
    const status = snapshot.display_status || snapshot.status || 'queued';
    return STATUS_META[status] || {
      label: status,
      tone: 'neutral',
      icon: 'ri-question-line',
    };
  }

  function formatDuration(seconds) {
    if (seconds === null || seconds === undefined || Number.isNaN(Number(seconds))) {
      return '—';
    }
    const total = Math.max(0, Math.floor(Number(seconds)));
    const hours = Math.floor(total / 3600);
    const minutes = Math.floor((total % 3600) / 60);
    const secs = total % 60;
    const two = value => String(value).padStart(2, '0');
    return hours > 0
      ? `${two(hours)}:${two(minutes)}:${two(secs)}`
      : `${two(minutes)}:${two(secs)}`;
  }

  function formatPercent(value) {
    if (value === null || value === undefined || Number.isNaN(Number(value))) {
      return '—';
    }
    return `${Number(value).toFixed(1)}%`;
  }

  function isActiveRun(snapshot) {
    return ['queued', 'running'].includes(snapshot?.display_status || snapshot?.status);
  }

  function runOptionLabel(run) {
    const meta = statusMeta(run);
    const duration = run.elapsed_seconds;
    if (meta.label === '已完成') {
      return `#${run.run_id} · ${meta.label} · 耗时 ${formatDuration(duration)}`;
    }
    const progress = run.overall_progress === null || run.overall_progress === undefined
      ? ''
      : ` · ${formatPercent(run.overall_progress)}`;
    const elapsed = duration === null || duration === undefined
      ? ''
      : ` · 已运行 ${formatDuration(duration)}`;
    return `#${run.run_id} · ${meta.label}${progress}${elapsed}`;
  }

  function stageTimeline(snapshot) {
    const stage = snapshot.stage || 'unknown';
    const status = snapshot.display_status || snapshot.status;
    if (stage === 'unknown') {
      return {
        unavailable: true,
        items: STAGES.map(item => ({ ...item, state: 'pending' })),
      };
    }
    const currentIndex = STAGES.findIndex(item => item.id === stage);
    return {
      unavailable: false,
      items: STAGES.map((item, index) => {
        let state = 'pending';
        if (status === 'success' && stage === 'done') {
          state = 'completed';
        } else if (currentIndex >= 0 && index < currentIndex) {
          state = 'completed';
        } else if (index === currentIndex) {
          state = status === 'running'
            ? 'running'
            : (status === 'queued' ? 'queued' : status);
        }
        return { ...item, state };
      }),
    };
  }

  function findingView(finding) {
    const statusLabels = {
      complete: '完整',
      partial: '部分完整',
      missing: '缺失',
    };
    const severityLabels = { warning: '警告', failed: '失败问题' };
    const isDataset = finding.code === '__dataset__';
    return {
      code: isDataset ? '跨表检查' : finding.code,
      name: isDataset ? '数据集一致性' : (finding.name || '—'),
      status: statusLabels[finding.status] || finding.status,
      severity: severityLabels[finding.severity] || finding.severity,
      recordCount: isDataset ? '—' : String(finding.total_records ?? '—'),
    };
  }

  function shouldRenderSummary(selectedRunId, snapshot) {
    if (selectedRunId === null || selectedRunId === undefined || selectedRunId === '') {
      return true;
    }
    return String(selectedRunId) === String(snapshot?.run_id);
  }

  return {
    STAGES,
    STATUS_META,
    statusMeta,
    formatDuration,
    formatPercent,
    runOptionLabel,
    stageTimeline,
    findingView,
    shouldRenderSummary,
    isActiveRun,
  };
});
```

- [ ] **Step 4: Run the helper tests and syntax check**

Run:

```bash
cd /Users/nan/git/stockdata
node --test frontend/tests/integrity-scan-ui.test.js
node --check frontend/js/integrity-scan-ui.js
```

Expected: PASS, 6 tests; syntax check exits 0.

- [ ] **Step 5: Commit**

```bash
cd /Users/nan/git/stockdata
git add frontend/js/integrity-scan-ui.js frontend/tests/integrity-scan-ui.test.js
git commit -m "feat: add integrity scan display helpers"
```

---

## Task 5: Scan Panel DOM Contract

**Files:**
- Create: `backend/stocks/tests/test_integrity_scan_ui.py`
- Modify: `frontend/index.html:943-1013,2762-2771`

**Interfaces:**
- Consumes: helper module from Task 4.
- Produces: stable DOM IDs consumed by Tasks 6-8.

- [ ] **Step 1: Write the failing DOM contract tests**

Create `backend/stocks/tests/test_integrity_scan_ui.py`:

```python
from pathlib import Path

from django.conf import settings
from django.test import SimpleTestCase


FRONTEND_DIR = Path(settings.BASE_DIR).parent / 'frontend'


class IntegrityScanUiContractTests(SimpleTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.html = (FRONTEND_DIR / 'index.html').read_text(encoding='utf-8')
        cls.js = (FRONTEND_DIR / 'js' / 'status-update.js').read_text(encoding='utf-8')
        cls.css = (FRONTEND_DIR / 'styles.css').read_text(encoding='utf-8')

    def test_panel_exposes_status_progress_stage_and_metric_nodes(self):
        expected_ids = (
            'scanStatusBadge',
            'scanStatusIcon',
            'scanStatusText',
            'scanCurrentRunLabel',
            'scanCurrentStage',
            'scanStageSummary',
            'scanElapsed',
            'scanEta',
            'scanProgressTrack',
            'scanProgressBar',
            'scanProgressValue',
            'scanStageTimeline',
            'scanStageUnavailable',
            'scanChecked',
            'scanTotal',
            'scanErrors',
            'scanPassed',
            'scanWarning',
            'scanFailed',
            'scanPassRate',
            'scanPassRateHint',
            'scanSyncNotice',
            'scanHistoryNotice',
            'scanCurrentLiveBadge',
            'scanReturnCurrentBtn',
        )
        for element_id in expected_ids:
            with self.subTest(element_id=element_id):
                self.assertIn(f'id="{element_id}"', self.html)

    def test_run_selector_and_severity_filter_have_stable_ids(self):
        self.assertIn('id="scanRunSelect"', self.html)
        self.assertIn('id="scanSeverityFilter"', self.html)
        self.assertIn('>全部</option>', self.html)
        self.assertIn('>警告</option>', self.html)
        self.assertIn('>失败问题</option>', self.html)

    def test_helper_module_loads_before_status_update(self):
        helper = "js/integrity-scan-ui.js"
        status = "js/status-update.js"
        self.assertIn(helper, self.html)
        self.assertIn(status, self.html)
        self.assertLess(self.html.index(helper), self.html.index(status))

    def test_progress_track_is_accessible(self):
        self.assertIn('id="scanProgressTrack"', self.html)
        self.assertIn('role="progressbar"', self.html)
        self.assertIn('aria-valuemin="0"', self.html)
        self.assertIn('aria-valuemax="100"', self.html)
```

- [ ] **Step 2: Run the test to verify it fails**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan_ui.IntegrityScanUiContractTests -v 2
```

Expected: FAIL on missing `scanStatusBadge` and helper script.

- [ ] **Step 3: Replace the scan overview markup**

Replace the card content from `<div class="card">` at line 945 through the end of the current scan progress block at line 981 with:

```html
          <div class="card integrity-scan-card">
            <div class="scan-header">
              <div class="scan-heading">
                <div class="scan-title-row">
                  <h3>数据巡检</h3>
                  <span class="scan-status is-neutral" id="scanStatusBadge">
                    <i class="ri-time-line" id="scanStatusIcon" aria-hidden="true"></i>
                    <span id="scanStatusText">尚未巡检</span>
                  </span>
                </div>
                <div class="scan-run-context">
                  <span id="scanCurrentRunLabel">尚未读取巡检记录</span>
                  <span class="scan-live-badge" id="scanCurrentLiveBadge" hidden></span>
                </div>
              </div>
              <div class="scan-actions">
                <select id="scanRunSelect" class="input" aria-label="选择巡检运行"></select>
                <button class="btn" id="scanStartBtn" type="button">立即巡检</button>
                <button class="btn outline danger" id="scanStopBtn" type="button" disabled>停止</button>
              </div>
            </div>

            <div class="scan-overview" aria-live="polite">
              <div class="scan-overview-head">
                <div>
                  <div class="scan-stage-title" id="scanCurrentStage">正在读取巡检状态</div>
                  <div class="scan-stage-summary" id="scanStageSummary">请稍候</div>
                </div>
                <div class="scan-timing">
                  <span>已耗时 <strong id="scanElapsed">—</strong></span>
                  <span>预计剩余 <strong id="scanEta">—</strong></span>
                </div>
              </div>

              <div class="scan-overall-progress">
                <div class="scan-progress-label">
                  <span>总进度</span>
                  <strong id="scanProgressValue">—</strong>
                </div>
                <div class="scan-progress-track" id="scanProgressTrack"
                     role="progressbar" aria-label="巡检总体进度"
                     aria-valuemin="0" aria-valuemax="100" aria-valuenow="0">
                  <div class="scan-progress-bar" id="scanProgressBar"></div>
                </div>
              </div>

              <div class="scan-sync-notice" id="scanSyncNotice" role="status" hidden></div>
              <div class="scan-history-notice" id="scanHistoryNotice" hidden>
                <span id="scanHistoryNoticeText">正在查看历史运行</span>
                <button class="btn-link" id="scanReturnCurrentBtn" type="button">返回当前巡检</button>
              </div>
            </div>

            <div class="scan-stage-section">
              <div class="scan-section-heading">
                <h4>运行阶段</h4>
                <span id="scanStageUnavailable" class="scan-muted" hidden>阶段信息不可用</span>
              </div>
              <ol class="scan-stage-timeline" id="scanStageTimeline"></ol>
            </div>

            <div class="scan-metric-groups">
              <section class="scan-metric-group">
                <div class="scan-group-title">扫描进度</div>
                <div class="scan-metric-grid scan-metric-grid-progress">
                  <div class="scan-metric"><strong id="scanChecked">—</strong><span>已检查</span></div>
                  <div class="scan-metric"><strong id="scanTotal">—</strong><span>股票总数</span></div>
                  <div class="scan-metric is-warning"><strong id="scanErrors">—</strong><span>检查异常</span></div>
                </div>
              </section>
              <section class="scan-metric-group">
                <div class="scan-group-title">问题结果</div>
                <div class="scan-metric-grid scan-metric-grid-results">
                  <div class="scan-metric is-success"><strong id="scanPassed">—</strong><span>通过</span></div>
                  <div class="scan-metric"><strong id="scanWarning">—</strong><span>警告</span></div>
                  <div class="scan-metric is-danger"><strong id="scanFailed">—</strong><span>失败问题</span></div>
                  <div class="scan-metric">
                    <strong id="scanPassRate">—</strong>
                    <span>通过率</span>
                    <small id="scanPassRateHint"></small>
                  </div>
                </div>
              </section>
            </div>
```

Keep `scanStartBtn` and `scanStopBtn` as the only buttons with those IDs.

- [ ] **Step 4: Update the findings header**

Keep the findings container/table. Replace the findings header action block so the run selector is removed and severity filter is added:

```html
              <div class="scan-header scan-findings-header">
                <h4>问题明细</h4>
                <div class="scan-actions">
                  <label class="scan-filter-label" for="scanSeverityFilter">严重度</label>
                  <select id="scanSeverityFilter" class="input">
                    <option value="">全部</option>
                    <option value="warning">警告</option>
                    <option value="failed">失败问题</option>
                  </select>
                  <button class="btn outline" id="scanExportBtn" type="button" disabled>导出 CSV</button>
                  <button class="btn outline" id="scanRepairBtn" type="button" disabled
                          title="为问题股票生成补数任务（走既有下载链路，不直接改库）">生成补数任务</button>
                </div>
              </div>
```

- [ ] **Step 5: Load the helper before the existing status module**

In the script list inside `frontend/index.html`, insert:

```javascript
        'js/integrity-scan-ui.js',
```

immediately before `'js/status-update.js'`.

- [ ] **Step 6: Run the DOM contract test**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan_ui.IntegrityScanUiContractTests -v 2
```

Expected: PASS, 4 tests.

- [ ] **Step 7: Commit only scan-related HTML hunks**

`frontend/index.html` already contains unrelated dataset-info changes. Do not run `git add frontend/index.html`.

```bash
cd /Users/nan/git/stockdata
git add backend/stocks/tests/test_integrity_scan_ui.py
git add -p frontend/index.html
# Select only the scan panel replacement and integrity-scan-ui.js script insertion.
git diff --cached -- frontend/index.html
git diff --cached --check
git commit -m "feat: add integrity scan progress panel markup"
```

Expected: cached HTML diff does not contain `dataset-info.js`, data-info-key, or 申万说明文案 changes.

---

## Task 6: Single Snapshot Renderer

**Files:**
- Modify: `frontend/js/status-update.js:811-1071`
- Test: `backend/stocks/tests/test_integrity_scan_ui.py`

**Interfaces:**
- Consumes: DOM from Task 5 and `IntegrityScanUI` from Task 4.
- Produces: `renderScanState(snapshot)`, accessible progress updates, localized status, stage timeline, split metrics, and ETA rendering.

- [ ] **Step 1: Add failing renderer contract tests**

Append to `IntegrityScanUiContractTests`:

```python
    def test_renderer_has_one_snapshot_entry_point(self):
        self.assertIn('function renderScanState(snapshot)', self.js)
        self.assertIn('scanProgressTrack.setAttribute(\'aria-valuenow\'', self.js)
        self.assertIn('scanStatusIcon.className', self.js)
        self.assertIn('scanStageTimeline.innerHTML', self.js)
        self.assertIn('IntegrityScanUI.stageTimeline(snapshot)', self.js)
        self.assertNotIn('function setStats(data)', self.js)

    def test_renderer_uses_backend_pass_rate_and_eta(self):
        self.assertIn('IntegrityScanUI.formatPercent(snapshot.pass_rate)', self.js)
        self.assertIn('IntegrityScanUI.formatDuration(snapshot.elapsed_seconds)', self.js)
        self.assertIn('IntegrityScanUI.formatDuration(snapshot.eta_seconds)', self.js)
```

- [ ] **Step 2: Run the test to verify it fails**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan_ui.IntegrityScanUiContractTests.test_renderer_has_one_snapshot_entry_point \
  stocks.tests.test_integrity_scan_ui.IntegrityScanUiContractTests.test_renderer_uses_backend_pass_rate_and_eta -v 2
```

Expected: FAIL because `renderScanState` is absent.

- [ ] **Step 3: Replace the element bindings**

At the start of `initIntegrityScan`, replace the old bindings (`msgEl` through `progressText`) with:

```javascript
  const stopBtn = document.getElementById('scanStopBtn');
  const runSelect = document.getElementById('scanRunSelect');
  const statusBadge = document.getElementById('scanStatusBadge');
  const statusIcon = document.getElementById('scanStatusIcon');
  const statusText = document.getElementById('scanStatusText');
  const currentRunLabel = document.getElementById('scanCurrentRunLabel');
  const currentStage = document.getElementById('scanCurrentStage');
  const stageSummary = document.getElementById('scanStageSummary');
  const elapsedEl = document.getElementById('scanElapsed');
  const etaEl = document.getElementById('scanEta');
  const progressTrack = document.getElementById('scanProgressTrack');
  const progressBar = document.getElementById('scanProgressBar');
  const progressValue = document.getElementById('scanProgressValue');
  const stageTimeline = document.getElementById('scanStageTimeline');
  const stageUnavailable = document.getElementById('scanStageUnavailable');
  const checkedEl = document.getElementById('scanChecked');
  const totalEl = document.getElementById('scanTotal');
  const errorsEl = document.getElementById('scanErrors');
  const passedEl = document.getElementById('scanPassed');
  const warningEl = document.getElementById('scanWarning');
  const failedEl = document.getElementById('scanFailed');
  const passRateEl = document.getElementById('scanPassRate');
  const passRateHint = document.getElementById('scanPassRateHint');
  const syncNotice = document.getElementById('scanSyncNotice');
  const historyNotice = document.getElementById('scanHistoryNotice');
  const historyNoticeText = document.getElementById('scanHistoryNoticeText');
  const currentLiveBadge = document.getElementById('scanCurrentLiveBadge');
  const returnCurrentBtn = document.getElementById('scanReturnCurrentBtn');
  const severityFilter = document.getElementById('scanSeverityFilter');
  const exportBtn = document.getElementById('scanExportBtn');
  const repairBtn = document.getElementById('scanRepairBtn');
  const findingsEmpty = document.getElementById('scanFindingsEmpty');
  const findingsContainer = document.getElementById('scanFindingsContainer');
  const findingsTable = document.getElementById('scanFindingsTable');
  const findingsMore = document.getElementById('scanFindingsMore');
  const findingsMoreBtn = document.getElementById('scanMoreBtn');
```

Keep the pagination variables and add:

```javascript
  let selectedRunId = null;
  let currentSnapshot = null;
  let displayedSnapshot = null;
  let historyItems = [];
```

- [ ] **Step 4: Add `renderScanState` and stage helpers**

Insert before `loadRunDetail()`:

```javascript
  const STAGE_STATE_TEXT = {
    completed: '已完成',
    running: '进行中',
    queued: '排队中',
    stopped: '已停止',
    failed: '失败',
    interrupted: '中断',
    pending: '等待中',
  };

  const STAGE_STATE_ICON = {
    completed: 'ri-checkbox-circle-fill',
    running: 'ri-loader-4-line',
    queued: 'ri-time-line',
    stopped: 'ri-pause-circle-fill',
    failed: 'ri-error-warning-fill',
    interrupted: 'ri-link-unlink',
    pending: 'ri-circle-line',
  };

  function setSyncNotice(message) {
    syncNotice.hidden = !message;
    syncNotice.textContent = message || '';
  }

  function renderStageTimeline(snapshot) {
    const timeline = IntegrityScanUI.stageTimeline(snapshot);
    stageUnavailable.hidden = !timeline.unavailable;
    stageTimeline.innerHTML = timeline.items.map((item, index) => `
      <li class="scan-stage is-${escapeHtml(item.state)}">
        <span class="scan-stage-index">${index + 1}</span>
        <span class="scan-stage-copy">
          <strong>${escapeHtml(item.label)}</strong>
          <small>${escapeHtml(STAGE_STATE_TEXT[item.state] || item.state)}</small>
        </span>
        <i class="${escapeHtml(STAGE_STATE_ICON[item.state] || 'ri-circle-line')}"
           aria-hidden="true"></i>
      </li>
    `).join('');
  }

  function renderScanState(snapshot) {
    if (!snapshot) return;
    displayedSnapshot = snapshot;
    const meta = IntegrityScanUI.statusMeta(snapshot);
    const percent = snapshot.overall_progress;
    const stageProgress = snapshot.stage_progress;
    const running = IntegrityScanUI.isActiveRun(snapshot);

    statusBadge.className = `scan-status is-${meta.tone}`;
    statusIcon.className = `${meta.icon}${meta.tone === 'running' ? ' scan-spin' : ''}`;
    statusText.textContent = meta.label;
    currentRunLabel.textContent = snapshot.run_id
      ? `#${snapshot.run_id} · ${meta.label}`
      : '尚无巡检运行';
    currentStage.textContent = snapshot.running
      ? `正在${snapshot.stage_label || '执行巡检'}`
      : (snapshot.stage_label || meta.label);
    const checked = Number(snapshot.checked || 0);
    const total = Number(snapshot.total || 0);
    stageSummary.textContent = snapshot.stage === 'scanning'
      ? `${checked.toLocaleString()} / ${total.toLocaleString()} 只已扫描`
      : (snapshot.message || '');

    elapsedEl.textContent = IntegrityScanUI.formatDuration(snapshot.elapsed_seconds);
    etaEl.textContent = snapshot.eta_seconds === null || snapshot.eta_seconds === undefined
      ? (running && snapshot.stage === 'scanning' ? '计算中' : '—')
      : IntegrityScanUI.formatDuration(snapshot.eta_seconds);

    progressBar.style.width = `${Number(percent || 0)}%`;
    progressTrack.setAttribute('aria-valuenow', String(Number(percent || 0)));
    progressValue.textContent = IntegrityScanUI.formatPercent(percent);

    checkedEl.textContent = checked.toLocaleString();
    totalEl.textContent = total.toLocaleString();
    errorsEl.textContent = Number(snapshot.errors || 0).toLocaleString();
    passedEl.textContent = Number(snapshot.passed || 0).toLocaleString();
    warningEl.textContent = Number(snapshot.warning || 0).toLocaleString();
    failedEl.textContent = Number(snapshot.failed || 0).toLocaleString();
    passRateEl.textContent = IntegrityScanUI.formatPercent(snapshot.pass_rate);
    passRateHint.textContent = snapshot.pass_rate === null
      ? '暂无可计入通过率的检查'
      : '';

    renderStageTimeline(snapshot);

    startBtn.disabled = !!currentSnapshot && IntegrityScanUI.isActiveRun(currentSnapshot);
    stopBtn.disabled = !currentSnapshot || !currentSnapshot.running || currentSnapshot.stopping;
    stopBtn.textContent = currentSnapshot?.stopping ? '正在停止' : '停止';
  }
```

- [ ] **Step 5: Route existing status and detail responses through the renderer**

In `loadRunDetail()`, replace `setStats(data.run);` with:

```javascript
        selectedRunId = runId;
        if (IntegrityScanUI.shouldRenderSummary(selectedRunId, data.run)) {
          renderScanState(data.run);
        }
```

In `pollStatus()`, after `const s = data.data;`, replace all old stat/progress/message assignments with:

```javascript
      currentSnapshot = s;
      if (IntegrityScanUI.shouldRenderSummary(selectedRunId, s)) {
        renderScanState(s);
      }
```

Keep the request/error wrapper, but in `catch` call:

```javascript
      setSyncNotice('状态同步失败，正在重试');
```

On a successful poll call `setSyncNotice('')`.

In `startPolling()`, remove the forced `progressEl` / width reset; the renderer controls the progress display.

- [ ] **Step 6: Run renderer contract tests and JS syntax check**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan_ui -v 2
cd /Users/nan/git/stockdata
node --check frontend/js/status-update.js
```

Expected: PASS; no `progressEl` or `setStats` references remain.

- [ ] **Step 7: Commit only the scan renderer hunks**

```bash
cd /Users/nan/git/stockdata
git add backend/stocks/tests/test_integrity_scan_ui.py
git add -p frontend/js/status-update.js
# Select only initIntegrityScan renderer/status hunks.
git diff --cached -- frontend/js/status-update.js
git diff --cached --check
git commit -m "feat: render integrity scan from one snapshot"
```

Expected: unrelated incremental-status `no_data` changes remain unstaged.

---

## Task 7: History Selection, Refresh Recovery and Network Resilience

**Files:**
- Modify: `frontend/js/status-update.js:811-1071`
- Modify: `frontend/tests/integrity-scan-ui.test.js`
- Test: `backend/stocks/tests/test_integrity_scan_ui.py`

**Interfaces:**
- Consumes: `renderScanState()` from Task 6 and `runOptionLabel/shouldRenderSummary/isActiveRun` from Task 4.
- Produces: `selectRun(runId)`, `bootstrapScanPanel()`, protected historical view, live-current badge, return-current action, and polling recovery.

- [ ] **Step 1: Add failing selection/network tests**

Append to the Node test file:

```javascript
test('detects active queued and running snapshots', () => {
  assert.equal(ui.isActiveRun({ display_status: 'running' }), true);
  assert.equal(ui.isActiveRun({ display_status: 'queued' }), true);
  assert.equal(ui.isActiveRun({ display_status: 'interrupted' }), false);
  assert.equal(ui.isActiveRun({ display_status: 'success' }), false);
});
```

Append to `IntegrityScanUiContractTests`:

```python
    def test_history_selection_is_protected_from_live_polling(self):
        for token in (
            'function selectRun(runId)',
            'function bootstrapScanPanel()',
            'IntegrityScanUI.shouldRenderSummary(selectedRunId, s)',
            'IntegrityScanUI.runOptionLabel(item)',
            'scanCurrentLiveBadge',
            'scanReturnCurrentBtn',
            'scanSyncNotice',
            'setSyncNotice(\'状态同步失败，正在重试\')',
        ):
            with self.subTest(token=token):
                self.assertIn(token, self.js)

    def test_initial_load_uses_status_and_runs_together(self):
        self.assertIn('Promise.all(', self.js)
        self.assertIn('/api/stocks/integrity/scan/current', self.js)
        self.assertIn('/api/stocks/integrity/runs?limit=30', self.js)
        self.assertIn('bootstrapScanPanel();', self.js)
```

- [ ] **Step 2: Run the tests to verify they fail**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan_ui -v 2
cd /Users/nan/git/stockdata
node --test frontend/tests/integrity-scan-ui.test.js
```

Expected: FAIL on missing selection functions/tokens.

- [ ] **Step 3: Implement run options and selected-run state**

Replace `loadRuns()` and the `runSelect.change` handler with:

```javascript
  function renderRunOptions() {
    const active = currentSnapshot && IntegrityScanUI.isActiveRun(currentSnapshot)
      ? currentSnapshot
      : null;
    const items = [...historyItems];
    if (active && !items.some(item => String(item.run_id) === String(active.run_id))) {
      items.unshift(active);
    }
    runSelect.innerHTML = items.length
      ? items.map(item => `
          <option value="${escapeHtml(item.run_id)}">${escapeHtml(IntegrityScanUI.runOptionLabel(item))}</option>
        `).join('')
      : '<option value="">暂无历史</option>';
    if (selectedRunId && items.some(item => String(item.run_id) === String(selectedRunId))) {
      runSelect.value = String(selectedRunId);
    }
  }

  async function loadRuns() {
    try {
      const res = await fetch(`${API_BASE}/api/stocks/integrity/runs?limit=30`);
      const data = await res.json();
      if (!data.success) throw new Error(data.message || '历史列表加载失败');
      historyItems = data.items || [];
      renderRunOptions();
      return historyItems;
    } catch (error) {
      console.error('加载巡检历史失败:', error);
      return [];
    }
  }

  async function selectRun(runId) {
    selectedRunId = runId === null || runId === '' ? null : Number(runId);
    renderRunOptions();
    await loadRunDetail(selectedRunId, 1, severityFilter.value);
    updateLiveContext();
  }

  runSelect.addEventListener('change', () => {
    if (runSelect.value) selectRun(Number(runSelect.value));
  });
```

- [ ] **Step 4: Implement live-context rendering without touching historical metrics**

Add:

```javascript
  function updateLiveContext() {
    const active = currentSnapshot && IntegrityScanUI.isActiveRun(currentSnapshot);
    const viewingCurrent = currentSnapshot && selectedRunId !== null
      && String(selectedRunId) === String(currentSnapshot.run_id);
    const viewingHistory = selectedRunId !== null && !viewingCurrent;

    currentLiveBadge.hidden = !active;
    if (active) {
      const meta = IntegrityScanUI.statusMeta(currentSnapshot);
      currentLiveBadge.textContent = `#${currentSnapshot.run_id} ${meta.label}`;
    }

    historyNotice.hidden = !viewingHistory;
    if (viewingHistory) {
      historyNoticeText.textContent = `正在查看历史 #${selectedRunId}`;
    }

    returnCurrentBtn.hidden = !active || viewingCurrent;
    startBtn.disabled = !!active;
    stopBtn.disabled = !active || currentSnapshot.stopping;
    stopBtn.textContent = currentSnapshot?.stopping ? '正在停止' : '停止';
  }
```

When `loadRunDetail()` succeeds and the selected run is current, prefer the live snapshot if available:

```javascript
        const snapshot = (
          currentSnapshot
          && String(currentSnapshot.run_id) === String(runId)
          && IntegrityScanUI.isActiveRun(currentSnapshot)
        ) ? currentSnapshot : data.run;
        renderScanState(snapshot);
```

- [ ] **Step 5: Implement initial bootstrap and refresh recovery**

Replace the current `init` function with:

```javascript
  async function fetchCurrentSnapshot() {
    const res = await fetch(`${API_BASE}/api/stocks/integrity/scan/current`);
    const data = await res.json();
    if (!data.success) throw new Error(data.message || '状态读取失败');
    return data.data;
  }

  async function bootstrapScanPanel() {
    try {
      const [snapshot, runs] = await Promise.all([
        fetchCurrentSnapshot(),
        loadRuns(),
      ]);
      currentSnapshot = snapshot;
      setSyncNotice('');
      renderRunOptions();

      const active = IntegrityScanUI.isActiveRun(snapshot);
      const preferred = active
        ? snapshot.run_id
        : (runs[0]?.run_id || snapshot.run_id || null);
      if (preferred) {
        await selectRun(preferred);
      } else {
        renderScanState({
          run_id: null,
          status: 'success',
          display_status: 'success',
          running: false,
          stage: 'unknown',
          stage_label: '阶段信息不可用',
          message: '尚未巡检',
          checked: 0,
          total: 0,
          passed: 0,
          warning: 0,
          failed: 0,
          errors: 0,
          pass_rate: null,
          overall_progress: null,
          elapsed_seconds: null,
          eta_seconds: null,
        });
      }
      if (active) startPolling();
    } catch (error) {
      console.error('初始化巡检状态失败:', error);
      setSyncNotice('状态同步失败，正在重试');
      startPolling();
    }
  }

  returnCurrentBtn.addEventListener('click', () => {
    if (currentSnapshot?.run_id) selectRun(currentSnapshot.run_id);
  });
```

At the bottom of `initIntegrityScan`, replace `loadRuns(); pollStatus();` with:

```javascript
    bootstrapScanPanel();
```

- [ ] **Step 6: Make polling preserve historical selections**

Replace `pollStatus()` with:

```javascript
  async function pollStatus() {
    if (!PageLifecycle.isActive('status')) return;
    try {
      const snapshot = await fetchCurrentSnapshot();
      const wasActive = currentSnapshot && IntegrityScanUI.isActiveRun(currentSnapshot);
      currentSnapshot = snapshot;
      setSyncNotice('');
      renderRunOptions();

      if (IntegrityScanUI.shouldRenderSummary(selectedRunId, snapshot)) {
        renderScanState(snapshot);
      } else {
        updateLiveContext();
      }

      if (IntegrityScanUI.isActiveRun(snapshot)) {
        if (!pollTimer) startPolling();
      } else {
        stopPolling();
        if (wasActive) {
          await loadRuns();
          if (selectedRunId !== null) {
            await loadRunDetail(selectedRunId, 1, severityFilter.value);
          }
        }
      }
    } catch (error) {
      console.error('巡检状态查询失败:', error);
      setSyncNotice('状态同步失败，正在重试');
      if (!pollTimer) startPolling();
    }
  }
```

Keep `startPolling()` as:

```javascript
  function startPolling() {
    if (pollTimer) return;
    pollStatus();
    pollTimer = setInterval(pollStatus, 1500);
  }
```

- [ ] **Step 7: Update start/stop handlers**

After a successful start:

```javascript
        currentSnapshot = {
          ...(currentSnapshot || {}),
          run_id: data.run_id,
          running: true,
          display_status: 'running',
          status: 'running',
          stage: 'preparing',
          stage_label: '准备数据',
        };
        selectedRunId = data.run_id;
        await loadRuns();
        await selectRun(data.run_id);
        startPolling();
```

On stop click success, set a local stopping state without pretending the run ended:

```javascript
      currentSnapshot = { ...(currentSnapshot || {}), stopping: true };
      updateLiveContext();
```

If the stop request throws, call `toast('停止巡检失败: ' + error.message)` and restore `stopping` from the last successful poll.

- [ ] **Step 8: Run UI contract, Node tests and syntax checks**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan_ui -v 2
cd /Users/nan/git/stockdata
node --test frontend/tests/integrity-scan-ui.test.js
node --check frontend/js/status-update.js
```

Expected: all PASS.

- [ ] **Step 9: Commit**

```bash
cd /Users/nan/git/stockdata
git add frontend/tests/integrity-scan-ui.test.js \
  backend/stocks/tests/test_integrity_scan_ui.py
git add -p frontend/js/status-update.js
git diff --cached --check
git commit -m "feat: preserve integrity scan history during polling"
```

---

## Task 8: Findings Filter, Dataset Labels and Expandable Text

**Files:**
- Modify: `frontend/js/status-update.js:856-920`
- Modify: `backend/stocks/tests/test_integrity_scan_ui.py`
- Modify: `frontend/tests/integrity-scan-ui.test.js`

**Interfaces:**
- Consumes: `IntegrityScanUI.findingView()` and `selectedRunId` from Tasks 4 and 7.
- Produces: severity-aware pagination, three distinct empty/error states, `__dataset__` labels, and two-line expand/collapse issue text.

- [ ] **Step 1: Add failing findings tests**

Append to the Node test file:

```javascript
test('keeps ordinary finding labels and record counts', () => {
  assert.deepEqual(
    ui.findingView({
      code: '600000',
      name: '浦发银行',
      status: 'partial',
      severity: 'failed',
      total_records: 12,
    }),
    {
      code: '600000',
      name: '浦发银行',
      status: '部分完整',
      severity: '失败问题',
      recordCount: '12',
    },
  );
});
```

Append to `IntegrityScanUiContractTests`:

```python
    def test_findings_support_filter_dataset_and_expand(self):
        for token in (
            "severityFilter.addEventListener('change'",
            'IntegrityScanUI.findingView(finding)',
            'data-scan-issue-toggle',
            '本次巡检没有发现问题',
            '该次运行尚未产生巡检结果',
            '加载问题明细失败，请重试',
            'severity=${encodeURIComponent(severity)}',
        ):
            with self.subTest(token=token):
                self.assertIn(token, self.js)
```

- [ ] **Step 2: Run the tests to verify they fail**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan_ui -v 2
cd /Users/nan/git/stockdata
node --test frontend/tests/integrity-scan-ui.test.js
```

Expected: FAIL on filter/expand/empty-state tokens.

- [ ] **Step 3: Render mapped finding labels and clamped issue text**

Replace `renderFindings()` with:

```javascript
  function setFindingsEmpty(message, visible) {
    findingsEmpty.textContent = message;
    findingsEmpty.style.display = visible ? 'block' : 'none';
    if (visible) findingsContainer.style.display = 'none';
  }

  function renderFindings(items, append = false) {
    if (!items || items.length === 0) {
      if (append) return;
      findingsTable.innerHTML = '';
      const run = displayedSnapshot;
      const message = severityFilter.value
        ? '当前筛选下没有问题记录'
        : (run && !run.checked
          ? '该次运行尚未产生巡检结果'
          : '本次巡检没有发现问题');
      setFindingsEmpty(message, true);
      return;
    }
    findingsEmpty.style.display = 'none';
    findingsContainer.style.display = 'block';
    const html = items.map(finding => {
      const view = IntegrityScanUI.findingView(finding);
      const issueText = (finding.issues || [])
        .map(issue => issue.message || '')
        .filter(Boolean)
        .join('；') || '—';
      const canExpand = issueText.length > 60;
      const severityClass = finding.severity === 'failed'
        ? 'scan-sev-failed'
        : 'scan-sev-warning';
      return `<tr>
        <td>${escapeHtml(view.code)}</td>
        <td>${escapeHtml(view.name)}</td>
        <td>${escapeHtml(view.status)}</td>
        <td><span class="scan-sev ${severityClass}">${escapeHtml(view.severity)}</span></td>
        <td>${escapeHtml(view.recordCount)}</td>
        <td>
          <div class="scan-issue">
            <div class="scan-issue-text${canExpand ? ' is-clamped' : ''}">${escapeHtml(issueText)}</div>
            ${canExpand ? '<button class="btn-link scan-issue-toggle" type="button" data-scan-issue-toggle>展开</button>' : ''}
          </div>
        </td>
      </tr>`;
    }).join('');
    if (append) findingsTable.insertAdjacentHTML('beforeend', html);
    else findingsTable.innerHTML = html;
  }
```

- [ ] **Step 4: Include severity in detail requests and preserve page state**

Replace `loadRunDetail()` with:

```javascript
  async function loadRunDetail(runId, page = 1, severity = '') {
    selectedRunId = runId;
    exportBtn.disabled = !runId;
    if (repairBtn) repairBtn.disabled = !runId;
    if (!runId) return;
    const query = new URLSearchParams({
      page_size: '100',
      page: String(page),
    });
    if (severity) query.set('severity', severity);
    try {
      const res = await fetch(
        `${API_BASE}/api/stocks/integrity/runs/${runId}?${query.toString()}`,
      );
      const data = await res.json();
      if (!data.success) throw new Error(data.message || '加载问题明细失败');
      findingsPage = data.page || page;
      findingsTotal = data.total || 0;
      findingsShown = (page > 1 ? findingsShown : 0) + (data.items || []).length;
      const snapshot = (
        currentSnapshot
        && String(currentSnapshot.run_id) === String(runId)
        && IntegrityScanUI.isActiveRun(currentSnapshot)
      ) ? currentSnapshot : data.run;
      renderScanState(snapshot);
      renderFindings(data.items, page > 1);
      updateFindingsMore();
      updateLiveContext();
    } catch (error) {
      console.error('加载巡检明细失败:', error);
      findingsTable.innerHTML = '';
      setFindingsEmpty('加载问题明细失败，请重试', true);
      if (findingsMoreBtn) findingsMoreBtn.disabled = false;
    }
  }
```

The contract test expects the literal substring `severity=${encodeURIComponent(severity)}`. If `URLSearchParams` is used, add an equivalent explicit URL builder instead:

```javascript
    const url = `${API_BASE}/api/stocks/integrity/runs/${runId}`
      + `?page_size=100&page=${page}`
      + (severity ? `&severity=${encodeURIComponent(severity)}` : '');
```

Use that `url` in `fetch(url)` and keep the rest of the function above.

- [ ] **Step 5: Add filter and expand event handlers**

Add near the findings pagination handler:

```javascript
  severityFilter.addEventListener('change', () => {
    if (selectedRunId !== null) {
      loadRunDetail(selectedRunId, 1, severityFilter.value);
    }
  });

  findingsTable.addEventListener('click', event => {
    const button = event.target.closest('[data-scan-issue-toggle]');
    if (!button) return;
    const text = button.parentElement.querySelector('.scan-issue-text');
    const collapsed = text.classList.toggle('is-clamped');
    button.textContent = collapsed ? '展开' : '收起';
  });
```

When loading more:

```javascript
      loadRunDetail(selectedRunId, findingsPage + 1, severityFilter.value);
```

- [ ] **Step 6: Run findings tests**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan_ui -v 2
cd /Users/nan/git/stockdata
node --test frontend/tests/integrity-scan-ui.test.js
node --check frontend/js/status-update.js
```

Expected: PASS.

- [ ] **Step 7: Commit**

```bash
cd /Users/nan/git/stockdata
git add frontend/tests/integrity-scan-ui.test.js \
  backend/stocks/tests/test_integrity_scan_ui.py
git add -p frontend/js/status-update.js
git diff --cached --check
git commit -m "feat: improve integrity finding details"
```

---

## Task 9: Panel Styling, Themes and Responsive Layout

**Files:**
- Modify: `frontend/styles.css:2070-2115`
- Test: `backend/stocks/tests/test_integrity_scan_ui.py`

**Interfaces:**
- Consumes: DOM classes from Tasks 5-8.
- Produces: readable desktop/narrow layouts, theme-safe status colors, wrapped timeline, clamped issue text, and visual subordination for lower tabs.

- [ ] **Step 1: Add failing CSS contract tests**

Append to `IntegrityScanUiContractTests`:

```python
    def test_scan_panel_has_responsive_theme_safe_styles(self):
        for selector in (
            '.integrity-scan-card',
            '.scan-status.is-running',
            '.scan-status.is-success',
            '.scan-status.is-error',
            '.scan-progress-track',
            '.scan-stage-timeline',
            '.scan-stage.is-completed',
            '.scan-stage.is-running',
            '.scan-metric-groups',
            '.scan-issue-text.is-clamped',
            '.scan-findings-header',
        ):
            with self.subTest(selector=selector):
                self.assertIn(selector, self.css)

        self.assertIn('@media (max-width: 720px)', self.css)
        self.assertIn('grid-template-columns: 1fr', self.css)
        self.assertIn('-webkit-line-clamp: 2', self.css)
        self.assertIn('overflow-wrap: anywhere', self.css)
```

- [ ] **Step 2: Run the CSS contract test to verify it fails**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan_ui.IntegrityScanUiContractTests.test_scan_panel_has_responsive_theme_safe_styles -v 2
```

Expected: FAIL on `.integrity-scan-card`.

- [ ] **Step 3: Replace the current scan-panel style block**

Keep existing `.scan-header`, `.scan-actions`, `.scan-actions .input`, `.scan-sev`, `.scan-sev-warning`, `.scan-sev-failed`; extend them and add the following after them:

```css
.integrity-scan-card {
  --scan-accent: var(--primary);
  container-type: inline-size;
}
.scan-heading { min-width: 0; }
.scan-title-row {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
}
.scan-title-row h3 { margin: 0; }
.scan-run-context {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin-top: 6px;
  color: var(--muted);
  font-size: 12px;
}
.scan-status {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 3px 9px;
  border: 1px solid var(--border);
  border-radius: 999px;
  font-size: 12px;
  font-weight: 600;
}
.scan-status.is-neutral { color: var(--muted); background: var(--inset); }
.scan-status.is-running { color: var(--primary); background: var(--primary-light); border-color: var(--primary); }
.scan-status.is-success { color: var(--success-fg); background: var(--success-bg); border-color: var(--success-fg); }
.scan-status.is-warning { color: var(--warn-fg); background: var(--warn-bg); border-color: var(--warn-fg); }
.scan-status.is-error { color: var(--danger-fg); background: var(--danger-bg); border-color: var(--danger-fg); }
.scan-live-badge {
  padding: 2px 7px;
  border-radius: 999px;
  color: var(--primary);
  background: var(--primary-light);
  font-size: 11px;
  font-weight: 600;
}
.scan-overview {
  margin-top: 14px;
  padding: 14px;
  border: 1px solid var(--border);
  border-radius: 10px;
  background: var(--panel-2);
}
.scan-overview-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 16px;
}
.scan-stage-title { color: var(--text); font-size: 17px; font-weight: 650; }
.scan-stage-summary { margin-top: 4px; color: var(--muted); font-size: 13px; }
.scan-timing {
  display: flex;
  gap: 14px;
  flex-wrap: wrap;
  color: var(--muted);
  font-size: 12px;
}
.scan-timing strong {
  color: var(--text);
  font-variant-numeric: tabular-nums;
}
.scan-overall-progress { margin-top: 14px; }
.scan-progress-label {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 6px;
  color: var(--muted);
  font-size: 12px;
}
.scan-progress-label strong {
  color: var(--text);
  font-size: 18px;
  font-variant-numeric: tabular-nums;
}
.scan-progress-track {
  height: 9px;
  overflow: hidden;
  border-radius: 999px;
  background: var(--inset);
}
.scan-progress-bar {
  width: 0;
  height: 100%;
  border-radius: inherit;
  background: var(--scan-accent);
  transition: width .25s ease;
}
.scan-sync-notice,
.scan-history-notice {
  margin-top: 12px;
  padding: 8px 10px;
  border-radius: 8px;
  font-size: 12px;
}
.scan-sync-notice {
  color: var(--danger-fg);
  background: var(--danger-bg);
}
.scan-history-notice {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  color: var(--muted);
  background: var(--inset);
}
.scan-stage-section { margin-top: 16px; }
.scan-section-heading {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
}
.scan-section-heading h4 { margin: 0; font-size: 14px; }
.scan-muted { color: var(--muted); font-size: 12px; }
.scan-stage-timeline {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 8px;
  margin: 10px 0 0;
  padding: 0;
  list-style: none;
}
.scan-stage {
  position: relative;
  display: flex;
  align-items: center;
  gap: 8px;
  min-width: 0;
  padding: 10px;
  border: 1px solid var(--border);
  border-radius: 9px;
  background: var(--surface);
  color: var(--muted);
}
.scan-stage-index {
  display: grid;
  place-items: center;
  flex: none;
  width: 22px;
  height: 22px;
  border-radius: 999px;
  background: var(--inset);
  font-size: 11px;
  font-weight: 700;
}
.scan-stage-copy { display: flex; flex: 1; min-width: 0; flex-direction: column; }
.scan-stage-copy strong { color: inherit; font-size: 12px; }
.scan-stage-copy small { margin-top: 2px; font-size: 11px; }
.scan-stage.is-completed { color: var(--success-fg); border-color: var(--success-fg); }
.scan-stage.is-running { color: var(--primary); border-color: var(--primary); background: var(--primary-light); }
.scan-stage.is-queued { color: var(--muted); }
.scan-stage.is-stopped { color: var(--warn-fg); border-color: var(--warn-fg); background: var(--warn-bg); }
.scan-stage.is-failed,
.scan-stage.is-interrupted { color: var(--danger-fg); border-color: var(--danger-fg); background: var(--danger-bg); }
.scan-metric-groups {
  display: grid;
  grid-template-columns: minmax(0, 0.9fr) minmax(0, 1.1fr);
  gap: 12px;
  margin-top: 16px;
}
.scan-metric-group {
  padding: 12px;
  border: 1px solid var(--border);
  border-radius: 10px;
}
.scan-group-title {
  margin-bottom: 9px;
  color: var(--muted);
  font-size: 12px;
  font-weight: 600;
}
.scan-metric-grid {
  display: grid;
  gap: 8px;
}
.scan-metric-grid-progress { grid-template-columns: repeat(3, minmax(0, 1fr)); }
.scan-metric-grid-results { grid-template-columns: repeat(4, minmax(0, 1fr)); }
.scan-metric {
  min-width: 0;
  padding: 9px;
  border-radius: 8px;
  background: var(--inset);
}
.scan-metric strong {
  display: block;
  color: var(--text);
  font-size: 18px;
  font-variant-numeric: tabular-nums;
}
.scan-metric span,
.scan-metric small { display: block; margin-top: 3px; color: var(--muted); font-size: 11px; }
.scan-metric.is-success strong { color: var(--success-fg); }
.scan-metric.is-warning strong { color: var(--warn-fg); }
.scan-metric.is-danger strong { color: var(--danger-fg); }
.scan-findings-header { margin-top: 18px; }
.scan-filter-label { color: var(--muted); font-size: 12px; }
.scan-issue { min-width: 0; }
.scan-issue-text { white-space: pre-wrap; overflow-wrap: anywhere; }
.scan-issue-text.is-clamped {
  display: -webkit-box;
  overflow: hidden;
  -webkit-box-orient: vertical;
  -webkit-line-clamp: 2;
}
.scan-issue-toggle { margin-top: 3px; padding: 0; font-size: 12px; }
.scan-spin { animation: scan-spin 1.1s linear infinite; }
@keyframes scan-spin { to { transform: rotate(360deg); } }
@media (prefers-reduced-motion: reduce) {
  .scan-spin { animation: none; }
  .scan-progress-bar { transition: none; }
}
```

Add narrow-screen rules:

```css
@media (max-width: 720px) {
  .scan-overview-head,
  .scan-actions,
  .scan-timing {
    align-items: stretch;
    flex-direction: column;
  }
  .scan-actions { width: 100%; }
  .scan-actions .input,
  .scan-actions .btn { width: 100%; }
  .scan-stage-timeline { grid-template-columns: 1fr; }
  .scan-metric-groups { grid-template-columns: 1fr; }
  .scan-metric-grid-progress,
  .scan-metric-grid-results { grid-template-columns: repeat(2, minmax(0, 1fr)); }
}
@container (max-width: 460px) {
  .scan-metric-grid-results { grid-template-columns: repeat(2, minmax(0, 1fr)); }
}
```

- [ ] **Step 4: Add only minor subordination to the lower tool tabs**

Immediately after the scan styles, add:

```css
#status > .card + .card {
  margin-top: 16px;
}
#status > .card + .card .tabs {
  margin: -2px 0 12px;
  padding-bottom: 10px;
  border-bottom: 1px solid var(--border);
}
#status > .card + .card .tab-content > .status:first-child {
  margin-bottom: 10px;
}
```

Do not restructure the format/outlier tabs or change their handlers.

- [ ] **Step 5: Run CSS contract and syntax checks**

Run:

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan_ui -v 2
cd /Users/nan/git/stockdata
node --check frontend/js/integrity-scan-ui.js
node --check frontend/js/status-update.js
```

Expected: PASS.

- [ ] **Step 6: Commit only scan CSS hunks**

```bash
cd /Users/nan/git/stockdata
git add backend/stocks/tests/test_integrity_scan_ui.py
git add -p frontend/styles.css
git diff --cached -- frontend/styles.css
git diff --cached --check
git commit -m "style: polish integrity scan progress panel"
```

Expected: dataset-info popup styles remain unstaged.

---

## Task 10: Full Verification and Acceptance

**Files:**
- Verify only; no planned source changes.

**Interfaces:**
- Consumes: all tasks.
- Produces: test evidence and manual acceptance evidence.

- [ ] **Step 1: Run all focused backend tests**

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_integrity_scan_progress \
  stocks.tests.test_integrity_scan \
  stocks.tests.test_integrity_scan_ui -v 2
```

Expected: all tests PASS with 0 failures.

- [ ] **Step 2: Run frontend tests and syntax checks**

```bash
cd /Users/nan/git/stockdata
node --test frontend/tests/integrity-scan-ui.test.js
node --check frontend/js/integrity-scan-ui.js
node --check frontend/js/status-update.js
```

Expected: all Node tests PASS; both syntax checks exit 0.

- [ ] **Step 3: Verify no unrelated staged changes**

```bash
cd /Users/nan/git/stockdata
git diff --cached --name-only
git status --short
```

Expected: no staged files after commits; working tree still contains the user’s pre-existing dataset/manifest/incremental-status changes.

- [ ] **Step 4: Start the local app and exercise the UI**

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py runserver 127.0.0.1:8000
```

Open `http://127.0.0.1:8000` and verify:

1. 页面首次加载只出现一份一致的巡检状态，不出现“完成 + running”冲突。
2. 点击“立即巡检”后，依次可看到准备数据、跨表检查、扫描股票、汇总结果。
3. 总体进度从 0 到 100，扫描阶段随 `checked/total` 增长；样本不足时 ETA 显示“计算中”。
4. 完成、停止或失败后四阶段状态和最终耗时仍保留。
5. 刷新页面后，运行中的巡检恢复为实时面板。
6. 选择历史运行后，后台轮询只更新当前运行徽标、停止按钮和“返回当前巡检”，不覆盖历史统计。
7. 网络断开时保留最后有效快照，并显示“状态同步失败，正在重试”。
8. 问题明细的“全部/警告/失败问题”筛选有效；长文本可展开/收起。
9. `__dataset__` 显示为“跨表检查 / 数据集一致性”，记录数为 `—`。
10. 浅色、深色主题均能分辨状态；720px 以下无横向溢出。

- [ ] **Step 5: Final regression for adjacent frontend contracts**

```bash
cd /Users/nan/git/stockdata/backend
STOCKDATA_DISABLE_SCHEDULER=1 venv/bin/python manage.py test \
  stocks.tests.test_update_queue_ui -v 2
```

Expected: PASS; unrelated queue UI contracts remain intact.

- [ ] **Step 6: Review final diff**

```bash
cd /Users/nan/git/stockdata
git log --oneline -10
git diff -- backend/stocks/integrity_scan_progress.py \
  backend/stocks/tasks/IntegrityScanTask.py \
  backend/views/integrity_scan_views.py \
  backend/stocks/tests/test_integrity_scan_progress.py \
  backend/stocks/tests/test_integrity_scan.py \
  backend/stocks/tests/test_integrity_scan_ui.py \
  frontend/js/integrity-scan-ui.js \
  frontend/tests/integrity-scan-ui.test.js
```

Expected: feature commits are present; any remaining unstaged diff is only pre-existing user work or intentional follow-up.

---

## Self-Review

### Spec coverage

- 四阶段与顺序：Task 1 defines stages; Task 2 updates every boundary; Task 6 renders the timeline.
- 总体进度区间：Task 1 unit tests; Task 6 progress bar and percentage.
- 状态文案和 `interrupted`：Task 1 display status; Task 3 API detection; Task 6 localized badge.
- 扫描计数、检查异常、问题结果分开：Task 5 DOM groups; Task 6 renders split metrics.
- `pass_rate` 排除 `errors`：Task 1 formula and tests; Task 3 API; Task 6 display.
- ETA 阈值与结束后清空：Task 1 tests; Task 2 state timestamps; Task 3 snapshot; Task 6 display.
- 阶段耗时与最终阶段持久化：Task 2 summary merge and tests.
- 旧运行降级：Task 1 tests; Task 3 API serialization.
- 历史列表字段：Task 3 `_run_summary`; Task 7 run labels.
- 页面刷新恢复：Task 7 bootstrap current endpoint.
- 历史视图不被轮询覆盖：Task 4 `shouldRenderSummary`; Task 7 guarded polling.
- 网络异常保留快照：Task 6 renderer state; Task 7 sync notice and retry.
- 运行结束保留四阶段结果：Task 2 final stage; Task 6 timeline; Task 7 final reload.
- 运行选择器移到头部：Task 5 markup.
- `__dataset__` 专用文案和记录数：Task 4 mapping and Node tests; Task 8 rendering.
- 严重度筛选：Task 5 select; Task 8 request and empty states.
- 长问题两行展开：Task 8 markup/events; Task 9 CSS clamp.
- 下方 Tab 仅做视觉从属：Task 9 limited spacing selectors.
- 桌面/窄屏/主题：Task 9 responsive and theme-variable CSS.
- 不改变巡检规则、告警和补数：Task 2 preserves existing checks and handlers; Tasks 8-9 only presentation.
- 不新增 DB 字段/迁移：Task 2 uses `summary` JSON only.

### Placeholder scan

- No `TBD`, `TODO`, “implement later”, “similar to Task N”, or unspecified error-handling steps.
- Every test step contains executable test code or exact token assertions.
- Every implementation step names exact files and provides concrete code or exact replacements.
- Shared dirty files have explicit hunk-staging commands and verification commands.

### Type and naming consistency

- Backend stage constants match frontend stage IDs.
- Backend snapshot field names match frontend reads: `display_status`, `overall_progress`, `stage_progress`, `elapsed_seconds`, `eta_seconds`, `pass_rate`, `dataset_checked`, `dataset_issue_count`.
- Frontend entry point is consistently `renderScanState(snapshot)`.
- Selection state is consistently `selectedRunId`; live state is `currentSnapshot`.
- Helper export is consistently `IntegrityScanUI`.
- API history continues to use `finished_at` while snapshot uses `ended_at`; Task 3 intentionally exposes both.
