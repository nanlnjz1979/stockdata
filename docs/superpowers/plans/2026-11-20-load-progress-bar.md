# 数据装载进度条 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在「数据装载（CSV → ClickHouse）」区域展示真实阶段进度和 ClickHouse 导入中的动态状态。

**Architecture:** 前端通过一个纯函数把装载 job 映射为 determinate/indeterminate 进度状态；后端在现有装载 job 的内存快照中用文件级回调推进单调百分比，不新增 API 契约或数据库字段。现有状态文案、指标和队列面板保持不变。

**Tech Stack:** Django 5 / Python 3、原生 JavaScript、Node.js `node:test`、HTML/CSS。

## Global Constraints

- 百分比必须夹在 0–100，同一 job 只增不减。
- ClickHouse HTTP 导入期间不得伪造行级百分比，使用流动高光表示运行中。
- 保留 `queueLoadStatus`、`queueLoadMetrics`、`queueLoadQueuePanel` 的现有行为。
- 不引入新的跨模块契约、数据库字段或实时推送通道。
- 当前工作区有用户未提交的改动；只编辑与本计划相关的文件，不恢复或覆盖其他改动，不提交实现代码。

---

## File Structure

- `frontend/js/load-progress-ui.js`：装载进度纯函数、阶段映射和可访问文本。
- `frontend/tests/load-progress-ui.test.js`：进度纯函数单元测试。
- `backend/views/restore_backup.py`：阶段百分比映射、文件级回调、单调推进和失败保留进度。
- `backend/stocks/csv_archive_clickhouse.py`：在打包和导入开始处发出明确进度事件。
- `backend/stocks/tests/test_load_queue.py`：后端百分比模型和 job 序列化测试。
- `frontend/index.html`：进度条 DOM 和 ARIA 属性。
- `frontend/js/status-update.js`：轮询结果到进度条 DOM 的同步。
- `frontend/styles.css`：主题化进度条和 reduced-motion 处理。
- `backend/stocks/tests/test_update_queue_ui.py`：页面结构与渲染器接线测试。

### Task 1: 前端进度状态纯函数

**Files:**
- Modify: `frontend/js/load-progress-ui.js`
- Test: `frontend/tests/load-progress-ui.test.js`

**Interfaces:**
- Consumes: 现有 load job 字段 `status`、`stage`、`percent`。
- Produces: `progressState(job?) -> {visible, status, stage, label, mode, percent, valueText}`。

- [ ] **Step 1: 写失败测试**

在 `frontend/tests/load-progress-ui.test.js` 追加：

```javascript
test('maps a running load into an accessible determinate progress state', () => {
  assert.deepEqual(
    ui.progressState({
      status: 'running',
      stage: 'merging',
      percent: 37,
    }),
    {
      visible: true,
      status: 'running',
      stage: 'merging',
      label: '合并 CSV',
      mode: 'determinate',
      percent: 37,
      valueText: '合并 CSV，37%',
    },
  );
});

test('uses an indeterminate visual only while importing ClickHouse', () => {
  const state = ui.progressState({
    status: 'running',
    stage: 'importing',
    percent: 70,
  });

  assert.equal(state.mode, 'indeterminate');
  assert.equal(state.percent, 70);
  assert.equal(state.valueText, '导入 ClickHouse，70%');
});

test('clamps progress and gives terminal states stable values', () => {
  assert.equal(ui.progressState({ status: 'running', percent: 140 }).percent, 100);
  assert.equal(ui.progressState({ status: 'running', percent: -8 }).percent, 0);
  assert.equal(ui.progressState({ status: 'completed' }).percent, 100);
  assert.equal(ui.progressState({ status: 'queued' }).percent, 0);
  assert.equal(
    ui.progressState({ status: 'failed', stage: 'importing', percent: 73 }).percent,
    73,
  );
  assert.equal(ui.progressState(null).visible, false);
});
```

- [ ] **Step 2: 运行测试确认失败**

Run: `node --test frontend/tests/load-progress-ui.test.js`

Expected: FAIL，`ui.progressState is not a function`。

- [ ] **Step 3: 实现纯函数**

在 `frontend/js/load-progress-ui.js` 中加入：

```javascript
  function clampPercent(value) {
    const number = Number(value);
    if (!Number.isFinite(number)) return 0;
    return Math.min(100, Math.max(0, Math.round(number)));
  }

  function progressState(job) {
    if (!job || !job.status) {
      return {
        visible: false,
        status: 'idle',
        stage: '',
        label: '',
        mode: 'determinate',
        percent: 0,
        valueText: '',
      };
    }

    const status = String(job.status);
    const stage = String(job.stage || (status === 'completed' ? 'completed' : ''));
    const label = status === 'completed' ? '装载完成' : stageLabel(stage);
    const percent = status === 'completed'
      ? 100
      : (status === 'queued' ? 0 : clampPercent(job.percent));
    const mode = status === 'running' && stage === 'importing'
      ? 'indeterminate'
      : 'determinate';

    return {
      visible: true,
      status,
      stage,
      label,
      mode,
      percent,
      valueText: `${label}，${percent}%`,
    };
  }
```

并把 `clampPercent`、`progressState` 加入模块导出。

- [ ] **Step 4: 运行测试确认通过**

Run: `node --test frontend/tests/load-progress-ui.test.js`

Expected: 全部 PASS。

### Task 2: 后端阶段百分比与真实文件进度

**Files:**
- Modify: `backend/views/restore_backup.py`
- Modify: `backend/stocks/csv_archive_clickhouse.py:162-286`
- Test: `backend/stocks/tests/test_load_queue.py`

**Interfaces:**
- Consumes: `snapshot_pending_directory(progress_callback=...)`、`prepare_archive_dataset(progress_callback=...)`、`commit_merged_files(progress_callback=...)` 的现有 `progress_callback(event=..., item_index=..., item_total=..., current_file=...)`。
- Produces: `_load_progress_step(event, item_index, item_total, previous_percent) -> (stage, percent, completed, total)`，供装载 job 快照使用。

- [ ] **Step 1: 写失败测试**

在 `backend/stocks/tests/test_load_queue.py` 的 `LoadPipelineEndToEndTests` 前新增：

```python
class LoadProgressStepTests(SimpleTestCase):
    def test_maps_file_events_to_stage_ranges(self):
        self.assertEqual(
            restore_backup._load_progress_step('snapshot_file', 1, 2, 5)[:2],
            ('merging', 10),
        )
        self.assertEqual(
            restore_backup._load_progress_step('merge_file', 1, 2, 10)[:2],
            ('merging', 35),
        )
        self.assertEqual(
            restore_backup._load_progress_step('pack_file', 1, 2, 55)[:2],
            ('packing', 63),
        )
        self.assertEqual(
            restore_backup._load_progress_step('load_batch', 1, 2, 70)[:2],
            ('importing', 80),
        )
        self.assertEqual(
            restore_backup._load_progress_step('commit_file', 1, 2, 92)[:2],
            ('committing_files', 96),
        )

    def test_progress_never_decreases_and_unknown_total_is_safe(self):
        self.assertEqual(
            restore_backup._load_progress_step('merge_file', 0, 0, 47)[1],
            47,
        )
        self.assertEqual(
            restore_backup._load_progress_step('commit_file', 1, 10, 98)[1],
            98,
        )

    def test_failed_job_without_percent_does_not_serialize_as_complete(self):
        payload = restore_backup._serialize_load_job({
            'job_id': 'job-failed',
            'status': 'failed',
            'table_name': 'stock_daily',
        })
        self.assertEqual(payload['percent'], 0)
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cd backend && python manage.py test stocks.tests.test_load_queue.LoadProgressStepTests -v 2`

Expected: FAIL，`_load_progress_step` 不存在或失败 job 百分比为 100。

- [ ] **Step 3: 实现阶段映射**

在 `backend/views/restore_backup.py` 的 `_run_daily_load_pipeline` 前加入：

```python
LOAD_PROGRESS_RANGES = {
    'snapshot_file': ('merging', 5, 15),
    'merge_file': ('merging', 15, 55),
    'pack_start': ('packing', 55, 55),
    'pack_file': ('packing', 55, 70),
    'delta_start': ('importing', 70, 70),
    'load_batch': ('importing', 70, 90),
    'import_start': ('importing', 70, 70),
    'import_done': ('importing', 92, 92),
    'commit_file': ('committing_files', 92, 99),
    'completed': ('completed', 100, 100),
}


def _load_progress_step(event, item_index=0, item_total=0, previous_percent=0):
    stage, start, end = LOAD_PROGRESS_RANGES.get(
        event, ('', 0, 0),
    )
    total = max(0, int(item_total or 0))
    done = max(0, int(item_index or 0))
    if total > 0 and end > start:
        percent = start + round((end - start) * min(done, total) / total)
    else:
        percent = end if event in {
            'pack_start', 'delta_start', 'import_start', 'import_done', 'completed',
        } else start
    percent = min(100, max(int(previous_percent or 0), max(0, percent)))
    return stage, percent, done, total
```

把 `_serialize_load_job` 的默认值改为：

```python
'percent': job.get(
    'percent',
    100 if job.get('status') == 'completed' else 0,
),
```

- [ ] **Step 4: 接入文件级回调**

在 `_run_daily_load_pipeline` 中增加派生字段和回调：

```python
        state = {'stage': '', 'percent': int(_merge_jobs.get(job_id, {}).get('percent') or 0)}

        def _archive_progress_callback(event, **data):
            stage, percent, completed, total = _load_progress_step(
                event,
                data.get('item_index'),
                data.get('item_total'),
                state['percent'],
            )
            if not stage:
                return
            state['stage'] = stage
            state['percent'] = percent
            current_file = str(data.get('current_file') or '')
            current_code = os.path.splitext(current_file)[0] if current_file.endswith('.csv') else ''
            fields = {
                'stage': stage,
                'percent': percent,
                'current_code': current_code,
            }
            if total > 0:
                fields.update(total=total, completed=completed)
            if _merge_jobs.get(job_id, {}).get('stage') != stage:
                _stage(stage, **fields)
            elif _merge_jobs.get(job_id, {}).get('percent') != percent:
                _update(**fields)
```

接入点：

```python
        _stage('merging', percent=5, archive_dir=job_dir)
        ...
        pending_snapshot = snapshot_pending_directory(
            append_full_path,
            pending_snapshot_dir,
            progress_callback=_archive_progress_callback,
        )
        ...
        prepared = prepare_archive_dataset(
            ...,
            progress_callback=_archive_progress_callback,
        )
```

legacy 打包前设置 55%，打包后和显式导入成功后设置 92%，提交文件传入回调，全部成功后设置 100%：

```python
            _stage('packing', percent=55)
            merged_csv_path, packed_files, packed_rows, _ = _merge_stock_csvs_to_all(
                merged_dir, table_name=table_name
            )
            _stage('importing', percent=70)
        ...
            loaded = _load_merged_archive(
                DATASET_REGISTRY[archive_dataset_id], manifest, job_dir, table_name,
                mode=mode, progress_callback=_archive_progress_callback,
            )
        ...
        _stage('importing', percent=92)
        _stage('committing_files', percent=92)
        commit_result = commit_merged_files(
            archive_dataset_id,
            manifest,
            job_dir,
            main_full_path,
            progress_callback=_archive_progress_callback,
        )
```

失败分支不再写 `percent=100`，保留最后百分比。

- [ ] **Step 5: 让导入器发出开始事件**

在 `backend/stocks/csv_archive_clickhouse.py` 修改 `pack_merged_files`：

```python
    if progress_callback:
        progress_callback(
            event='pack_start', dataset_id=spec.dataset_id, item_index=0, item_total=len(filenames),
        )
```

在 `load_delta_dataset` 写完增量 CSV 后、调用 `importer` 前发出 `delta_start` 和 `import_start`；在 `load_shadow_dataset` 的 `pack_merged_files` 后、调用 `importer` 前发出 `import_start`；两者在 importer 返回成功后发出 `import_done`。把 `_load_merged_archive` 增加 `progress_callback=None` 参数并传给两个 loader。

- [ ] **Step 6: 运行后端测试**

Run: `cd backend && python manage.py test stocks.tests.test_load_queue.LoadProgressStepTests stocks.tests.test_load_queue.LoadPipelineEndToEndTests -v 2`

Expected: PASS。

### Task 3: 进度条结构与渲染

**Files:**
- Modify: `frontend/index.html:1634-1639`
- Modify: `frontend/js/status-update.js:1488-1510, 1980-2110`
- Modify: `frontend/styles.css:3427-3475`
- Test: `backend/stocks/tests/test_update_queue_ui.py`

**Interfaces:**
- Consumes: Task 1 的 `progressState(job)`；Task 2 的 `job.stage` 和单调 `job.percent`。
- Produces: `#queueLoadProgress`、`#queueLoadProgressLabel`、`#queueLoadProgressValue`、`#queueLoadProgressTrack`、`#queueLoadProgressBar`、`#queueLoadProgressActive`。

- [ ] **Step 1: 写失败结构测试**

在 `backend/stocks/tests/test_update_queue_ui.py` 的 `QueueUpdateConsoleTests` 增加：

```python
    def test_load_progress_exposes_accessible_track_and_renderer(self):
        for element_id in (
            'queueLoadProgress',
            'queueLoadProgressLabel',
            'queueLoadProgressValue',
            'queueLoadProgressTrack',
            'queueLoadProgressBar',
            'queueLoadProgressActive',
        ):
            with self.subTest(element_id=element_id):
                self.assertIn(f'id="{element_id}"', self.html)

        self.assertIn('aria-label="数据装载进度"', self.html)
        self.assertIn("queueLoadProgressTrackEl.setAttribute('aria-valuenow'", self.js)
        self.assertIn('queueLoadProgressBarEl.style.width', self.js)
        self.assertIn("queueLoadProgressEl.dataset.mode", self.js)
        self.assertIn('.load-progress-active', self.css)
        self.assertIn('@keyframes load-progress-flow', self.css)
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cd backend && python manage.py test stocks.tests.test_update_queue_ui.QueueUpdateConsoleTests.test_load_progress_exposes_accessible_track_and_renderer -v 2`

Expected: FAIL，缺少进度条节点。

- [ ] **Step 3: 增加 DOM**

在 `frontend/index.html` 的 `queueLoadStatus` 后加入：

```html
            <div id="queueLoadProgress" class="load-progress" hidden>
              <div class="load-progress-head">
                <span id="queueLoadProgressLabel" class="load-progress-label">等待执行</span>
                <strong id="queueLoadProgressValue" class="load-progress-value">0%</strong>
              </div>
              <div id="queueLoadProgressTrack" class="load-progress-track"
                   role="progressbar" aria-label="数据装载进度"
                   aria-valuemin="0" aria-valuemax="100" aria-valuenow="0">
                <div id="queueLoadProgressBar" class="load-progress-bar"></div>
                <div id="queueLoadProgressActive" class="load-progress-active" aria-hidden="true"></div>
              </div>
            </div>
```

- [ ] **Step 4: 接线渲染**

在 `frontend/js/status-update.js` 的装载节点区增加六个元素引用，并实现：

```javascript
	  function renderLoadProgress(job) {
	    if (!queueLoadProgressEl || !loadProgressUI?.progressState) return;
	    const progress = loadProgressUI.progressState(job);
	    queueLoadProgressEl.hidden = !progress.visible;
	    if (!progress.visible) return;
	    queueLoadProgressEl.dataset.status = progress.status;
	    queueLoadProgressEl.dataset.mode = progress.mode;
	    queueLoadProgressLabelEl.textContent = progress.label;
	    queueLoadProgressValueEl.textContent = `${progress.percent}%`;
	    queueLoadProgressBarEl.style.width = `${progress.percent}%`;
	    queueLoadProgressTrackEl.setAttribute('aria-valuenow', String(progress.percent));
	    queueLoadProgressTrackEl.setAttribute('aria-valuetext', progress.valueText);
	  }
```

在 `renderLoadPipeline` 开头调用 `renderLoadProgress(job)`，保证 queued/running/completed/failed 都同步；`job` 为空时隐藏。

- [ ] **Step 5: 增加样式**

在 `frontend/styles.css` 的装载状态样式后增加紧凑进度条：

```css
.load-progress { margin-top: 10px; }
.load-progress[hidden] { display: none; }
.load-progress-head {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 6px;
  color: var(--muted);
  font-size: 12px;
}
.load-progress-value { color: var(--text); font-variant-numeric: tabular-nums; }
.load-progress-track {
  position: relative;
  height: 8px;
  overflow: hidden;
  border-radius: 999px;
  background: var(--panel-2);
  box-shadow: inset 0 0 0 1px var(--border-soft);
}
.load-progress-bar,
.load-progress-active {
  position: absolute;
  inset: 0 auto 0 0;
  border-radius: inherit;
  transition: width .35s ease;
}
.load-progress-bar { width: 0; background: linear-gradient(90deg, var(--primary), var(--accent)); }
.load-progress-active { display: none; width: 38%; background: linear-gradient(90deg, transparent, rgba(255,255,255,.5), transparent); }
.load-progress[data-mode="indeterminate"] .load-progress-active {
  display: block;
  animation: load-progress-flow 1.2s linear infinite;
}
.load-progress[data-status="failed"] .load-progress-bar { background: var(--danger-fg); }
.load-progress[data-status="completed"] .load-progress-bar { background: var(--success-fg); }
@keyframes load-progress-flow {
  from { left: -38%; }
  to { left: 100%; }
}
@media (prefers-reduced-motion: reduce) {
  .load-progress-active { animation: none !important; left: 31%; }
}
```

- [ ] **Step 6: 运行前端与页面测试**

Run:

```bash
node --test frontend/tests/load-progress-ui.test.js
cd backend && python manage.py test stocks.tests.test_update_queue_ui.QueueUpdateConsoleTests.test_load_progress_exposes_accessible_track_and_renderer -v 2
```

Expected: PASS。

### Task 4: 全量定向验证

**Files:**
- Verify only; no new files.

- [ ] **Step 1: 运行装载相关后端测试**

Run:

```bash
cd backend
python manage.py test stocks.tests.test_load_queue stocks.tests.test_update_queue_ui -v 2
```

Expected: PASS，无新增失败。

- [ ] **Step 2: 运行前端测试与静态检查**

Run:

```bash
node --test frontend/tests/load-progress-ui.test.js
git diff --check
```

Expected: 测试 PASS，`git diff --check` 无输出。

- [ ] **Step 3: 人工核对真实页面**

启动 stockdata 前后端，制造一个装载任务，确认：

- 合并阶段百分比随文件推进；
- 导入阶段显示流动高光且文案为“导入 ClickHouse”；
- 成功后显示 100%；
- 失败时保留最后百分比并变红；
- 窄屏下进度条不溢出卡片。

## Self-Review

- Spec coverage: 展示、ARIA、阶段映射、单调百分比、导入动态态、失败保留、测试和验证均有对应任务。
- Placeholder scan: 无 TBD/TODO；所有实现步骤均包含目标代码或明确命令。
- Type consistency: `progressState(job)` 返回字段在 UI 接线中逐项使用；`_load_progress_step` 的元组顺序在调用和测试中一致。
