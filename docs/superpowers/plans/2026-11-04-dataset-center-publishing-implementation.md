# Dataset Center Publishing Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a standalone dataset center with six publish datasets, persisted release progress, classified errors, version statistics, history, and targeted retry.

**Architecture:** Store a JSON progress snapshot on `TaskRun`, update it through a thread-safe reporter shared by the two dataset workers, and expose it through the existing publish API plus two new read APIs. Replace the old publish card with a dedicated navigation page that polls the APIs.

**Tech Stack:** Django 4.2, DRF, SQLite ORM, vanilla JavaScript, existing CSS variables, Django test runner.

## Global Constraints

- Publish catalog is authoritative from `AUTO_PUBLISH_DATASETS`; do not duplicate dataset IDs in frontend logic.
- Source dataset count is authoritative from `csv_archive.DATASET_REGISTRY`.
- Progress persistence failure must never block a real publication.
- Historical immutable Manifest versions must not be deleted or overwritten.
- API must not expose credentials, environment variables, request headers, or full tracebacks.
- Automatic and manual publication must use the same progress and history records.
- The page must show all six publish datasets even when their current stage is idle.
- Existing dirty worktree changes are user work and must not be reverted.

---

### Task 1: Persist generic task progress

**Files:**
- Modify: `backend/stocks/models.py`
- Create: `backend/stocks/migrations/0021_taskrun_progress.py`
- Create: `backend/stocks/tests/test_task_progress.py`

**Interfaces:**
- Produces: `TaskRun.progress: str`
- Produces: `TaskRun.progress_updated_at: datetime | None`
- Produces: JSON snapshot that later tasks read and write.

- [ ] **Step 1: Write the failing model test**

```python
class TaskProgressModelTests(TestCase):
    def test_new_run_has_empty_progress(self):
        run = TaskRun.objects.create(
            name="数据集发布",
            func="stocks.dataset_auto_publish:auto_publish_job",
        )
        self.assertEqual(run.progress, "")
        self.assertIsNone(run.progress_updated_at)
```

- [ ] **Step 2: Run the test and verify RED**

Run:

```bash
cd backend
./venv/bin/python manage.py test stocks.tests.test_task_progress -v 2
```

Expected: `AttributeError` because `progress` does not exist.

- [ ] **Step 3: Add the model fields and migration**

```python
progress = models.TextField(blank=True, default="")
progress_updated_at = models.DateTimeField(null=True, blank=True)
```

Create migration `0021_taskrun_progress.py` adding both fields.

- [ ] **Step 4: Run the model test and migration checks**

```bash
cd backend
./venv/bin/python manage.py test stocks.tests.test_task_progress -v 2
./venv/bin/python manage.py makemigrations --check --dry-run
```

Expected: test passes and no missing migration.

- [ ] **Step 5: Commit**

```bash
git add backend/stocks/models.py backend/stocks/migrations/0021_taskrun_progress.py backend/stocks/tests/test_task_progress.py
git commit -m "feat: persist task run progress"
```

### Task 2: Build the thread-safe publish progress reporter

**Files:**
- Create: `backend/stocks/dataset_publish_progress.py`
- Create: `backend/stocks/tests/test_dataset_publish_progress.py`

**Interfaces:**

```python
PublishProgressReporter(
    task_run_id: int,
    dataset_specs: list[dict],
    *,
    persist: bool = True,
)

reporter.start_global(step: str, message: str = "") -> None
reporter.finish_global(step: str, status: str = "success",
                       message: str = "", detail: dict | None = None) -> None
reporter.start_dataset(dataset_id: str, step: str, message: str = "") -> None
reporter.finish_dataset(dataset_id: str, step: str, status: str = "success",
                        message: str = "", detail: dict | None = None,
                        error: dict | None = None) -> None
reporter.finish(status: str, message: str = "") -> None
reporter.snapshot() -> dict
```

- [ ] **Step 1: Write failing reporter tests**

```python
def test_reporter_initializes_all_datasets():
    reporter = PublishProgressReporter(None, DATASET_SPECS, persist=False)
    snapshot = reporter.snapshot()
    self.assertEqual(len(snapshot["datasets"]), 6)
    self.assertEqual(snapshot["overall"]["totalDatasets"], 6)
    self.assertEqual(snapshot["overall"]["totalSteps"], 38)

def test_concurrent_updates_do_not_lose_datasets():
    reporter = PublishProgressReporter(None, DATASET_SPECS, persist=False)
    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(
            lambda item: reporter.finish_dataset(
                item["dataset_id"], "coverage", message="ok",
            ),
            DATASET_SPECS,
        ))
    snapshot = reporter.snapshot()
    self.assertTrue(all(
        item["steps"]["coverage"]["status"] == "success"
        for item in snapshot["datasets"]
    ))
```

- [ ] **Step 2: Run the reporter tests and verify RED**

```bash
cd backend
./venv/bin/python manage.py test stocks.tests.test_dataset_publish_progress -v 2
```

Expected: import error because the module/class does not exist.

- [ ] **Step 3: Implement reporter state and persistence**

Implement:

- schema version `1`;
- six fixed dataset records;
- global step container;
- `threading.RLock`;
- 150ms throttled persistence;
- immediate final flush;
- `try/except` around `TaskRun.objects.filter(...).update(...)`;
- elapsed time and deterministic percent calculation.

- [ ] **Step 4: Add persistence-failure and finish-state tests**

```python
@patch("stocks.dataset_publish_progress.TaskRun.objects.filter",
       side_effect=RuntimeError("db down"))
def test_progress_failure_does_not_raise(_filter):
    reporter = PublishProgressReporter(10, DATASET_SPECS)
    reporter.start_global("prepare")

def test_finish_marks_overall_at_one_hundred_percent():
    reporter = PublishProgressReporter(None, DATASET_SPECS, persist=False)
    reporter.finish("success", "done")
    self.assertEqual(reporter.snapshot()["overall"]["percent"], 100)
```

- [ ] **Step 5: Run tests**

```bash
cd backend
./venv/bin/python manage.py test stocks.tests.test_dataset_publish_progress -v 2
```

Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add backend/stocks/dataset_publish_progress.py backend/stocks/tests/test_dataset_publish_progress.py
git commit -m "feat: add dataset publish progress reporter"
```

### Task 3: Bind progress to scheduler runs and serialize it

**Files:**
- Create: `backend/stocks/job_context.py`
- Modify: `backend/stocks/scheduler_light.py`
- Modify: `backend/views/manual_job.py`
- Modify: `backend/stocks/tests/test_scheduler_light.py`
- Modify: `backend/stocks/tests/test_dataset_manifest_views.py`

**Interfaces:**
- Consumes: `TaskRun.progress`
- Produces: `current_task_run_id: ContextVar[int | None]`
- Produces: `serialize_run(run)["progress"]`

- [ ] **Step 1: Write failing context and serialization tests**

```python
def test_execute_job_binds_current_task_run_id():
    with patch("stocks.scheduler_light._resolve_callable") as resolve:
        resolve.return_value = lambda: current_task_run_id.get()
        result = execute_for_test(run_id)
    self.assertEqual(result, run_id)

def test_serialize_run_includes_progress():
    run = TaskRun.objects.create(
        name="手动发布数据集",
        func="stocks.dataset_auto_publish:auto_publish_job",
        progress='{"schemaVersion": 1}',
    )
    self.assertEqual(serialize_run(run)["progress"], {"schemaVersion": 1})
```

- [ ] **Step 2: Run tests and verify RED**

```bash
cd backend
./venv/bin/python manage.py test stocks.tests.test_scheduler_light stocks.tests.test_dataset_manifest_views -v 2
```

Expected: contextvar missing and progress absent from serializer.

- [ ] **Step 3: Implement context binding**

In `_execute_job()` wrap the function call:

```python
token = current_task_run_id.set(run.id)
try:
    outcome = func(*args, **kwargs)
finally:
    current_task_run_id.reset(token)
```

- [ ] **Step 4: Extend serializer safely**

`serialize_run()` must:

- return `progress=None` for empty progress;
- parse valid JSON;
- return `progress=None` for malformed JSON without raising;
- include `progressUpdatedAt`.

- [ ] **Step 5: Run tests**

```bash
cd backend
./venv/bin/python manage.py test stocks.tests.test_scheduler_light stocks.tests.test_dataset_manifest_views -v 2
```

Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add backend/stocks/job_context.py backend/stocks/scheduler_light.py backend/views/manual_job.py backend/stocks/tests/test_scheduler_light.py backend/stocks/tests/test_dataset_manifest_views.py
git commit -m "feat: expose task progress through scheduler jobs"
```

### Task 4: Instrument publication and support targeted retry

**Files:**
- Modify: `backend/stocks/dataset_auto_publish.py`
- Modify: `backend/views/dataset_manifest_views.py`
- Modify: `backend/stocks/tests/test_dataset_auto_publish.py`
- Modify: `backend/stocks/tests/test_dataset_manifest_views.py`

**Interfaces:**
- Consumes: `PublishProgressReporter`
- Produces: `auto_publish_job(dataset_ids: list[str] | None = None) -> str`
- Produces: `published_dataset_catalog() -> list[dict]`
- Produces: `POST /api/datasets/publish` body `{"dataset_ids": [...]}`

- [ ] **Step 1: Write failing publication progress tests**

```python
def test_all_datasets_report_progress():
    reporter = RecordingReporter()
    with publish_mocks(results={"cn-stock-daily": {"status": "unchanged"}}):
        auto_publish_all(progress=reporter)
    self.assertTrue(reporter.global_steps)
    self.assertTrue(reporter.dataset_steps)

def test_dataset_filter_runs_only_requested_dataset():
    with publish_mocks(results={"cn-etf-daily": {"status": "unchanged"}}) as publish:
        auto_publish_job(dataset_ids=["cn-etf-daily"])
    self.assertEqual(
        [call.kwargs["dataset_id"] for call in publish.call_args_list],
        ["cn-etf-daily"],
    )
```

- [ ] **Step 2: Run tests and verify RED**

```bash
cd backend
./venv/bin/python manage.py test stocks.tests.test_dataset_auto_publish stocks.tests.test_dataset_manifest_views -v 2
```

Expected: `auto_publish_all()` does not accept `progress`; targeted retry is ignored.

- [ ] **Step 3: Instrument global and dataset stages**

Call the reporter at:

- `prepare`;
- `structure_snapshot`;
- each dataset `coverage`, `version`, `quality`, `manifest`, `helix_sync`, `result`;
- final `summary`.

Wrap each worker exception into the classified error payload while preserving current
result strings.

- [ ] **Step 4: Add targeted ID validation and retry**

`DatasetPublishView.job_arguments()` parses:

```python
dataset_ids = request.data.get("dataset_ids")
```

Return HTTP 400 for:

- non-list values;
- empty lists;
- unknown IDs.

Pass selected IDs to `auto_publish_job`.

- [ ] **Step 5: Add error classifier tests**

Cases:

```text
QualityCheckError -> QUALITY_FAILED
PublishError("修订版本已到") -> VERSION_CONFLICT
ConnectionError on ClickHouse -> CLICKHOUSE_UNAVAILABLE
Helix blocked -> HELIX_BLOCKED
```

- [ ] **Step 6: Run tests**

```bash
cd backend
./venv/bin/python manage.py test stocks.tests.test_dataset_auto_publish stocks.tests.test_dataset_manifest_views -v 2
```

Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add backend/stocks/dataset_auto_publish.py backend/views/dataset_manifest_views.py backend/stocks/tests/test_dataset_auto_publish.py backend/stocks/tests/test_dataset_manifest_views.py
git commit -m "feat: track dataset publication stages"
```

### Task 5: Add overview and history APIs

**Files:**
- Modify: `backend/views/dataset_manifest_views.py`
- Modify: `backend/stocks/urls.py`
- Modify: `backend/stocks/tests/test_dataset_manifest_views.py`
- Modify: `backend/stocks/tests/test_route_snapshot.py`

**Interfaces:**
- Produces: `GET /api/datasets/overview`
- Produces: `GET /api/datasets/publish/history`

- [ ] **Step 1: Write failing API tests**

```python
def test_overview_reports_six_publish_and_eight_source_datasets():
    response = self.client.get("/api/datasets/overview")
    body = self.body(response)
    self.assertEqual(body["summary"]["publishDatasetCount"], 6)
    self.assertEqual(body["summary"]["sourceDatasetCount"], 8)

def test_history_returns_publish_runs_only():
    response = self.client.get("/api/datasets/publish/history?limit=10")
    self.assertTrue(response.data["success"])
    self.assertTrue(all(
        item["func"] == PUBLISH_FUNCTION
        for item in response.data["items"]
    ))
```

- [ ] **Step 2: Run tests and verify RED**

```bash
cd backend
./venv/bin/python manage.py test stocks.tests.test_dataset_manifest_views stocks.tests.test_route_snapshot -v 2
```

Expected: 404 for new endpoints.

- [ ] **Step 3: Implement overview**

Build:

- publish dataset count from `AUTO_PUBLISH_DATASETS`;
- source dataset count from `DATASET_REGISTRY`;
- total versions and per-dataset version count from `list_published()`;
- latest run and progress;
- `activeVersion` from latest successful progress only.

If ClickHouse version reading fails, still return the six catalog rows with a
non-fatal warning.

- [ ] **Step 4: Implement history**

Query `TaskRun` by `PUBLISH_FUNCTION`, order by `-id`, apply limit and optional
status filter, and serialize release summary from `progress` when available.

- [ ] **Step 5: Register routes and update route snapshot**

Add:

```python
path("datasets/overview", DatasetOverviewView.as_view()),
path("datasets/publish/history", DatasetPublishHistoryView.as_view()),
```

- [ ] **Step 6: Run tests**

```bash
cd backend
./venv/bin/python manage.py test stocks.tests.test_dataset_manifest_views stocks.tests.test_route_snapshot -v 2
```

Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add backend/views/dataset_manifest_views.py backend/stocks/urls.py backend/stocks/tests/test_dataset_manifest_views.py backend/stocks/tests/test_route_snapshot.py
git commit -m "feat: add dataset overview and publish history APIs"
```

### Task 6: Build the standalone dataset center

**Files:**
- Modify: `frontend/index.html`
- Create: `frontend/js/dataset-center.js`
- Modify: `frontend/styles.css`
- Modify: `backend/stocks/tests/test_route_snapshot.py`

**Interfaces:**
- Consumes: `/api/datasets/overview`
- Consumes: `/api/datasets/versions`
- Consumes: `/api/datasets/publish`
- Consumes: `/api/datasets/publish/history`

- [ ] **Step 1: Add navigation and empty section markup**

Add `button[data-target="dataset-center"]` between `数据更新` and `指数日线`.

Add `section#dataset-center` containing stable IDs:

```text
datasetCenterPublishCount
datasetCenterSourceCount
datasetCenterVersionCount
datasetCenterLatestRun
datasetCenterProgress
datasetCenterStages
datasetCenterRows
datasetCenterVersionRows
datasetCenterHistoryRows
datasetCenterErrorDrawer
```

- [ ] **Step 2: Remove the old publication card**

Remove the `数据集发布` card from `section#update`; do not leave duplicate buttons.

- [ ] **Step 3: Implement JavaScript rendering**

Create `frontend/js/dataset-center.js` with:

- fetch helpers;
- count rendering;
- stage rail rendering;
- dataset table rendering;
- version table rendering;
- history table rendering;
- poll cadence;
- hidden-page pause;
- error drawer;
- targeted retry.

Load it after `core.js` and before `status-update.js`.

- [ ] **Step 4: Implement CSS**

Use existing theme variables and add:

- metric grid;
- progress rail;
- state pills;
- dataset table;
- version/history tables;
- error drawer;
- `@media (max-width: 900px)` and `@media (max-width: 560px)` rules.

- [ ] **Step 5: Run static checks**

```bash
cd backend
./venv/bin/python manage.py test stocks.tests.test_route_snapshot -v 2
cd ..
git diff --check
```

Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add frontend/index.html frontend/js/dataset-center.js frontend/styles.css backend/stocks/tests/test_route_snapshot.py
git commit -m "feat: add standalone dataset center page"
```

### Task 7: Verification and live publication

**Files:**
- No new production files.

- [ ] **Step 1: Run focused tests**

```bash
cd backend
./venv/bin/python manage.py test \
  stocks.tests.test_task_progress \
  stocks.tests.test_dataset_publish_progress \
  stocks.tests.test_dataset_auto_publish \
  stocks.tests.test_dataset_manifest_views \
  stocks.tests.test_scheduler_light \
  stocks.tests.test_route_snapshot -v 2
```

- [ ] **Step 2: Run full backend tests**

```bash
cd backend
./venv/bin/python manage.py test stocks
./venv/bin/python -m compileall -q stocks
cd ..
git diff --check
```

Expected: all tests pass; compile and diff checks exit 0.

- [ ] **Step 3: Reload backend**

```bash
launchctl kickstart -k gui/$(id -u)/com.stockdata.backend
```

Wait for `http://127.0.0.1:8000/` to return HTTP 200 and update `backend.pid`.

- [ ] **Step 4: Verify overview**

```bash
curl -sS http://127.0.0.1:8000/api/datasets/overview | jq .
```

Expected:

```text
summary.publishDatasetCount = 6
summary.sourceDatasetCount = 8
datasets length = 6
```

- [ ] **Step 5: Trigger live publication and poll**

```bash
curl -sS -X POST \
  -H 'Content-Type: application/json' \
  -d '{}' \
  http://127.0.0.1:8000/api/datasets/publish
```

Poll the returned task until terminal. Verify progress contains six dataset snapshots and
the result contains six dataset outcomes.

- [ ] **Step 6: Browser verification**

Open `http://localhost:5500`, switch to `数据集中心`, and verify:

- six dataset rows;
- running versus completed rendering;
- version tab;
- history tab;
- error drawer;
- narrow viewport has no overlapping text;
- page and table do not overflow horizontally outside their scroll containers.

- [ ] **Step 7: Final commit**

```bash
git status --short
git diff --check
git add backend frontend docs/superpowers
git commit -m "feat: complete dataset center and publish observability"
```
