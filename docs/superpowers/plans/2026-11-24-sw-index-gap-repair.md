# 申万指数缺口修复 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 让数据巡检把 `sw_index_missing_date` 交给申万专用补洞链路，并在数据源不提供缺口时明确报告仍缺失。

**Architecture:** `integrity_repair` 解析数据集级 finding，只产出申万动作元数据，不把日期当股票代码；修复视图在确认执行时调用 `sw_akshare_update.start_gap_repair`。申万更新模块新增只补指定日期的后台模式，复用现有抓取、增量 CSV、ClickHouse 装载和装载后复核函数。

**Tech Stack:** Python 3、Django/DRF、unittest/Django TestCase、现有原生 JavaScript 状态页和 Node `node:test`。

## Global Constraints

- 不生成 `STOCK_Update` 来修复 `sw_index` 缺口。
- 不写入估算、插值或前后日期复制的正式行情。
- 数据源空结果保留 `still_missing`，不得误报修复成功。
- 不回滚工作树中与本任务无关的既有修改。

### Task 1: 解析申万 finding 并锁定修复预览契约

**Files:**
- Modify: `backend/stocks/integrity_repair.py`
- Test: `backend/stocks/tests/test_integrity_repair.py`

**Interfaces:**
- Produces `build_repair_tasks(...)` keys `sw_index_repair_required: bool` and `sw_index_missing_dates: list[str]`.

- [ ] **Step 1: Write the failing test**

在 `BuildRepairTasksTests` 增加 finding，其 `issues` 含 `{"code":"sw_index_missing_date","dates":["2026-10-15","2026-11-12"]}`，断言 dry-run 返回两个日期、`sw_index_repair_required` 为真、`generated` 为零、FakeOrm 没有创建股票任务。

- [ ] **Step 2: Run test to verify it fails**

Run: `python manage.py test stocks.tests.test_integrity_repair.BuildRepairTasksTests.test_sw_index_finding_is_not_enqueued --verbosity 1`

Expected: FAIL because the result has no申万字段 and current parser does not read `dates`.

- [ ] **Step 3: Write minimal implementation**

在 `build_repair_tasks` 初始化 `sw_index_missing_dates`，遍历 `__dataset__` issue 时仅对 `sw_index_missing_date` 读取 `dates`，按 ISO 日期解析、去重、排序；不要 append 到 `targets`。返回两个新字段，其他股票任务逻辑保持不变。

- [ ] **Step 4: Run test to verify it passes**

Run: `python manage.py test stocks.tests.test_integrity_repair.BuildRepairTasksTests.test_sw_index_finding_is_not_enqueued --verbosity 1`

Expected: PASS.

### Task 2: 增加申万指定日期修复入口

**Files:**
- Modify: `backend/stocks/tasks/sw_akshare_update.py`
- Test: `backend/stocks/tests/test_sw_akshare_update.py`

**Interfaces:**
- Produces `start_gap_repair(missing_dates: list[str]) -> dict`。
- `_run(start, end, repair_gaps=True, repair_dates=None)` supports repair-only mode.
- `_repair_missing_days(start, end, requested_dates=None)` uses requested dates when provided.

- [ ] **Step 1: Write the failing test**

增加测试：`start_gap_repair(['2026-10-15'])` 在空闲状态下返回 `started=True`，传给后台线程的 `_run` 参数包含 repair-only 日期；已有 `_state['running']=True` 时返回 `started=False` 且消息说明已有更新；`_repair_missing_days(..., requested_dates=[date(2026,10,15)])` 即使数据库扫描结果不同也只抓该日期。

- [ ] **Step 2: Run test to verify it fails**

Run: `python manage.py test stocks.tests.test_sw_akshare_update.StartGapRepairTests --verbosity 1`

Expected: FAIL because `start_gap_repair` and the new parameters do not exist.

- [ ] **Step 3: Write minimal implementation**

添加日期规范化 helper，拒绝无效/空列表；扩展 `_run`，repair-only 时跳过常规四层级年度下载，直接调用 `_repair_missing_days`，仍走 `_load_into_clickhouse` 和 `_verify_sw_index_gaps`；扩展 `_repair_missing_days` 以使用显式日期列表；新增 `start_gap_repair` 设置状态、创建 daemon thread 并返回日期。

- [ ] **Step 4: Run test to verify it passes**

Run: `python manage.py test stocks.tests.test_sw_akshare_update.StartGapRepairTests --verbosity 1`

Expected: PASS.

### Task 3: 接入巡检修复 API

**Files:**
- Modify: `backend/views/integrity_scan_views.py`
- Test: `backend/stocks/tests/test_integrity_scan_ui.py` or the existing integrity view test module selected by the repository’s current route tests

**Interfaces:**
- `POST /api/stocks/integrity/runs/<run_id>/repair` response includes `sw_index_repair`。

- [ ] **Step 1: Write the failing test**

用 DRF `APIRequestFactory`/现有 view 测试模式创建带申万 finding 的 run，mock `integrity_repair.build_repair_tasks` 和 `sw_akshare_update.start_gap_repair`，断言 dry-run 不启动申万线程，`dry_run=false` 启动一次并返回日期和启动结果；股票任务结果仍原样返回。

- [ ] **Step 2: Run test to verify it fails**

Run: `python manage.py test stocks.tests.test_integrity_scan_views --verbosity 1`（若仓库无此模块，则运行承载 `IntegrityRunRepairView` 的现有测试模块）。

Expected: FAIL because the view currently只调用股票补数器。

- [ ] **Step 3: Write minimal implementation**

在视图确认 `dry_run=false` 且 `result['sw_index_repair_required']` 时调用 `start_gap_repair(result['sw_index_missing_dates'])`；将结果放入 `sw_index_repair`，并在 message 中区分“已启动申万修复”与“数据源仍缺待人工确认”。

- [ ] **Step 4: Run test to verify it passes**

Run: `python manage.py test stocks.tests.test_integrity_scan_views --verbosity 1`（或对应现有模块）。

Expected: PASS.

### Task 4: 更新页面提示并锁定前端行为

**Files:**
- Modify: `frontend/js/status-update.js`
- Test: `frontend/tests/integrity-scan-ui.test.js` or a focused new Node test next to it

**Interfaces:**
- 修复预览显示申万缺口日期；确认后显示申万修复启动/冲突提示；不把申万缺口计入股票任务数量。

- [ ] **Step 1: Write the failing test**

增加 focused test，读取修复提示构建逻辑，断言包含 `sw_index_missing_dates` 时显示 `sw_index` 缺口和日期，`sw_index_repair.started=false` 时显示“已有更新在进行中”，并且股票任务数量仍使用 `generated`。

- [ ] **Step 2: Run test to verify it fails**

Run: `node --test frontend/tests/integrity-scan-ui.test.js`

Expected: FAIL because当前页面只显示股票任务和人工 recommendations。

- [ ] **Step 3: Write minimal implementation**

在现有 repair click 流程中加入申万提示文本；确认后读取响应 `sw_index_repair` 并 toast 启动状态。保持现有确认框和队列任务文案，不重构整个巡检面板。

- [ ] **Step 4: Run test to verify it passes**

Run: `node --test frontend/tests/integrity-scan-ui.test.js`

Expected: PASS.

### Task 5: 全量相关验证

**Files:**
- Test only: existing backend/frontend test files above

- [ ] **Step 1: Run backend focused suite**

Run: `python manage.py test stocks.tests.test_integrity_repair stocks.tests.test_sw_akshare_update stocks.tests.test_integrity_scan --verbosity 1`

Expected: all tests pass with exit code 0。

- [ ] **Step 2: Run frontend focused suite**

Run: `node --test frontend/tests/integrity-scan-ui.test.js frontend/tests/queue-circuit-break-title.test.js`

Expected: all tests pass with exit code 0。

- [ ] **Step 3: Inspect diff and verify no unrelated rollback**

Run: `git diff -- docs/superpowers/specs/2026-11-24-sw-index-gap-repair-design.md docs/superpowers/plans/2026-11-24-sw-index-gap-repair.md backend/stocks/integrity_repair.py backend/stocks/tasks/sw_akshare_update.py backend/views/integrity_scan_views.py frontend/js/status-update.js backend/stocks/tests/test_integrity_repair.py backend/stocks/tests/test_sw_akshare_update.py frontend/tests/integrity-scan-ui.test.js`

Expected: only scoped additions/edits are present; no unrelated files are reverted.
