# Dataset Auto Publish And Base-Table Contract Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make a completed load batch publish once automatically, skip republishing unchanged dataset versions, then move the cross-repository factor-research contract from per-release fixed views to cutoff-frozen base tables.

**Architecture:** Phase 1 keeps the existing immutable Manifest release mechanism. A batch-success flag is accumulated while ClickHouse load jobs run, and a single background publish is launched only when the queue becomes empty. Existing compatible releases reuse their Manifest and only re-sync Helix. Phase 2 adds a versioned contract (`1.2.0`) with `versioned_base` storage semantics, updates stockdata to publish base-table mappings plus cutoffs, and teaches QWeSDK and Helix to validate/query those manifests without release-specific views.

**Tech Stack:** Python/Django, ClickHouse SQL, pytest/Django test runner, JSON Schema contracts, Java/Spring Boot, Maven, React tests only if touched.

## Global Constraints

- Never mutate an already-published dataset version.
- A new backtest may execute only a dataset version whose lifecycle is `ready`.
- Preserve historical Run traceability and rerunnability.
- Do not print or commit Helix administrator credentials.
- Missing Helix credentials produce `blocked`, never a false success.
- Do not alter the meaning of existing `versioned_view` contract fields.
- Preserve user changes in all three repositories; do not reset, format, or revert unrelated files.
- Unit-test success is not proof of a real Helix publication.

---

### Task 1: Publish once when the load queue drains

**Files:**
- Modify: `backend/views/restore_backup.py`
- Test: `backend/stocks/tests/test_load_queue.py`

**Interfaces:**
- Produces: module globals `_load_batch_succeeded: bool`, `_auto_publish_lock: threading.Lock`.
- Produces: `_launch_auto_publish_job() -> None`.
- Consumes: `stocks.dataset_auto_publish.auto_publish_job()`.

- [ ] Add tests proving success marks the batch, all-failed does not, queued jobs defer publication, and the queue drains into exactly one launch.
- [ ] Run the focused tests and verify the missing behavior fails.
- [ ] Mark the batch successful only after the load job is persisted as `completed`.
- [ ] When `_start_next_load_job()` finds no queued work, atomically consume and reset the success flag, then launch one daemon publisher.
- [ ] Make the publisher non-overlapping with a non-blocking lock and log every failure.
- [ ] Re-run queue tests.

### Task 2: Skip unchanged local releases and report remote state truthfully

**Files:**
- Modify: `backend/stocks/dataset_auto_publish.py`
- Test: `backend/stocks/tests/test_dataset_auto_publish.py`

**Interfaces:**
- Produces: `_sync_published(record, manifest, *, reason="", reused=False) -> dict`.
- Result statuses: `published`, `unchanged`, `blocked`, `failed`, `conflict`, `skipped`.
- Preserves: local immutable Manifest remains `localStatus=published` when Helix is unavailable.

- [ ] Add tests proving a reusable version skips fixed-view DDL, quality checks, Manifest rebuild, and `publish_manifest`, while still calling `sync_manifest`.
- [ ] Add tests mapping Helix `already_published/published` to `unchanged/published`, and propagating `blocked/failed/conflict`.
- [ ] Add `auto_publish_job()` aggregation tests for blocked and conflict.
- [ ] Run the focused tests and verify they fail for the expected reasons.
- [ ] Move `create_fixed_execution_views()` after the reusable-version return.
- [ ] Build the top-level status from the remote registration result and keep `localStatus=published`.
- [ ] Re-run publication tests and `git diff --check`.

### Task 3: Define factor-research contract 1.2.0

**Files:**
- Create: `QWeSDK/m/contract/schemas/factor_research_v1_2.json`
- Create: `QWeSDK/contracts/factor-research/v1.2.0/README.md`
- Create: `Helix/backend/src/main/resources/contracts/factor_research_v1_2.json`
- Modify: `QWeSDK/m/contract/__init__.py` or the existing contract registry
- Test: contract schema/version tests in QWeSDK and Helix

**Interfaces:**
- Produces: schema version `1.2.0`, storage mode `versioned_base`.
- Produces: optional daily `adjustmentSources` mapping each adjustment mode to price and factor sources.
- Produces: auxiliary component `storageMode` and `sourceCutoffs`.
- Preserves: `versioned_view` as a valid legacy mode with unchanged semantics.

- [ ] Add schema tests requiring `versioned_base`, daily adjustment sources, auxiliary cutoffs, and legacy compatibility.
- [ ] Run them red.
- [ ] Publish the same schema bytes to QWeSDK and Helix; add human-readable semantics.
- [ ] Register `1.2.0` as the current schema without deleting `1.1`.
- [ ] Re-run both contract suites.

### Task 4: Publish base-table Manifests from stockdata

**Files:**
- Modify: `backend/stocks/dataset_manifest.py`
- Modify: `backend/stocks/dataset_auto_publish.py`
- Modify: `backend/stocks/dataset_versioned_views.py`
- Test: `backend/stocks/tests/test_dataset_manifest.py`
- Test: `backend/stocks/tests/test_dataset_auto_publish.py`
- Test: `backend/stocks/tests/test_helix_dataset_client.py`

**Interfaces:**
- `DatasetSpec.storage_mode` accepts `versioned_base`.
- Daily mappings name logical base sources (`stock_daily`, `fq_factor`; ETF equivalents), not release views.
- `sourceCutoffs` contains every base source needed by raw, adjusted, and auxiliary reads.
- Auxiliary components carry their own `storageMode` and `sourceCutoffs`.

- [ ] Add failing Manifest tests for base-table mappings, adjustment sources, auxiliary cutoffs, and no `qv_*` DDL.
- [ ] Run them red.
- [ ] Add base-source mapping and cutoff collection helpers without deleting legacy view support.
- [ ] Publish `storageMode=versioned_base`; do not create release-specific views on the new path.
- [ ] Re-run stockdata dataset tests.

### Task 5: Read `versioned_base` Manifests in QWeSDK

**Files:**
- Modify: `QWeSDK/m/contract/__init__.py`
- Modify: `QWeSDK/m/data_access/clickhouse.py`
- Test: `QWeSDK/tests/contract/test_contract.py`
- Test: `QWeSDK/tests/worker/test_data_access.py`

**Interfaces:**
- Raw daily reads use `argMax(field, _version)` plus `_version <= cutoff`.
- Adjusted reads use base prices and adjustment factors, each cutoff-frozen.
- Financial reads preserve `visible_date` as-of semantics.
- Auxiliary reads apply per-component cutoffs.

- [ ] Add failing query/contract tests for raw, qfq/hfq, financial, and auxiliary base-table reads.
- [ ] Run them red.
- [ ] Implement cutoff-filtered SQL for `versioned_base` while retaining `versioned_view`.
- [ ] Re-run QWeSDK contract and data-access tests.

### Task 6: Admit and project `versioned_base` Manifests in Helix

**Files:**
- Modify: `backend/src/main/java/com/helix/quant/dataset/ExecutionManifestProjection.java`
- Modify: `backend/src/main/java/com/helix/quant/backtest/DatasetExecutionAdmission.java`
- Modify: `backend/src/main/java/com/helix/quant/admin/AdminDatasetService.java`
- Create: `backend/src/main/resources/db/migration/Vxxx__dataset_versioned_base.sql`
- Test: relevant Java dataset/admission/projection tests

**Interfaces:**
- Admits auxiliary datasets in either `versioned_view` or `versioned_base`.
- Requires `executionMappings` and cutoffs according to storage mode.
- Includes new fields in projection hash deterministically.
- Database guard permits `versioned_base`.

- [ ] Add failing Java tests for admission, projection hash, and schema guard.
- [ ] Run them red.
- [ ] Implement versioned-base validation and migration.
- [ ] Re-run Helix dataset tests.

### Task 7: End-to-end verification and rollout notes

**Files:**
- Modify: `QWeSDK/contracts/factor-research/v1.2.0/README.md`
- Test: all focused suites from Tasks 1-6

- [ ] Run stockdata queue/publication/dataset tests.
- [ ] Run QWeSDK contract/data-access tests.
- [ ] Run Helix dataset/admission tests.
- [ ] Run `git diff --check` in all three repositories.
- [ ] Report missing credentials or live-service checks as `BLOCKED`, not success.
