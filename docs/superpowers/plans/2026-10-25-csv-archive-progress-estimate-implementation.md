# CSV Archive Progress And ETA Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task with verification checkpoints.

**Goal:** Add durable, detailed progress, heartbeat, speed, and dynamic ETA reporting to CSV archive jobs without changing archive merge or ClickHouse load semantics.

**Architecture:** Add a migration-backed runtime summary to `DataArchiveJob`, a thread-safe `ArchiveProgressReporter` that owns throttled progress writes and an independent heartbeat thread, callback hooks at existing long-running archive loops, and a backward-compatible API/frontend projection. Active percentages use monotonic `processed_files / estimated_total_files` capped at 99%; only completed jobs show 100%.

**Tech Stack:** Django 4.2, SQLite WAL, Python threading, existing ClickHouse/CSV archive pipeline, vanilla JavaScript and CSS.

## Global Constraints

- Do not change CSV merge precedence, business keys, manifest format, or ClickHouse load semantics.
- Preserve old archive API fields and tolerate missing new fields in the frontend.
- Never let progress or heartbeat persistence failure abort the archive worker.
- Use the existing process-local SQLite write-lock pattern.
- Use injected clocks in reporter tests; do not use `sleep` for deterministic timing tests.
- Use `apply_patch` for manual edits and run focused tests after each task.

### Task 1: Add runtime fields and API projection

**Files:**
- Modify: `backend/stocks/models.py`
- Create: `backend/stocks/migrations/0016_archive_job_progress.py`
- Modify: `backend/views/data_archive_api.py`
- Test: `backend/stocks/tests/test_data_archive_job.py`
- Test: `backend/stocks/tests/test_data_archive_api.py`

**Interfaces:**
- Add model fields: `current_dataset_id`, `current_file`, `current_item_index`, `current_item_total`, `processed_files`, `estimated_total_files`, `phase_started_at`, `last_heartbeat_at`, `progress_updated_at`, `progress_rate`, `phase_rate`, `phase_rate_unit`, and nullable `eta_seconds`.
- Extend `_job_payload()` with those fields.
- Extend `_update_job()` allow-list with those fields.
- Make failure handling preserve the current `phase` and clear `eta_seconds`, `progress_rate`, and `phase_rate`.

- [ ] **Step 1: Write failing persistence/API tests**

Add assertions that a job persists all new fields, `_job_payload()` returns them, and a failed job keeps its last phase while clearing runtime ETA fields.

- [ ] **Step 2: Run tests to verify they fail**

Run:

```bash
venv/bin/python manage.py test stocks.tests.test_data_archive_job stocks.tests.test_data_archive_api --verbosity 1
```

Expected: failures because the model fields and payload fields do not exist yet.

- [ ] **Step 3: Implement model, migration, allow-list, and failure-state changes**

Use defaults `''`/`0` for strings and counters, `null=True, blank=True` for timestamps/rates/ETA, and migration name `0016_archive_job_progress`.

- [ ] **Step 4: Run focused tests**

Run the same command. Expected: PASS.

### Task 2: Build the progress reporter and heartbeat thread

**Files:**
- Create: `backend/stocks/archive_progress.py`
- Test: `backend/stocks/tests/test_archive_progress.py`
- Modify: `backend/stocks/tests/test_data_archive_job.py` if shared fixtures are needed

**Interfaces:**
- `ArchiveProgressReporter(job_id, estimated_total_files=0, now_fn=None, heartbeat_interval=5.0)` context manager.
- `stage(status, phase, dataset_id='', current_file='', item_total=0, item_index=0)`.
- `advance(delta=1, current_file=None, item_index=None, force=False)`.
- `set_totals(estimated_total_files=None, total_files=None)`.
- `finish_files(count)` to increment monotonic `processed_files`.
- `heartbeat()` and context-manager cleanup.

- [ ] **Step 1: Write failing reporter tests**

Cover: injected-clock rate sampling, 60-second window plus EWMA alpha 0.3, `rate <= 0`/unknown totals returning null ETA, active progress capped at 99%, stage reset without resetting global processed files, throttled writes, heartbeat-only updates, and reporter shutdown.

- [ ] **Step 2: Run the reporter tests and verify the expected failure**

Run:

```bash
venv/bin/python manage.py test stocks.tests.test_archive_progress --verbosity 1
```

Expected: import or attribute failures because the reporter is not implemented.

- [ ] **Step 3: Implement the minimal reporter**

Use a module-level `RLock` for all SQLite updates. Progress writes happen on stage changes, after two seconds, or after 50 units. Heartbeat writes happen every five seconds and only update `last_heartbeat_at`. Use `django.db.close_old_connections()` inside the heartbeat thread and on thread exit; do not pass a ClickHouse connection to it. Catch and rate-limit persistence errors.

- [ ] **Step 4: Run reporter tests and the model/API tests**

Expected: all pass, with no sleeps or timing flakes.

### Task 3: Add archive pipeline progress callbacks

**Files:**
- Modify: `backend/views/data_archive_api.py`
- Modify: `backend/stocks/archive_service.py`
- Modify: `backend/stocks/csv_archive.py`
- Modify: `backend/stocks/csv_archive_clickhouse.py`
- Test: `backend/stocks/tests/test_archive_service.py`
- Test: `backend/stocks/tests/test_csv_archive.py`
- Test: `backend/stocks/tests/test_csv_archive_clickhouse.py`

**Interfaces:**
- Add optional `progress_callback=None` to existing long-loop functions without changing their return values.
- Call callbacks for export file/key changes, pending snapshot copies, merge file completion, delta query batches, full-load packing, formal-file commits, and pending cleanup.

- [ ] **Step 1: Add failing callback tests**

Use temporary directories and existing fake ClickHouse connections to assert callback events contain the current file/batch and do not change output files, row counts, or merge results.

- [ ] **Step 2: Run focused callback tests and verify failure**

Run:

```bash
venv/bin/python manage.py test stocks.tests.test_archive_service stocks.tests.test_csv_archive stocks.tests.test_csv_archive_clickhouse --verbosity 1
```

Expected: callback assertions fail because functions do not accept or invoke callbacks.

- [ ] **Step 3: Add callbacks at existing loops**

Keep single synchronous ClickHouse POST behavior unchanged. For ordinary import, report stage and heartbeat only; for partitioned `fq_factor` import, report partition batches where the importer exposes them.

- [ ] **Step 4: Run focused callback tests**

Expected: PASS and existing archive behavior unchanged.

### Task 4: Integrate reporter into job creation and worker lifecycle

**Files:**
- Modify: `backend/views/data_archive_api.py`
- Modify: `backend/stocks/models.py` only if integration exposes a missing constant
- Test: `backend/stocks/tests/test_data_archive_api.py`
- Test: `backend/stocks/tests/test_data_archive_job.py`

**Interfaces:**
- `_archive_disk_preflight()` returns the existing disk result plus a deduplicated `estimated_file_count`.
- Create and retry endpoints write the initial estimate to both `estimated_total_files` and legacy `total_files`.
- `_run_archive_job()` wraps the worker in `ArchiveProgressReporter`, reports every stage, updates `processed_files`, and writes final manifest totals.

- [ ] **Step 1: Add failing endpoint tests**

Assert create/retry responses expose the estimate, jobs start with `processed_files=0`, and multi-dataset progress never reaches 100% before completion.

- [ ] **Step 2: Run endpoint tests and verify failure**

Run:

```bash
venv/bin/python manage.py test stocks.tests.test_data_archive_api --verbosity 1
```

- [ ] **Step 3: Integrate the reporter**

Use `estimated_total_files` as the active denominator, retain `total_files` for compatibility and final manifest count, preserve failure `phase`, and force terminal rate/ETA fields to null.

- [ ] **Step 4: Run API/job/archive tests**

Run:

```bash
venv/bin/python manage.py test stocks.tests.test_data_archive_api stocks.tests.test_data_archive_job stocks.tests.test_archive_progress stocks.tests.test_archive_service stocks.tests.test_csv_archive stocks.tests.test_csv_archive_clickhouse --verbosity 1
```

Expected: PASS.

### Task 5: Update the archive page for detailed progress

**Files:**
- Modify: `frontend/index.html`
- Modify: `frontend/js/backup-sync.js`
- Modify: `frontend/styles.css`

**Interfaces:**
- Add `#archiveActiveDetail` for dataset/current file or batch.
- Add `#archiveActiveRuntime` for elapsed time, speed, ETA, and heartbeat.
- Keep the existing six aggregate metric cells; add runtime information on a separate row.
- Use `processed_files / estimated_total_files`, cap active progress at 99%, show 100% only for completed jobs.

- [ ] **Step 1: Implement rendering helpers and markup**

Add duration/ETA formatting, heartbeat age calculation, stale-heartbeat warning, and fallback behavior when new API fields are absent.

- [ ] **Step 2: Update polling and list rendering**

Keep three-second polling. Base local ETA countdown on the latest server `eta_seconds`, decrementing locally until the next response; reset from each response. Stop polling on terminal states.

- [ ] **Step 3: Add focused static checks**

Run JavaScript syntax validation and inspect the rendered HTML structure. Confirm no layout overflow at the existing responsive breakpoints.

### Task 6: Full regression and real archive verification

**Files:**
- No new source files unless a failing regression requires a focused fix.

- [ ] **Step 1: Run the complete backend test suite**

Run:

```bash
venv/bin/python manage.py test --verbosity 1
```

- [ ] **Step 2: Run frontend syntax/static checks**

Validate `frontend/js/backup-sync.js` with the repository's available JavaScript checker or `node --check` if supported.

- [ ] **Step 3: Start the stable backend/frontend services**

Use the existing `scripts/start_project.sh` flow with the no-reload backend configuration.

- [ ] **Step 4: Create a small real archive job**

Select one small dataset, poll `/api/data-archives/jobs/<job_id>` for at least 30 seconds, verify heartbeat changes, progress fields, ETA behavior, and terminal cleanup.

- [ ] **Step 5: Verify the multi-dataset progress invariant**

Run a representative multi-dataset job or a deterministic worker test and verify the displayed percentage never reaches 100% before `status=completed`.
