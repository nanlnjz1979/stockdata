# CSV Data Backup Merge Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement the CSV data archive pipeline so registered datasets can merge ClickHouse exports, local formal CSV files, and pending CSV snapshots by business key, produce auditable manifests, and load the result through the existing queue-compatible loader.

**Architecture:** Add a focused `stocks.csv_archive` domain module containing the dataset registry, source snapshot helpers, deterministic row normalisation, three-way file merge, manifest writing, and atomic formal-file commit. Keep `views.restore_backup` as the compatibility HTTP/scheduling boundary, delegating its old per-file merge to the new core and adding an archive job entry point. Add a persisted `DataArchiveJob` only after the pure core and loader behavior are covered, so the existing in-memory pipeline remains usable during migration.

**Tech Stack:** Python 3.9, Django 4.2, Django ORM migrations, ClickHouse HTTP/native clients, standard-library CSV/JSON/SHA-256, Django `SimpleTestCase`/`TestCase`, existing vanilla JavaScript frontend.

## Global Constraints

- Preserve unrelated dirty-worktree changes; only edit files required by this feature.
- Do not change AKShare request parameters or make archive jobs call AKShare.
- Download tasks continue to write through the existing task queue; archive jobs only consume CSV snapshots.
- Source precedence is `local pending > ClickHouse export > local formal` after normalisation.
- `all.csv` may exist only under a job temporary directory and is deleted after a successful load.
- Formal CSV files are changed only through temporary files followed by `os.replace`.
- Failed validation or load never deletes pending CSV files.
- The data registry is the source of truth for dataset paths, columns, file keys, and business keys.

### Task 1: Dataset Registry and Pure Three-Way Merge Core

**Files:**
- Create: `backend/stocks/csv_archive.py`
- Test: `backend/stocks/tests/test_csv_archive.py`
- Modify: `backend/views/restore_rows.py`
- Modify: `backend/views/restore_backup.py`

**Interfaces:**
- `DatasetSpec`: immutable dataset contract with `dataset_id`, `table_name`, `label`, `formal_dir`, `pending_dir`, `file_key_columns`, `business_key_columns`, `columns`, and `date_column`.
- `DATASET_REGISTRY`: all eight registered CSV datasets.
- `merge_dataset(dataset_id, source_dirs, job_dir) -> dict`: writes `merged/<dataset_id>/<file_key>.csv`, `files.jsonl`, and `manifest.json`; returns the manifest dictionary.
- `snapshot_pending_directory(source_dir, destination_dir) -> list[dict]`: copies only registered CSV files using stable-size/hash checks.

- [ ] Write failing tests for registry coverage, source precedence, business-key deduplication, BOM/column projection, filename/code validation, conflict records, and atomic output.
- [ ] Run `python backend/manage.py test stocks.tests.test_csv_archive -v 2` and confirm the new API is missing.
- [ ] Implement normalisation, source collection, deterministic key sorting, SHA-256, conflict tracking, and atomic writes.
- [ ] Run the focused tests until green, then run existing restore-row tests.

### Task 2: Replace Legacy Directory Merge with the Core

**Files:**
- Modify: `backend/views/restore_backup.py`
- Modify: `backend/stocks/tests/test_restore_pipeline.py` (create if needed)

**Interfaces:**
- `_merge_stock_csvs_to_all` remains available for compatibility, but consumes already merged files and only packs them into a temporary `all.csv`.
- `_run_daily_load_pipeline` accepts an explicit `mode` (`merge_load_delta` or `merge_load_full`) and retains the current API defaults.

- [ ] Add failing regression tests proving pending files are snapshotted before processing, new pending files are not deleted by the current job, and failed loads retain pending data.
- [ ] Implement job-directory creation, pending snapshotting, core merge invocation, and safe cleanup.
- [ ] Preserve existing endpoint response shapes and queue behavior.
- [ ] Run focused pipeline tests and the existing queue/restore tests.

### Task 3: ClickHouse Export and Delta/Shadow Load Services

**Files:**
- Create: `backend/stocks/csv_archive_clickhouse.py`
- Modify: `backend/views/restore_import.py`
- Modify: `backend/stocks/tests/test_csv_archive_clickhouse.py`

**Interfaces:**
- `export_dataset(spec, destination, connection_factory=None) -> dict` uses an explicit column list, `FINAL`, stable ordering, and `max_threads=1`.
- `load_delta(spec, manifest, importer=...) -> dict` inserts only changed logical rows.
- `load_shadow(spec, manifest, importer=...) -> dict` creates a DDL-derived shadow table, validates it, and exchanges it only after validation.

- [ ] Add failing tests for `FINAL` export SQL, diff selection, shadow-table naming/DDL safety, and validation failure cleanup.
- [ ] Implement streaming/export and test seams without changing production ClickHouse defaults.
- [ ] Integrate the existing HTTP CSV importer with an explicit target table and returned row counts.
- [ ] Run unit tests; skip live ClickHouse tests when no ClickHouse service is available and report that gap.

### Task 4: Persisted Archive Job and Recovery

**Files:**
- Modify: `backend/stocks/models.py`
- Create: `backend/stocks/migrations/0015_dataarchivejob.py`
- Modify: `backend/stocks/tests/test_data_archive_job.py`
- Modify: `backend/stockserver/settings.py` if SQLite WAL configuration is needed

**Interfaces:**
- `DataArchiveJob` stores task identity, selected datasets, status/phase, manifest path, aggregate progress, error, and lifecycle timestamps.
- `create_archive_job`, `update_archive_job`, and `recover_archive_jobs` keep SQLite state as the durable status source.

- [ ] Add failing model/state/restart tests.
- [ ] Implement the model, migration, bounded aggregate updates, and startup recovery hooks.
- [ ] Run migrations and the model test suite.

### Task 5: Archive APIs and Backup/Restore UI

**Files:**
- Create: `backend/views/data_archive_api.py`
- Modify: `backend/stocks/urls.py`
- Modify: `frontend/index.html`
- Modify: `frontend/js/backup-sync.js`
- Modify: `frontend/styles.css`
- Modify: `backend/stocks/tests/test_data_archive_api.py`

**Interfaces:**
- `GET /api/data-archives/datasets`
- `GET /api/data-archives/jobs`
- `POST /api/data-archives/jobs`
- `GET /api/data-archives/jobs/<job_id>`
- `GET /api/data-archives/jobs/<job_id>/manifest`
- `POST /api/data-archives/jobs/<job_id>/retry`

- [ ] Add failing API tests for dataset listing, job creation, validation errors, and durable status lookup.
- [ ] Implement the API with the existing Django/DRF conventions and admin-only mutation checks used by the app.
- [ ] Add a separate “行情 CSV 备份与归档” section while keeping SQLite/DDL backup controls separate.
- [ ] Add job progress, conflict count, failure message, manifest download, retry, and narrow-screen layout states.
- [ ] Run backend tests and browser/static checks.

### Task 6: End-to-End Verification and Operational Guardrails

**Files:**
- Modify: `backend/stocks/tasks/QueueUpdateTask.py`
- Modify: `backend/stocks/tasks/maintenance_jobs.py`
- Modify: `backend/stocks/tests/test_queue_archive_integration.py`
- Modify: `docs/superpowers/specs/2026-10-24-csv-data-backup-merge-design.md` if implementation decisions need recording

- [ ] Add failing integration tests for queue completion not calling AKShare from archive code and for optional, throttled auto-archive.
- [ ] Implement only the configured hook, defaulting the automatic trigger off.
- [ ] Run Django system checks, all relevant backend tests, JavaScript syntax checks, and a clean diff review.
- [ ] Verify no unrelated deleted/modified files were altered by this implementation.
