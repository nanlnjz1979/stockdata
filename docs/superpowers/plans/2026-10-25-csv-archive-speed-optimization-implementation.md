# CSV Archive Speed Optimization Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make daily CSV archive jobs process only affected file keys, prevent progress reporting from aborting jobs, and avoid rewriting unchanged formal files.

**Architecture:** Full archive mode keeps the existing whole-table ClickHouse export and shadow-table flow. Delta mode snapshots only the pending/formal inputs that can have changed, exports matching ClickHouse keys with a filtered `FINAL` query, merges only those files, and loads only their delta. Commit compares the merged hash with the formal file before making rollback copies or atomic replacements.

**Tech Stack:** Python 3.9, Django 4.2, ClickHouse HTTP/native clients, unittest/Django `SimpleTestCase`, CSV streaming.

## Global Constraints

- Do not change the existing queue/download behavior.
- Preserve full-mode archive correctness and shadow-table behavior.
- Preserve source priority: `pending` > `clickhouse` > `formal`.
- Use atomic temporary-file replacement for writes.
- Treat zero, underflowed, non-finite, or unavailable rates as “no ETA”; progress reporting must never fail the archive job.
- Keep all edits scoped to archive modules and their tests.

---

### Task 1: Lock the regressions with failing tests

**Files:**
- Modify: `/Users/nan/git/stockdata/backend/stocks/tests/test_archive_progress.py`
- Modify: `/Users/nan/git/stockdata/backend/stocks/tests/test_csv_archive_clickhouse.py`
- Modify: `/Users/nan/git/stockdata/backend/stocks/tests/test_csv_archive.py`
- Modify: `/Users/nan/git/stockdata/backend/stocks/tests/test_archive_service.py`

**Interfaces:**
- Tests will define the required optional `file_keys` behavior for export and merge, and unchanged-file commit behavior.

- [ ] Add a progress test setting `_global_rate` to a positive subnormal value whose division by 60 underflows to zero; assert `_eta()` returns `None`.
- [ ] Add a query test asserting `build_export_query(spec, file_keys=["000001", "000002"])` contains a properly escaped `WHERE code IN (...)` clause.
- [ ] Add an export test passing `file_keys=["000001"]` and assert the request query contains the filter.
- [ ] Add a merge test with formal files for two codes and `file_keys=["000001"]`; assert only `000001.csv` is present in the merged manifest.
- [ ] Add a commit test where source and target have the same manifest hash; assert no rollback copy is created and the result reports one skipped file.
- [ ] Run the focused tests and confirm they fail for the missing behavior.

### Task 2: Make progress ETA numerically safe

**Files:**
- Modify: `/Users/nan/git/stockdata/backend/stocks/archive_progress.py`

**Interfaces:**
- `_eta()` continues returning seconds or `None`; no API shape change.

- [ ] Use a finite positive `rate_per_second` guard before division.
- [ ] Run `python manage.py test stocks.tests.test_archive_progress -v 2` and confirm the new regression passes.

### Task 3: Add filtered ClickHouse export and affected-file merge

**Files:**
- Modify: `/Users/nan/git/stockdata/backend/stocks/csv_archive_clickhouse.py`
- Modify: `/Users/nan/git/stockdata/backend/stocks/csv_archive.py`

**Interfaces:**
- `build_export_query(spec, database="default", file_keys=None) -> str`.
- `export_dataset(..., file_keys=None) -> dict`.
- `merge_dataset(..., file_keys=None) -> dict`.

- [ ] Add escaped `IN` filtering to the export SQL while retaining `FINAL`, stable ordering, and `max_threads = 1`.
- [ ] Pass `file_keys` through `export_dataset` without changing unfiltered full-mode behavior.
- [ ] Filter source file enumeration and final grouped filenames in `merge_dataset` when `file_keys` is provided.
- [ ] Increase delta comparison batches from 100 to 500 while keeping the same row-level comparison semantics.
- [ ] Run focused ClickHouse and CSV archive tests.

### Task 4: Route delta jobs through affected-file mode

**Files:**
- Modify: `/Users/nan/git/stockdata/backend/stocks/archive_service.py`
- Modify: `/Users/nan/git/stockdata/backend/views/data_archive_api.py`

**Interfaces:**
- `prepare_archive_dataset(..., file_keys=None, pending_snapshot=None, pending_snapshot_dir=None) -> dict`.
- Delta jobs use pending file keys for append datasets and all formal file keys for one-directory datasets; full jobs keep the existing call path.

- [ ] Snapshot delta inputs before the ClickHouse export so the source cannot change during the job.
- [ ] Skip a delta dataset when its append directory has no pending CSV files.
- [ ] Export only affected ClickHouse file keys and merge only those keys.
- [ ] Keep one-directory datasets correct by treating their formal CSV files as affected inputs.
- [ ] Update preflight file estimates for delta jobs to count affected input files rather than every formal file.
- [ ] Run archive API/service tests and a small end-to-end temporary-directory archive flow.

### Task 5: Avoid unchanged file copies and verify the complete change

**Files:**
- Modify: `/Users/nan/git/stockdata/backend/stocks/archive_service.py`
- Modify: `/Users/nan/git/stockdata/backend/stocks/tests/test_archive_service.py`

**Interfaces:**
- `commit_merged_files` returns `skipped_files` in addition to existing replacement fields.

- [ ] Compare the manifest output hash with the formal file hash before rollback/copy.
- [ ] Skip identical files and report them through progress callbacks as processed items.
- [ ] Preserve rollback on changed existing files and cleanup behavior on failure.
- [ ] Run all archive tests, Django system checks, migration checks, and JavaScript syntax checks.
- [ ] Inspect the final diff and report any unrelated pre-existing changes without modifying them.
