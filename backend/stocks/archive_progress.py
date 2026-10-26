"""Durable progress and heartbeat reporting for CSV archive workers."""

import logging
import math
import threading
from collections import deque
from datetime import timedelta
from typing import Callable, Optional

from django.db import close_old_connections
from django.utils import timezone

from stocks.tasks.tasksOrm import _WRITE_LOCK


logger = logging.getLogger(__name__)
class ArchiveProgressReporter:
    """Persist throttled archive progress while a worker remains alive.

    The reporter deliberately owns no ClickHouse connection.  Its heartbeat
    thread only updates the Django job row, so a synchronous ClickHouse POST
    cannot make the UI look idle for longer than the heartbeat interval.
    """

    def __init__(
        self,
        job_id: str,
        estimated_total_files: int = 0,
        now_fn: Optional[Callable] = None,
        heartbeat_interval: float = 5.0,
    ):
        self.job_id = job_id
        self.now_fn = now_fn or timezone.now
        self.heartbeat_interval = float(heartbeat_interval)
        self.estimated_total_files = max(0, int(estimated_total_files or 0))
        self.processed_files = 0
        self.status = "queued"
        self.phase = "queued"
        self.dataset_id = ""
        self.current_file = ""
        self.current_item_index = 0
        self.current_item_total = 0
        self.phase_rate_unit = "files"
        self._phase_started_at = self.now_fn()
        self._last_progress_write = None
        self._last_progress_index = 0
        self._last_progress_processed = 0
        self._global_samples = deque()
        self._phase_samples = deque()
        self._global_rate = None
        self._phase_rate = None
        self._stop = threading.Event()
        self._thread = None
        self._last_persistence_error = None

        # Pick up monotonic counters when a reporter is attached to an
        # existing queued/retried row.  Failure to read the row must not stop
        # the archive worker; the first progress write will repair the values.
        try:
            from stocks.models import DataArchiveJob
            existing = DataArchiveJob.objects.filter(job_id=job_id).values(
                "processed_files", "estimated_total_files"
            ).first()
            if existing:
                self.processed_files = int(existing.get("processed_files") or 0)
                self.estimated_total_files = max(
                    self.estimated_total_files,
                    int(existing.get("estimated_total_files") or 0),
                )
        except Exception:
            logger.debug("读取归档任务初始进度失败 job=%s", job_id, exc_info=True)

    def __enter__(self):
        self._record_sample(self.now_fn(), self.processed_files, self.current_item_index)
        self.heartbeat()
        self._thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"csv-archive-heartbeat-{self.job_id[:8]}",
            daemon=True,
        )
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=min(max(self.heartbeat_interval, 0.1), 1.0))
        close_old_connections()
        return False

    def _heartbeat_loop(self):
        close_old_connections()
        try:
            while not self._stop.wait(self.heartbeat_interval):
                self.heartbeat()
        finally:
            close_old_connections()

    def _record_sample(self, now, processed, phase_index):
        self._global_samples.append((now, processed))
        self._phase_samples.append((now, phase_index))
        cutoff = now - timedelta(seconds=60)
        while self._global_samples and self._global_samples[0][0] < cutoff:
            self._global_samples.popleft()
        while self._phase_samples and self._phase_samples[0][0] < cutoff:
            self._phase_samples.popleft()

    @staticmethod
    def _rate(samples):
        if len(samples) < 2:
            return None
        elapsed = (samples[-1][0] - samples[0][0]).total_seconds()
        if elapsed < 10:
            return None
        delta = samples[-1][1] - samples[0][1]
        return max(0.0, delta / (elapsed / 60.0))

    @staticmethod
    def _ewma(previous, raw):
        if raw is None:
            return None
        if previous is None:
            return raw
        return (0.3 * raw) + (0.7 * previous)

    def _calculate_rates(self):
        self._global_rate = self._ewma(self._global_rate, self._rate(self._global_samples))
        self._phase_rate = self._ewma(self._phase_rate, self._rate(self._phase_samples))

    def _eta(self):
        remaining = self.estimated_total_files - self.processed_files
        if remaining <= 0 or not self._global_rate or self._global_rate <= 0:
            return None
        rate_per_second = float(self._global_rate) / 60.0
        if not math.isfinite(rate_per_second) or rate_per_second <= 0:
            return None
        eta = remaining / rate_per_second
        return eta if math.isfinite(eta) else None

    def _persist(self, fields):
        try:
            from views.data_archive_api import _update_job
            with _WRITE_LOCK:
                _update_job(self.job_id, **fields)
        except Exception as exc:
            # Progress is observability.  It must never make the data job fail.
            now = self.now_fn()
            if (
                self._last_persistence_error is None
                or (now - self._last_persistence_error).total_seconds() >= 60
            ):
                logger.warning("归档任务进度写入失败 job=%s: %s", self.job_id, exc)
                self._last_persistence_error = now

    def heartbeat(self):
        self._persist({"last_heartbeat_at": self.now_fn()})

    def set_totals(self, estimated_total_files=None, total_files=None):
        if estimated_total_files is not None:
            self.estimated_total_files = max(
                self.estimated_total_files,
                max(0, int(estimated_total_files or 0)),
            )
        fields = {"estimated_total_files": self.estimated_total_files}
        if total_files is not None:
            fields["total_files"] = max(0, int(total_files or 0))
        self._persist(fields)

    def stage(
        self,
        status,
        phase,
        dataset_id="",
        current_file="",
        item_total=0,
        item_index=0,
        unit="files",
    ):
        now = self.now_fn()
        self.status = status
        self.phase = phase
        self.dataset_id = dataset_id or ""
        self.current_file = current_file or ""
        self.current_item_total = max(0, int(item_total or 0))
        self.current_item_index = max(0, int(item_index or 0))
        self.phase_rate_unit = unit or "files"
        self._phase_started_at = now
        self._phase_samples.clear()
        self._phase_rate = None
        self._record_sample(now, self.processed_files, self.current_item_index)
        self._write_progress(now, force=True)

    def advance(self, delta=1, current_file=None, item_index=None, item_total=None, force=False):
        now = self.now_fn()
        if item_index is None:
            self.current_item_index += max(0, int(delta or 0))
        else:
            self.current_item_index = max(0, int(item_index or 0))
        if current_file is not None:
            self.current_file = current_file or ""
        if item_total is not None:
            self.current_item_total = max(0, int(item_total or 0))
        self._record_sample(now, self.processed_files, self.current_item_index)
        self._write_progress(now, force=force)

    def finish_files(self, count):
        now = self.now_fn()
        self.processed_files = max(self.processed_files, self.processed_files + max(0, int(count or 0)))
        self._record_sample(now, self.processed_files, self.current_item_index)
        self._write_progress(now, force=False)

    def _write_progress(self, now, force=False):
        self._calculate_rates()
        changed_units = max(
            self.current_item_index - self._last_progress_index,
            self.processed_files - self._last_progress_processed,
        )
        due_to_time = (
            self._last_progress_write is None
            or (now - self._last_progress_write).total_seconds() >= 2
        )
        if not force and not due_to_time and changed_units < 50:
            return
        self._last_progress_write = now
        self._last_progress_index = self.current_item_index
        self._last_progress_processed = self.processed_files
        self._persist({
            "status": self.status,
            "phase": self.phase,
            "current_dataset_id": self.dataset_id,
            "current_file": self.current_file,
            "current_item_index": self.current_item_index,
            "current_item_total": self.current_item_total,
            "processed_files": self.processed_files,
            "estimated_total_files": self.estimated_total_files,
            "phase_started_at": self._phase_started_at,
            "progress_updated_at": now,
            "progress_rate": self._global_rate,
            "phase_rate": self._phase_rate,
            "phase_rate_unit": self.phase_rate_unit,
            "eta_seconds": self._eta(),
        })

    def finish(self, status="completed", phase="completed", total_files=None):
        now = self.now_fn()
        if total_files is not None:
            self.estimated_total_files = max(self.estimated_total_files, int(total_files or 0))
        fields = {
            "status": status,
            "phase": phase,
            "processed_files": self.processed_files,
            "estimated_total_files": self.estimated_total_files,
            "progress_updated_at": now,
            "progress_rate": None,
            "phase_rate": None,
            "eta_seconds": None,
            "ended_at": now,
        }
        if total_files is not None:
            fields["total_files"] = int(total_files)
        self._persist(fields)
