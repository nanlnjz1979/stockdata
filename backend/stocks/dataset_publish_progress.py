"""Thread-safe progress snapshots for dataset publication runs."""

import copy
import json
import logging
import threading
import time
from datetime import datetime
from typing import Optional

from django.utils import timezone

from stocks.dataset_bundle import BUNDLE_DATASET_ID as COMPOSITE_DATASET_ID
from stocks.models import TaskRun

logger = logging.getLogger(__name__)

SCHEMA_VERSION = 1
PERSIST_INTERVAL_SECONDS = 0.15
STEP_STATUSES = {
    "pending", "running", "success", "warning",
    "skipped", "failed",
}
DATASET_RESULT_STATUSES = {
    "pending", "running", "published", "unchanged", "skipped",
    "blocked", "failed", "conflict",
}
SUMMARY_STATUSES = (
    "published", "unchanged", "skipped", "failed", "blocked", "conflict",
)
GLOBAL_STEPS = ("prepare", "structure_snapshot")
DATASET_STEPS = (
    "coverage", "version", "quality", "manifest", "helix_sync", "result",
)

DATASET_LABELS = {
    "cn-stock-daily": "A股日线",
    "cn-etf-daily": "ETF 日线",
    "cn-stock-dimensions": "股票基础维度",
    "cn-sw-industry": "申万行业",
    "cn-index-daily": "指数日线",
    "cn-stock-financials": "财务数据",
    COMPOSITE_DATASET_ID: "全部数据集",
}


def composite_progress_spec():
    """组合数据包作为本轮发布的第七个逻辑进度项。

    它只参与进度展示，不进入 ``AUTO_PUBLISH_DATASETS``：六个叶子仍各自走
    ClickHouse 质量门禁与 Manifest 发布，组合包在它们全部结束后才生成。
    """
    return {
        "dataset_id": COMPOSITE_DATASET_ID,
        "label": DATASET_LABELS[COMPOSITE_DATASET_ID],
        "kind": "composite",
        "capability": "backtest_composite",
    }


def _iso_now() -> str:
    return timezone.now().isoformat()


def _parse_iso(value: str) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return parsed


def _step(status="pending", message=""):
    return {
        "status": status,
        "startedAt": None,
        "stoppedAt": None,
        "message": message,
    }


class PublishProgressReporter:
    """Accumulate publication stages and persist one JSON snapshot per run."""

    def __init__(self, task_run_id, dataset_specs, *, persist=True):
        self.task_run_id = task_run_id
        self.persist = persist and task_run_id is not None
        self._lock = threading.RLock()
        self._last_persist_at = 0.0
        self._started_at = _iso_now()

        datasets = []
        for spec in dataset_specs:
            dataset_id = spec["dataset_id"]
            datasets.append({
                "datasetId": dataset_id,
                "label": spec.get("label") or DATASET_LABELS.get(
                    dataset_id, dataset_id,
                ),
                "status": "pending",
                "coverageStart": (
                    spec.get("coverage_start").isoformat()
                    if hasattr(spec.get("coverage_start"), "isoformat")
                    else spec.get("coverage_start")
                ),
                "coverageEnd": None,
                "version": None,
                "steps": {step: _step() for step in DATASET_STEPS},
                "error": None,
            })

        self._snapshot = {
            "schemaVersion": SCHEMA_VERSION,
            "kind": "dataset_publish",
            "overall": {
                "status": "queued",
                "stage": None,
                "message": "",
                "startedAt": self._started_at,
                "stoppedAt": None,
                "elapsedMs": 0,
                "estimatedTotalMs": None,
                "completedDatasets": 0,
                "totalDatasets": len(datasets),
                "completedSteps": 0,
                "totalSteps": len(GLOBAL_STEPS) + len(datasets) * len(DATASET_STEPS),
                "percent": 0,
            },
            "summary": {status: 0 for status in SUMMARY_STATUSES},
            "steps": {step: _step() for step in GLOBAL_STEPS},
            "datasets": datasets,
            "errors": [],
        }

    def _dataset(self, dataset_id):
        for dataset in self._snapshot["datasets"]:
            if dataset["datasetId"] == dataset_id:
                return dataset
        raise KeyError(f"unknown dataset: {dataset_id}")

    @staticmethod
    def _validate_step_status(status):
        if status not in STEP_STATUSES:
            raise ValueError(f"invalid progress status: {status}")

    @staticmethod
    def _validate_dataset_status(status):
        if status not in DATASET_RESULT_STATUSES:
            raise ValueError(f"invalid dataset status: {status}")

    def _refresh_totals_locked(self):
        overall = self._snapshot["overall"]
        if overall["status"] == "queued":
            overall["status"] = "running"

        global_steps = list(self._snapshot["steps"].values())
        dataset_steps = [
            step
            for dataset in self._snapshot["datasets"]
            for step in dataset["steps"].values()
        ]
        finished = {"success", "warning", "skipped", "failed"}
        completed_steps = sum(
            1 for step in global_steps + dataset_steps
            if step["status"] in finished
        )
        total_steps = overall["totalSteps"]
        if overall["stoppedAt"] and overall["status"] not in {"queued", "running"}:
            completed_steps = total_steps
        overall["completedSteps"] = completed_steps
        overall["completedDatasets"] = sum(
            1 for dataset in self._snapshot["datasets"]
            if dataset["status"] not in {"pending", "running"}
        )
        overall["percent"] = (
            round(completed_steps * 100 / total_steps)
            if total_steps else 0
        )

        started = _parse_iso(overall["startedAt"])
        stopped = _parse_iso(overall["stoppedAt"]) or timezone.now()
        if started is not None:
            started_is_aware = started.tzinfo is not None
            stopped_is_aware = stopped.tzinfo is not None
            if started_is_aware != stopped_is_aware:
                if started_is_aware:
                    started = timezone.make_naive(
                        started, timezone.get_current_timezone(),
                    )
                if stopped_is_aware:
                    stopped = timezone.make_naive(
                        stopped, timezone.get_current_timezone(),
                    )
            overall["elapsedMs"] = max(
                0, int((stopped - started).total_seconds() * 1000),
            )

        summary = {status: 0 for status in SUMMARY_STATUSES}
        for dataset in self._snapshot["datasets"]:
            status = dataset["status"]
            if status in summary:
                summary[status] += 1
        self._snapshot["summary"] = summary

    def _persist_locked(self, *, force=False):
        if not self.persist:
            return
        now = time.monotonic()
        if not force and now - self._last_persist_at < PERSIST_INTERVAL_SECONDS:
            return
        self._last_persist_at = now
        try:
            TaskRun.objects.filter(id=self.task_run_id).update(
                progress=json.dumps(
                    self._snapshot, ensure_ascii=False, separators=(",", ":"),
                ),
                progress_updated_at=timezone.now(),
            )
        except Exception as exc:
            logger.warning(
                "发布进度落库失败 run=%s: %s", self.task_run_id, exc,
            )

    def _prepare_change_locked(self):
        self._refresh_totals_locked()

    def start_global(self, step, message=""):
        self._validate_step_status("running")
        with self._lock:
            item = self._snapshot["steps"].setdefault(step, _step())
            item.update(
                status="running",
                startedAt=item.get("startedAt") or _iso_now(),
                stoppedAt=None,
                message=message,
            )
            self._snapshot["overall"].update(stage=step, message=message)
            self._prepare_change_locked()
            self._persist_locked()

    def finish_global(self, step, status="success", message="", detail=None):
        self._validate_step_status(status)
        with self._lock:
            item = self._snapshot["steps"].setdefault(step, _step())
            item.update(
                status=status,
                startedAt=item.get("startedAt") or _iso_now(),
                stoppedAt=_iso_now(),
                message=message or item.get("message", ""),
            )
            if isinstance(detail, dict):
                item["detail"] = copy.deepcopy(detail)
            if self._snapshot["overall"].get("stage") == step:
                self._snapshot["overall"]["message"] = message
            self._prepare_change_locked()
            self._persist_locked(force=True)

    def start_dataset(self, dataset_id, step, message=""):
        with self._lock:
            dataset = self._dataset(dataset_id)
            dataset["status"] = "running"
            item = dataset["steps"].setdefault(step, _step())
            item.update(
                status="running",
                startedAt=item.get("startedAt") or _iso_now(),
                stoppedAt=None,
                message=message,
            )
            self._snapshot["overall"].update(stage=step, message=message)
            self._prepare_change_locked()
            self._persist_locked()

    def finish_dataset(
        self,
        dataset_id,
        step,
        status="success",
        message="",
        detail=None,
        error=None,
    ):
        self._validate_step_status(status)
        with self._lock:
            dataset = self._dataset(dataset_id)
            item = dataset["steps"].setdefault(step, _step())
            item.update(
                status=status,
                startedAt=item.get("startedAt") or _iso_now(),
                stoppedAt=_iso_now(),
                message=message or item.get("message", ""),
            )
            if isinstance(detail, dict):
                item["detail"] = copy.deepcopy(detail)

            if isinstance(error, dict):
                safe_error = copy.deepcopy(error)
                safe_error["datasetId"] = dataset_id
                safe_error["stage"] = safe_error.get("stage") or step
                if safe_error.get("detail"):
                    safe_error["detail"] = str(safe_error["detail"])[:4000]
                dataset["error"] = safe_error
                self._snapshot["errors"].append(safe_error)

            if step == "result":
                result_status = (
                    (detail or {}).get("resultStatus")
                    or (detail or {}).get("status")
                    or status
                )
                self._validate_dataset_status(result_status)
                dataset["status"] = result_status
            elif status == "failed":
                dataset["status"] = "failed"

            self._snapshot["overall"].update(stage=step, message=message)
            self._prepare_change_locked()
            self._persist_locked(force=True)

    def set_dataset_version(self, dataset_id, **values):
        with self._lock:
            dataset = self._dataset(dataset_id)
            field_map = {
                "coverageEnd": "coverageEnd",
                "coverage_end": "coverageEnd",
                "version": "version",
                "label": "label",
            }
            for key, value in values.items():
                target = field_map.get(key)
                if target is None:
                    continue
                if hasattr(value, "isoformat"):
                    value = value.isoformat()
                dataset[target] = value
            self._persist_locked()

    def finish(self, status, message=""):
        with self._lock:
            overall = self._snapshot["overall"]
            overall.update(
                status=status,
                message=message,
                stoppedAt=overall.get("stoppedAt") or _iso_now(),
                completedSteps=overall["totalSteps"],
                percent=100,
            )
            self._refresh_totals_locked()
            overall.update(
                completedSteps=overall["totalSteps"],
                percent=100,
            )
            self._persist_locked(force=True)

    def snapshot(self):
        with self._lock:
            self._refresh_totals_locked()
            return copy.deepcopy(self._snapshot)
