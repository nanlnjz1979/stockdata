"""Durable API and worker for CSV data archive jobs."""

import json
import logging
import shutil
import threading
import uuid
from datetime import datetime
from pathlib import Path

from django.conf import settings
from django.http import JsonResponse
from django.utils import timezone
from django.db.models import Q
from rest_framework.views import APIView

from stocks.archive_service import (
    clear_snapshotted_pending,
    commit_merged_files,
    prepare_archive_dataset,
)
from stocks.csv_archive import DATASET_REGISTRY, get_dataset_spec, snapshot_pending_directory
from stocks.csv_archive_clickhouse import (
    export_dataset,
    load_delta_dataset,
    load_shadow_dataset,
)
from stocks.archive_progress import ArchiveProgressReporter
from stocks.models import DataArchiveJob

logger = logging.getLogger(__name__)

ACTIVE_STATUSES = {
    DataArchiveJob.STATUS_QUEUED,
    DataArchiveJob.STATUS_EXPORTING,
    DataArchiveJob.STATUS_MERGING,
    DataArchiveJob.STATUS_VALIDATING,
    DataArchiveJob.STATUS_LOADING_DELTA,
    DataArchiveJob.STATUS_LOADING_SHADOW,
    DataArchiveJob.STATUS_COMMITTING_FILES,
    DataArchiveJob.STATUS_COMMITTING_CLICKHOUSE,
}

COMMIT_STATUSES = {
    DataArchiveJob.STATUS_COMMITTING_FILES,
    DataArchiveJob.STATUS_COMMITTING_CLICKHOUSE,
}

COMMIT_RECOVERY_MESSAGE = "服务重启时归档任务处于提交阶段，结果状态无法确认，请执行恢复检查"
RESTART_FAILURE_MESSAGE = "服务重启导致归档任务中断，任务可重试"

# 连接类异常的判定关键字。导出查询会把整份 code 列表拼进 URL，requests 抛出的
# 异常消息里因此带着上万字符的查询串，原样落库会让页面糊成一片。
CONNECTION_ERROR_MARKERS = (
    "max retries exceeded",
    "connection reset",
    "connection refused",
    "connection aborted",
    "failed to connect",
    "code: 210",
    "timed out",
)
ERROR_MESSAGE_LIMIT = 300


def _job_error_message(exc, dataset_id=""):
    """把底层异常压成一句可读的话，细节留给后端日志。

    连接不上 ClickHouse 时只保留结论和主机端口；其余异常按长度截断。
    """
    text = str(exc or "").strip()
    lowered = text.lower()
    if isinstance(exc, (ConnectionError, TimeoutError)) or any(
        marker in lowered for marker in CONNECTION_ERROR_MARKERS
    ):
        host, port = "localhost", (9000 if "9000" in text else 8123)
        try:
            from global_config.file_config import FileConfig

            config = FileConfig.get("database", {}) or {}
            host = config.get("host", host)
            if port == 8123:
                port = config.get("httpport", port)
        except Exception:
            logger.debug("读取 ClickHouse 连接配置失败", exc_info=True)
        prefix = f"{dataset_id} " if dataset_id else ""
        return (
            f"{prefix}无法连接 ClickHouse（{host}:{port}），请确认服务已运行。"
            f"原始异常：{type(exc).__name__}"
        )
    if len(text) > ERROR_MESSAGE_LIMIT:
        return text[:ERROR_MESSAGE_LIMIT].rstrip() + "…"
    return text


def recover_archive_jobs():
    """Mark archive jobs left active by a process restart.

    Commit-phase jobs retain their ambiguous state for manual recovery. Other
    active jobs are safe to retry from the beginning, so they become ordinary
    failed jobs with a durable restart explanation.
    """
    interrupted_commit = DataArchiveJob.objects.filter(
        status__in=ACTIVE_STATUSES,
    ).filter(
        Q(status__in=COMMIT_STATUSES) | Q(phase=DataArchiveJob.PHASE_COMMITTING)
    )
    needs_recovery = interrupted_commit.update(
        status=DataArchiveJob.STATUS_NEEDS_RECOVERY,
        error_message=COMMIT_RECOVERY_MESSAGE,
        ended_at=None,
    )

    retryable = DataArchiveJob.objects.filter(status__in=ACTIVE_STATUSES).exclude(
        Q(status__in=COMMIT_STATUSES) | Q(phase=DataArchiveJob.PHASE_COMMITTING)
    )
    failed = retryable.update(
        status=DataArchiveJob.STATUS_FAILED,
        error_message=RESTART_FAILURE_MESSAGE,
        ended_at=timezone.now(),
    )

    if needs_recovery or failed:
        logger.warning(
            "归档任务启动恢复完成 needs_recovery=%s failed=%s",
            needs_recovery,
            failed,
        )
        try:
            from stocks.notifications import send_alert
            send_alert(
                "CSV 归档任务需要处理",
                f"服务重启后发现 {needs_recovery} 个待恢复、{failed} 个可重试归档任务",
                level="warning",
                extra={"needs_recovery": needs_recovery, "failed": failed},
            )
        except Exception:
            logger.exception("发送归档恢复告警失败")
    return {"needs_recovery": needs_recovery, "failed": failed}


def _archive_root() -> Path:
    root = Path(settings.BASE_DIR) / "data" / "backup_exports"
    root.mkdir(parents=True, exist_ok=True)
    return root


def _archive_disk_preflight(dataset_ids, mode):
    """Reject jobs that cannot hold their local export/merge workspace.

    The estimate intentionally errs high: a delta job needs an exported source
    plus merged output, while a full job also needs rollback material. ClickHouse
    free space is checked by its own service; this guard only protects the local
    filesystem from starting an obviously impossible job.
    """
    source_bytes = 0
    source_files = set()
    base = Path(settings.BASE_DIR)
    for dataset_id in dataset_ids:
        spec = get_dataset_spec(dataset_id)
        formal_dir = base / spec.formal_dir
        pending_dir = base / spec.pending_dir
        try:
            same_directory = formal_dir.resolve() == pending_dir.resolve()
        except OSError:
            same_directory = formal_dir.absolute() == pending_dir.absolute()
        if mode == DataArchiveJob.MODE_DELTA:
            relative_dirs = {spec.formal_dir if same_directory else spec.pending_dir}
        else:
            relative_dirs = {spec.formal_dir, spec.pending_dir}
        for relative_dir in relative_dirs:
            directory = base / relative_dir
            if not directory.is_dir():
                continue
            for path in directory.iterdir():
                if path.is_file() and path.suffix.lower() == '.csv' and path.name.lower() != 'all.csv':
                    try:
                        source_bytes += path.stat().st_size
                        source_files.add(path.resolve())
                    except OSError:
                        continue

    multiplier = 3 if mode == DataArchiveJob.MODE_FULL else 2
    required = max(64 * 1024 * 1024, source_bytes * multiplier)
    free = shutil.disk_usage(_archive_root()).free
    if free < required:
        raise RuntimeError(
            f'归档工作区磁盘空间不足：至少需要约 {required} 字节，当前可用 {free} 字节'
        )
    return {
        'required_bytes': required,
        'free_bytes': free,
        'source_bytes': source_bytes,
        'estimated_file_count': len(source_files),
    }


def _dataset_paths(spec):
    base = Path(settings.BASE_DIR)
    return base / spec.formal_dir, base / spec.pending_dir


def _csv_file_keys(directory):
    path = Path(directory)
    if not path.is_dir():
        return []
    return sorted(
        item.stem
        for item in path.iterdir()
        if item.is_file() and item.suffix.lower() == ".csv" and item.name.lower() != "all.csv"
    )


def _same_directory(left, right):
    try:
        return Path(left).resolve() == Path(right).resolve()
    except OSError:
        return Path(left).absolute() == Path(right).absolute()


def _dataset_payload(spec):
    return {
        "dataset_id": spec.dataset_id,
        "table_name": spec.table_name,
        "label": spec.label,
        "formal_dir": spec.formal_dir,
        "pending_dir": spec.pending_dir,
        "file_key_columns": list(spec.file_key_columns),
        "business_key_columns": list(spec.business_key_columns),
        "columns": list(spec.columns),
        "date_column": spec.date_column,
    }


def _job_payload(job):
    try:
        datasets = json.loads(job.dataset_ids or "[]")
    except json.JSONDecodeError:
        datasets = []
    return {
        "job_id": job.job_id,
        "kind": job.kind,
        "dataset_ids": datasets,
        "mode": job.mode,
        "status": job.status,
        "phase": job.phase,
        "manifest_path": job.manifest_path,
        "total_files": job.total_files,
        "completed_files": job.completed_files,
        "processed_files": job.processed_files,
        "estimated_total_files": job.estimated_total_files,
        "current_dataset_id": job.current_dataset_id,
        "current_file": job.current_file,
        "current_item_index": job.current_item_index,
        "current_item_total": job.current_item_total,
        "phase_started_at": job.phase_started_at.isoformat() if job.phase_started_at else None,
        "last_heartbeat_at": job.last_heartbeat_at.isoformat() if job.last_heartbeat_at else None,
        "progress_updated_at": job.progress_updated_at.isoformat() if job.progress_updated_at else None,
        "progress_rate": job.progress_rate,
        "phase_rate": job.phase_rate,
        "phase_rate_unit": job.phase_rate_unit,
        "eta_seconds": job.eta_seconds,
        "input_rows": job.input_rows,
        "merged_rows": job.merged_rows,
        "loaded_rows": job.loaded_rows,
        "duplicate_rows": job.duplicate_rows,
        "conflict_rows": job.conflict_rows,
        "error_message": job.error_message,
        "retry_of": job.retry_of,
        "created_at": job.created_at.isoformat() if job.created_at else None,
        "started_at": job.started_at.isoformat() if job.started_at else None,
        "ended_at": job.ended_at.isoformat() if job.ended_at else None,
    }


def _update_job(job_id, **fields):
    allowed = {
        "status", "phase", "manifest_path", "total_files", "completed_files",
        "processed_files", "estimated_total_files", "current_dataset_id", "current_file",
        "current_item_index", "current_item_total", "phase_started_at", "last_heartbeat_at",
        "progress_updated_at", "progress_rate", "phase_rate", "phase_rate_unit", "eta_seconds",
        "input_rows", "merged_rows", "loaded_rows", "duplicate_rows", "conflict_rows",
        "error_message", "started_at", "ended_at",
    }
    values = {key: value for key, value in fields.items() if key in allowed}
    if values:
        DataArchiveJob.objects.filter(job_id=job_id).update(**values)


def _find_active_dataset_conflict(dataset_ids):
    requested = set(dataset_ids)
    for active in DataArchiveJob.objects.filter(status__in=ACTIVE_STATUSES):
        try:
            active_ids = set(json.loads(active.dataset_ids or "[]"))
        except json.JSONDecodeError:
            active_ids = set()
        overlap = requested.intersection(active_ids)
        if overlap:
            return active, sorted(overlap)
    return None, []


def _build_importer(table_name=None):
    from views.restore_import import (
        import_csv_to_database,
        import_csv_to_database_partitioned,
    )

    if table_name == "fq_factor":
        def importer(**kwargs):
            kwargs.pop("partition_by", None)
            kwargs.pop("delimiter", None)
            kwargs.pop("force_header", None)
            kwargs.pop("atomic", None)
            return import_csv_to_database_partitioned(
                partition_column="code",
                batch_partition_limit=500,
                **kwargs,
            )

        return importer

    return import_csv_to_database


def _archive_progress_event(reporter, **event):
    """Translate pipeline callback events into durable reporter updates."""
    reporter.advance(
        delta=0,
        current_file=event.get("current_file"),
        item_index=event.get("item_index"),
        item_total=event.get("item_total"),
    )
    if event.get("event") == "merge_file":
        reporter.finish_files(1)


def _run_archive_job(job_id: str):
    from db.db_pool import get_conn, put_conn
    from views.restore_rows import _get_restore_schema

    job = DataArchiveJob.objects.get(job_id=job_id)
    root = _archive_root() / job_id
    root.mkdir(parents=True, exist_ok=True)
    manifest = {
        "schema_version": 1,
        "job_id": job_id,
        "mode": job.mode,
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "datasets": {},
    }
    progress = ArchiveProgressReporter(
        job_id,
        estimated_total_files=job.estimated_total_files,
    )
    progress.__enter__()
    _update_job(
        job_id,
        status=DataArchiveJob.STATUS_EXPORTING,
        phase=DataArchiveJob.PHASE_EXPORTING,
        started_at=timezone.now(),
        manifest_path=str(root / "manifest.json"),
    )

    try:
        dataset_ids = json.loads(job.dataset_ids or "[]")
        total_files = completed_files = input_rows = merged_rows = loaded_rows = 0
        duplicate_rows = conflict_rows = 0
        for dataset_id in dataset_ids:
            spec = get_dataset_spec(dataset_id)
            formal_dir, pending_dir = _dataset_paths(spec)
            dataset_root = root / dataset_id
            clickhouse_dir = dataset_root / "source" / "clickhouse" / dataset_id
            delta_file_keys = None
            pending_snapshot = None
            pending_snapshot_dir = None
            progress.stage(
                DataArchiveJob.STATUS_EXPORTING,
                DataArchiveJob.PHASE_EXPORTING,
                dataset_id=dataset_id,
                item_total=0,
                unit="rows",
            )
            _update_job(job_id, status=DataArchiveJob.STATUS_EXPORTING, phase=DataArchiveJob.PHASE_EXPORTING)
            if job.mode == DataArchiveJob.MODE_DELTA:
                if _same_directory(formal_dir, pending_dir):
                    delta_file_keys = _csv_file_keys(formal_dir)
                else:
                    pending_snapshot_dir = (
                        dataset_root / "source" / "local-pending" / dataset_id
                    )
                    pending_snapshot = snapshot_pending_directory(
                        pending_dir,
                        pending_snapshot_dir,
                        progress_callback=lambda **event: _archive_progress_event(progress, **event),
                    )
                    delta_file_keys = sorted(
                        Path(item["name"]).stem
                        for item in pending_snapshot
                        if item.get("name")
                    )
                if not delta_file_keys:
                    logger.info("CSV 增量归档跳过无变化数据集 dataset=%s", dataset_id)
                    continue

            # Index component files historically used descriptive filenames and
            # are small enough that their full export remains the safer path.
            export_file_keys = (
                None if spec.dataset_id == "stock_index" else delta_file_keys
            )
            merge_file_keys = (
                None if spec.dataset_id == "stock_index" else delta_file_keys
            )
            export_dataset(
                spec,
                clickhouse_dir,
                progress_callback=lambda **event: _archive_progress_event(progress, **event),
                file_keys=export_file_keys,
            )

            progress.stage(
                DataArchiveJob.STATUS_MERGING,
                DataArchiveJob.PHASE_MERGING,
                dataset_id=dataset_id,
                item_total=0,
                unit="files",
            )
            _update_job(job_id, status=DataArchiveJob.STATUS_MERGING, phase=DataArchiveJob.PHASE_MERGING)
            prepared = prepare_archive_dataset(
                dataset_id,
                formal_dir,
                pending_dir,
                clickhouse_dir,
                dataset_root,
                progress_callback=lambda **event: _archive_progress_event(progress, **event),
                file_keys=merge_file_keys,
                pending_snapshot=pending_snapshot,
                pending_snapshot_dir=pending_snapshot_dir,
            )
            dataset_manifest = prepared["manifest"]["datasets"][dataset_id]
            manifest["datasets"][dataset_id] = dataset_manifest
            summary = dataset_manifest["summary"]
            total_files += int(summary["file_count"])
            input_rows += int(summary["input_rows"])
            merged_rows += int(summary["output_rows"])
            duplicate_rows += int(summary["duplicate_rows"])
            conflict_rows += int(summary["conflict_rows"])
            _update_job(
                job_id,
                total_files=total_files,
                completed_files=completed_files,
                input_rows=input_rows,
                merged_rows=merged_rows,
                duplicate_rows=duplicate_rows,
                conflict_rows=conflict_rows,
            )

            conn = get_conn()
            try:
                importer = _build_importer(spec.table_name)
                schema, _timestamp = _get_restore_schema(spec.table_name)
                if job.mode == DataArchiveJob.MODE_FULL:
                    progress.stage(
                        DataArchiveJob.STATUS_LOADING_SHADOW,
                        DataArchiveJob.PHASE_LOADING,
                        dataset_id=dataset_id,
                        item_total=int(summary["file_count"]),
                        unit="files",
                    )
                    _update_job(job_id, status=DataArchiveJob.STATUS_LOADING_SHADOW, phase=DataArchiveJob.PHASE_LOADING)
                    loaded = load_shadow_dataset(
                        spec,
                        {"job_id": job_id, "datasets": {dataset_id: dataset_manifest}},
                        dataset_root,
                        conn,
                        importer,
                        schema,
                        progress_callback=lambda **event: _archive_progress_event(progress, **event),
                    )
                else:
                    progress.stage(
                        DataArchiveJob.STATUS_LOADING_DELTA,
                        DataArchiveJob.PHASE_LOADING,
                        dataset_id=dataset_id,
                        item_total=int(summary["file_count"]),
                        unit="files",
                    )
                    _update_job(job_id, status=DataArchiveJob.STATUS_LOADING_DELTA, phase=DataArchiveJob.PHASE_LOADING)
                    loaded = load_delta_dataset(
                        spec,
                        {"job_id": job_id, "datasets": {dataset_id: dataset_manifest}},
                        dataset_root,
                        conn,
                        importer,
                        schema,
                        progress_callback=lambda **event: _archive_progress_event(progress, **event),
                    )
            finally:
                put_conn(conn)

            progress.stage(
                DataArchiveJob.STATUS_COMMITTING_FILES,
                DataArchiveJob.PHASE_COMMITTING,
                dataset_id=dataset_id,
                item_total=int(summary["file_count"]),
                unit="files",
            )
            _update_job(job_id, status=DataArchiveJob.STATUS_COMMITTING_FILES, phase=DataArchiveJob.PHASE_COMMITTING)
            commit_merged_files(
                dataset_id,
                prepared["manifest"],
                dataset_root,
                formal_dir,
                progress_callback=lambda **event: _archive_progress_event(progress, **event),
            )
            cleared = clear_snapshotted_pending(
                pending_dir,
                prepared["pending_snapshot"],
                progress_callback=lambda **event: _archive_progress_event(progress, **event),
            )
            loaded_rows += int(loaded.get("rows") or 0)
            completed_files += int(summary["file_count"])
            _update_job(
                job_id,
                completed_files=completed_files,
                loaded_rows=loaded_rows,
            )

        manifest_path = root / "manifest.json"
        manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        progress.processed_files = max(progress.processed_files, total_files)
        progress.finish(
            status=DataArchiveJob.STATUS_COMPLETED,
            phase=DataArchiveJob.PHASE_COMPLETED,
            total_files=total_files,
        )
        _update_job(
            job_id,
            status=DataArchiveJob.STATUS_COMPLETED,
            phase=DataArchiveJob.PHASE_COMPLETED,
            manifest_path=str(manifest_path),
            total_files=total_files,
            completed_files=completed_files,
            input_rows=input_rows,
            merged_rows=merged_rows,
            loaded_rows=loaded_rows,
            duplicate_rows=duplicate_rows,
            conflict_rows=conflict_rows,
            progress_rate=None,
            phase_rate=None,
            eta_seconds=None,
            ended_at=timezone.now(),
        )
    except Exception as exc:
        logger.exception("CSV 归档任务失败 job=%s", job_id)
        message = _job_error_message(exc, progress.dataset_id)
        try:
            from stocks.notifications import send_alert
            send_alert(
                "CSV 归档任务失败",
                f"job={job_id}：{message}",
                level="error",
                extra={"job_id": job_id},
            )
        except Exception:
            logger.exception("发送归档失败告警失败 job=%s", job_id)
        current_phase = (
            DataArchiveJob.objects.filter(job_id=job_id)
            .values_list("phase", flat=True)
            .first()
        ) or DataArchiveJob.PHASE_QUEUED
        progress.finish(status=DataArchiveJob.STATUS_FAILED, phase=current_phase)
        _update_job(
            job_id,
            status=DataArchiveJob.STATUS_FAILED,
            phase=current_phase,
            progress_rate=None,
            phase_rate=None,
            eta_seconds=None,
            error_message=message,
            ended_at=timezone.now(),
        )
    finally:
        progress.__exit__(None, None, None)


def _launch_archive_job(job_id: str):
    threading.Thread(
        target=_run_archive_job,
        args=(job_id,),
        daemon=True,
        name=f"csv-archive-{job_id[:8]}",
    ).start()


def _remove_job_workspace(job_id: str) -> bool:
    """删任务记录时一并清掉工作目录。

    每个任务在 backup_exports/<job_id>/ 下留着自己的导出、合并、回滚副本，
    只删数据库行会把这些目录变成无人认领的垃圾。
    """
    workspace = _archive_root() / job_id
    try:
        if workspace.is_dir():
            shutil.rmtree(workspace)
            return True
    except OSError:
        logger.warning("清理归档工作目录失败 job=%s", job_id, exc_info=True)
    return False


class ArchiveDatasetListView(APIView):
    def get(self, request):
        return JsonResponse({
            "success": True,
            "items": [_dataset_payload(spec) for spec in DATASET_REGISTRY.values()],
        })


class ArchiveJobListCreateView(APIView):
    def get(self, request):
        limit = min(max(int(request.GET.get("limit", 30)), 1), 100)
        jobs = DataArchiveJob.objects.order_by("-created_at")[:limit]
        return JsonResponse({"success": True, "items": [_job_payload(job) for job in jobs]})

    def post(self, request):
        try:
            payload = json.loads(request.body or b"{}")
        except json.JSONDecodeError:
            return JsonResponse({"success": False, "message": "无效的JSON请求体"}, status=400)
        dataset_ids = payload.get("dataset_ids") or list(DATASET_REGISTRY)
        mode = payload.get("mode") or DataArchiveJob.MODE_DELTA
        if mode not in (DataArchiveJob.MODE_DELTA, DataArchiveJob.MODE_FULL):
            return JsonResponse({"success": False, "message": "不支持的归档模式"}, status=400)
        if not isinstance(dataset_ids, list) or not dataset_ids:
            return JsonResponse({"success": False, "message": "dataset_ids 必须是非空数组"}, status=400)
        dataset_ids = list(dict.fromkeys(str(item) for item in dataset_ids))
        unknown = [item for item in dataset_ids if item not in DATASET_REGISTRY]
        if unknown:
            return JsonResponse({"success": False, "message": f"不支持的数据集: {', '.join(unknown)}"}, status=400)

        try:
            preflight = _archive_disk_preflight(dataset_ids, mode)
        except RuntimeError as exc:
            return JsonResponse({"success": False, "message": str(exc)}, status=507)

        active, overlap = _find_active_dataset_conflict(dataset_ids)
        if active:
            return JsonResponse({
                "success": False,
                "message": f"数据集正在归档: {', '.join(overlap)}",
                "job_id": active.job_id,
            }, status=409)

        job_id = uuid.uuid4().hex
        job = DataArchiveJob.objects.create(
            job_id=job_id,
            dataset_ids=json.dumps(dataset_ids, ensure_ascii=False),
            mode=mode,
            status=DataArchiveJob.STATUS_QUEUED,
            phase=DataArchiveJob.PHASE_QUEUED,
            total_files=preflight['estimated_file_count'],
            estimated_total_files=preflight['estimated_file_count'],
            processed_files=0,
        )
        _launch_archive_job(job_id)
        return JsonResponse({"success": True, "job": _job_payload(job)}, status=202)


class ArchiveJobDetailView(APIView):
    def get(self, request, job_id):
        try:
            job = DataArchiveJob.objects.get(job_id=job_id)
        except DataArchiveJob.DoesNotExist:
            return JsonResponse({"success": False, "message": "任务不存在"}, status=404)
        return JsonResponse({"success": True, "job": _job_payload(job)})

    def delete(self, request, job_id):
        """删除一条已结束的任务记录，连同它的工作目录。"""
        try:
            job = DataArchiveJob.objects.get(job_id=job_id)
        except DataArchiveJob.DoesNotExist:
            return JsonResponse({"success": False, "message": "任务不存在"}, status=404)
        if job.status in ACTIVE_STATUSES:
            return JsonResponse(
                {"success": False, "message": "任务正在运行，结束后才能删除"},
                status=409,
            )
        removed = _remove_job_workspace(job_id)
        job.delete()
        return JsonResponse({"success": True, "workspace_removed": removed})


class ArchiveJobCleanupView(APIView):
    """清理已结束的任务记录，避免列表长期堆积。

    只清 completed / failed 一类的终态；运行中的任务和待恢复任务不动——
    后者还需要人工判断现场。
    """

    def post(self, request):
        excluded = ACTIVE_STATUSES | {DataArchiveJob.STATUS_NEEDS_RECOVERY}
        stale = list(
            DataArchiveJob.objects.exclude(status__in=excluded).values_list("job_id", flat=True)
        )
        for job_id in stale:
            _remove_job_workspace(job_id)
        deleted = 0
        if stale:
            deleted, _ = DataArchiveJob.objects.filter(job_id__in=stale).delete()
        return JsonResponse({"success": True, "deleted": len(stale), "rows": deleted})


class ArchiveJobManifestView(APIView):
    def get(self, request, job_id):
        try:
            job = DataArchiveJob.objects.get(job_id=job_id)
        except DataArchiveJob.DoesNotExist:
            return JsonResponse({"success": False, "message": "任务不存在"}, status=404)
        if not job.manifest_path or not Path(job.manifest_path).is_file():
            return JsonResponse({"success": False, "message": "manifest 尚未生成"}, status=404)
        try:
            return JsonResponse(json.loads(Path(job.manifest_path).read_text(encoding="utf-8")))
        except (OSError, json.JSONDecodeError) as exc:
            return JsonResponse({"success": False, "message": f"读取 manifest 失败: {exc}"}, status=500)


class ArchiveJobRetryView(APIView):
    def post(self, request, job_id):
        try:
            original = DataArchiveJob.objects.get(job_id=job_id)
        except DataArchiveJob.DoesNotExist:
            return JsonResponse({"success": False, "message": "任务不存在"}, status=404)
        if original.status not in {
            DataArchiveJob.STATUS_FAILED,
            DataArchiveJob.STATUS_EXPORT_FAILED,
            DataArchiveJob.STATUS_LOAD_FAILED,
            DataArchiveJob.STATUS_VALIDATION_FAILED,
            DataArchiveJob.STATUS_NEEDS_RECOVERY,
        }:
            return JsonResponse({"success": False, "message": "只有失败任务可以重试"}, status=400)
        try:
            dataset_ids = json.loads(original.dataset_ids or "[]")
        except json.JSONDecodeError as exc:
            return JsonResponse({"success": False, "message": f"重试前检查失败: {exc}"}, status=400)
        active, overlap = _find_active_dataset_conflict(dataset_ids)
        if active:
            return JsonResponse({
                "success": False,
                "message": f"数据集正在归档: {', '.join(overlap)}",
                "job_id": active.job_id,
            }, status=409)
        try:
            preflight = _archive_disk_preflight(dataset_ids, original.mode)
        except RuntimeError as exc:
            return JsonResponse({"success": False, "message": f"重试前检查失败: {exc}"}, status=507)
        new_id = uuid.uuid4().hex
        job = DataArchiveJob.objects.create(
            job_id=new_id,
            dataset_ids=original.dataset_ids,
            mode=original.mode,
            status=DataArchiveJob.STATUS_QUEUED,
            phase=DataArchiveJob.PHASE_QUEUED,
            retry_of=original.job_id,
            total_files=preflight['estimated_file_count'],
            estimated_total_files=preflight['estimated_file_count'],
            processed_files=0,
        )
        _launch_archive_job(new_id)
        return JsonResponse({"success": True, "job": _job_payload(job)}, status=202)


class ArchiveWorkspaceCleanupView(APIView):
    """预览或执行 backup_exports 工作目录的保留期清理。

    GET 只给计划（dry_run），POST 才真正删除。删除不可逆，因此默认预览，
    且只删明确处于终态并超过保留期的目录；活跃/待恢复/未知状态一律保留。
    """

    def get(self, request):
        from stocks.archive_workspace_cleanup import cleanup_workspaces

        return JsonResponse({"success": True, "dry_run": True,
                             "stats": cleanup_workspaces(dry_run=True)})

    def post(self, request):
        from stocks.archive_workspace_cleanup import cleanup_workspaces

        stats = cleanup_workspaces(dry_run=False)
        return JsonResponse({"success": stats.get('errors', 0) == 0,
                             "dry_run": False, "stats": stats})
