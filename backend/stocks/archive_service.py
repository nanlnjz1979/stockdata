"""Task-level orchestration around the pure CSV archive merger."""

import json
import os
import shutil
from pathlib import Path
from typing import Optional

from stocks.csv_archive import (
    _atomic_write_text,
    _sha256_file,
    get_dataset_spec,
    merge_dataset,
    snapshot_pending_directory,
)


def _same_directory(left: Path, right: Path) -> bool:
    try:
        return left.resolve() == right.resolve()
    except OSError:
        return os.path.realpath(str(left)) == os.path.realpath(str(right))


def prepare_archive_dataset(
    dataset_id: str,
    formal_dir: os.PathLike,
    pending_dir: os.PathLike,
    clickhouse_dir: Optional[os.PathLike],
    job_dir: os.PathLike,
    progress_callback=None,
    file_keys=None,
    pending_snapshot=None,
    pending_snapshot_dir: Optional[os.PathLike] = None,
) -> dict:
    """Create an immutable pending snapshot and merge one dataset."""
    spec = get_dataset_spec(dataset_id)
    formal = Path(formal_dir)
    pending = Path(pending_dir)
    job_path = Path(job_dir)
    job_path.mkdir(parents=True, exist_ok=True)

    pending_snapshot_dir = job_path / "source" / "local-pending" / dataset_id
    if _same_directory(formal, pending):
        # One-time datasets have one formal directory.  Treat it as the formal
        # source once; using it twice would manufacture false conflicts.
        pending_snapshot = []
        pending_source = None
    elif pending_snapshot is not None:
        pending_source = Path(
            pending_snapshot_dir
            or (job_path / "source" / "local-pending" / dataset_id)
        )
    else:
        pending_snapshot = snapshot_pending_directory(
            pending, pending_snapshot_dir, progress_callback=progress_callback
        )
        pending_source = pending_snapshot_dir

    local_snapshot = {
        "dataset_id": dataset_id,
        "formal_dir": str(formal.resolve()),
        "pending_dir": str(pending.resolve()),
        "pending_snapshot_dir": str(pending_snapshot_dir),
        "pending_snapshot": pending_snapshot,
    }
    _atomic_write_text(
        job_path / "source" / "local-snapshot.json",
        json.dumps(local_snapshot, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
    )

    manifest = merge_dataset(
        dataset_id,
        {
            "formal": formal,
            "clickhouse": Path(clickhouse_dir) if clickhouse_dir else None,
            "pending": pending_source,
        },
        job_path,
        progress_callback=progress_callback,
        file_keys=file_keys,
    )
    return {
        "job_dir": str(job_path),
        "manifest": manifest,
        "pending_snapshot": pending_snapshot,
    }


def _copy_atomic(source: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    temp = target.with_name(f".{target.name}.tmp")
    try:
        with source.open("rb") as source_fh, temp.open("wb") as target_fh:
            shutil.copyfileobj(source_fh, target_fh, length=1024 * 1024)
            target_fh.flush()
            os.fsync(target_fh.fileno())
        os.replace(str(temp), str(target))
    finally:
        try:
            temp.unlink()
        except OSError:
            pass


def commit_merged_files(
    dataset_id: str,
    manifest: dict,
    job_dir: os.PathLike,
    formal_dir: os.PathLike,
    progress_callback=None,
) -> dict:
    """Atomically replace formal files and retain rollback copies."""
    spec = get_dataset_spec(dataset_id)
    job_path = Path(job_dir)
    formal = Path(formal_dir)
    files = manifest.get("datasets", {}).get(dataset_id, {}).get("files", {})
    replaced = []
    skipped = []
    rollback_dir = job_path / "rollback" / dataset_id

    try:
        filenames = sorted(files)
        for item_index, filename in enumerate(filenames, start=1):
            source = job_path / "merged" / dataset_id / filename
            target = formal / filename
            if not source.is_file():
                raise FileNotFoundError(f"合并结果不存在: {source}")
            expected_hash = str(files[filename].get("sha256") or "")
            if target.is_file() and expected_hash and _sha256_file(target) == expected_hash:
                skipped.append(filename)
                if progress_callback:
                    progress_callback(
                        event="commit_file",
                        dataset_id=dataset_id,
                        current_file=filename,
                        item_index=item_index,
                        item_total=len(filenames),
                    )
                continue
            if target.exists():
                rollback = rollback_dir / filename
                rollback.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(str(target), str(rollback))
            _copy_atomic(source, target)
            replaced.append(filename)
            if progress_callback:
                progress_callback(
                    event="commit_file",
                    dataset_id=dataset_id,
                    current_file=filename,
                    item_index=item_index,
                    item_total=len(filenames),
                )
    except Exception:
        for filename in reversed(replaced):
            target = formal / filename
            rollback = rollback_dir / filename
            try:
                if rollback.exists():
                    _copy_atomic(rollback, target)
                else:
                    target.unlink(missing_ok=True)
            except OSError:
                pass
        raise

    return {
        "dataset_id": dataset_id,
        "replaced_files": len(replaced),
        "skipped_files": len(skipped),
        "skipped_names": skipped,
        "replaced_names": replaced,
        "rollback_dir": str(rollback_dir),
        "columns": list(spec.columns),
    }


def clear_snapshotted_pending(pending_dir: os.PathLike, snapshots: list, progress_callback=None) -> int:
    """Delete only unchanged files included in the successful archive snapshot."""
    pending = Path(pending_dir)
    removed = 0
    items = snapshots or []
    for item_index, item in enumerate(items, start=1):
        name = str(item.get("name") or "")
        expected_hash = str(item.get("sha256") or "")
        if not name or not expected_hash:
            continue
        path = pending / name
        try:
            if path.is_file() and _sha256_file(path) == expected_hash:
                path.unlink()
                removed += 1
                if progress_callback:
                    progress_callback(
                        event="clear_pending_file",
                        current_file=name,
                        item_index=item_index,
                        item_total=len(items),
                    )
        except OSError:
            continue
    return removed
