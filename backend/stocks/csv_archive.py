"""CSV archive primitives shared by backup, restore, and load jobs.

This module deliberately does not call AKShare or ClickHouse.  It turns the three
local/archive sources into deterministic, auditable CSV files; the ClickHouse
adapter is layered on top of it by the archive service.
"""

import csv
import hashlib
import json
import logging
import os
import shutil
import tempfile
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Dict, Iterable, Mapping, Optional, Sequence, Tuple

from stocks.csv_contract import get_restore_columns, get_restore_required_columns

logger = logging.getLogger(__name__)

# 通用文本列：不参与数值解析。各数据集可用 spec.text_columns 追加自己的。
TEXT_COLUMNS = frozenset({
    "code", "name", "index_code", "index_name", "IndustryCode",
})


SOURCE_PRIORITY = {
    "formal": 10,
    "clickhouse": 20,
    "pending": 30,
}


@dataclass(frozen=True)
class DatasetSpec:
    """The single contract needed to archive one CSV-backed dataset."""

    dataset_id: str
    table_name: str
    label: str
    formal_dir: str
    pending_dir: str
    file_key_columns: Tuple[str, ...]
    business_key_columns: Tuple[str, ...]
    columns: Tuple[str, ...]
    date_column: Optional[str]
    # 除主日期列外还需要按日期规整的列（如财务表的 visible_date）。
    date_columns: Tuple[str, ...] = ()
    # 文本列：不参与数值解析（LowCardinality 状态列等）。
    text_columns: Tuple[str, ...] = ()
    # DateTime 列：保留原始字符串，由 ClickHouse 解析。
    datetime_columns: Tuple[str, ...] = ()


def _spec(
    dataset_id: str,
    table_name: str,
    label: str,
    formal_dir: str,
    pending_dir: str,
    file_key_columns: Sequence[str],
    business_key_columns: Sequence[str],
    date_column: Optional[str] = "date",
    date_columns: Sequence[str] = (),
    text_columns: Sequence[str] = (),
    datetime_columns: Sequence[str] = (),
) -> DatasetSpec:
    return DatasetSpec(
        dataset_id=dataset_id,
        table_name=table_name,
        label=label,
        formal_dir=formal_dir,
        pending_dir=pending_dir,
        file_key_columns=tuple(file_key_columns),
        business_key_columns=tuple(business_key_columns),
        columns=tuple(get_restore_columns(table_name)),
        date_column=date_column,
        date_columns=tuple(date_columns),
        text_columns=tuple(text_columns),
        datetime_columns=tuple(datetime_columns),
    )


DATASET_REGISTRY: Dict[str, DatasetSpec] = {
    "stock_daily": _spec(
        "stock_daily", "stock_daily", "股票日线", "data/daily", "data/daily_append",
        ("code",), ("code", "date"),
    ),
    "etf_daily": _spec(
        "etf_daily", "etf_daily", "ETF 日线", "data/etf_daily", "data/etf_daily_append",
        ("code",), ("code", "date"),
    ),
    "index_daily": _spec(
        "index_daily", "index_daily", "指数日线", "data/index_daily", "data/index_daily_append",
        ("code",), ("code", "date"),
    ),
    "fq_factor": _spec(
        "fq_factor", "fq_factor", "股票复权因子", "data/adjust_factors", "data/adjust_factors",
        ("code",), ("code", "date"),
    ),
    "etf_fq_factor": _spec(
        "etf_fq_factor", "etf_fq_factor", "ETF 复权因子", "data/etf_factors", "data/etf_factors",
        ("code",), ("code", "date"),
    ),
    "stock_fin": _spec(
        "stock_fin", "stock_fin", "财务数据", "data/financial_data", "data/financial_data",
        ("code",), ("code", "date"),
        # 可见时点相关列：日期列按日期规整，pit_status 是文本，其余才是数值。
        # 不声明的话这些列会被当数值处理，装载直接报「数值格式无效」。
        date_columns=("visible_date", "source_publish_date"),
        text_columns=("pit_status",),
        datetime_columns=("source_updated_at",),
    ),
    "stock_index": _spec(
        "stock_index", "stock_index", "指数成分", "data/index_components", "data/index_components",
        ("index_code",), ("code", "index_code"), date_column=None,
    ),
    "sw_index": _spec(
        "sw_index", "sw_index", "申万指数", "data/sw_index_download", "data/sw_index_append",
        ("IndustryCode",), ("IndustryCode", "date"),
    ),
}


def get_dataset_spec(dataset_id: str) -> DatasetSpec:
    try:
        return DATASET_REGISTRY[dataset_id]
    except KeyError as exc:
        raise ValueError(f"不支持的 CSV 数据集: {dataset_id}") from exc


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _atomic_replace(source: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    os.replace(str(source), str(target))


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        _atomic_replace(Path(temp_name), path)
    except Exception:
        try:
            os.unlink(temp_name)
        except OSError:
            pass
        raise


def _normalise_date(value: str, filename: str, column: str, *, required: bool = True) -> str:
    value = str(value or "").strip()
    if not value:
        if required:
            raise ValueError(f"文件 {filename} 的 {column} 不能为空")
        # 可选日期列（如财务表的 source_publish_date）：缺失就留空，
        # 入库为 NULL —— 不能因为上游没给这个字段就让整份文件装载失败。
        return ""
    candidates = (value, value[:10])
    for candidate in candidates:
        try:
            if len(candidate) == 8 and candidate.isdigit():
                return datetime.strptime(candidate, "%Y%m%d").date().isoformat()
            return date.fromisoformat(candidate).isoformat()
        except ValueError:
            continue
    raise ValueError(f"文件 {filename} 的 {column} 日期格式无效: {value}")


def _normalise_number(value: str, filename: str, column: str) -> str:
    value = str(value or "").strip()
    if not value:
        return ""
    try:
        number = Decimal(value)
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"文件 {filename} 的 {column} 数值格式无效: {value}") from exc
    if not number.is_finite():
        raise ValueError(f"文件 {filename} 的 {column} 不能是 NaN 或无穷大")
    if number == 0:
        return "0"
    text = format(number.normalize(), "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def _normalise_row(spec: DatasetSpec, raw: Mapping[str, object], filename: str) -> Dict[str, str]:
    # Import lazily: the Django ``views`` package imports the restore module at
    # package initialisation time, while the restore module itself uses this
    # archive contract.  Keeping the data helpers lazy avoids that cycle for
    # callers that only need the registry or ClickHouse SQL helpers.
    from views.restore_rows import _normalize_daily_row, _project_row

    # Native ClickHouse rows contain dates and numbers; restore helpers expect
    # CSV strings. Only None is empty, since zero is a valid numeric value.
    text_row = {column: "" if value is None else str(value) for column, value in raw.items()}
    if spec.table_name == "stock_daily":
        projected = _normalize_daily_row(text_row, filename)
    else:
        values = _project_row(
            text_row,
            list(spec.columns),
            filename,
            get_restore_required_columns(spec.table_name),
        )
        projected = dict(zip(spec.columns, values))

    result = {}
    for column in spec.columns:
        value = str(projected.get(column) or "").strip()
        if column == spec.date_column:
            result[column] = _normalise_date(value, filename, column)
        elif column in spec.date_columns:
            result[column] = _normalise_date(value, filename, column, required=False)
        elif column in TEXT_COLUMNS or column in spec.text_columns \
                or column in spec.datetime_columns:
            # 文本列原样保留；DateTime 列也保留原值 —— ClickHouse 能解析
            # "YYYY-MM-DD HH:MM:SS"，而数值解析会把它判为非法。
            result[column] = value
        else:
            result[column] = _normalise_number(value, filename, column)

    for column in spec.business_key_columns:
        if not result.get(column):
            raise ValueError(f"文件 {filename} 的业务键列 {column} 不能为空")
    return result


def _file_key(filename: str) -> str:
    return Path(filename).stem


def _validate_file_key(spec: DatasetSpec, filename: str, row: Mapping[str, str]) -> None:
    stem = _file_key(filename)
    if len(spec.file_key_columns) != 1:
        return
    column = spec.file_key_columns[0]
    row_value = row.get(column, "")
    # stock_index historically accepted descriptive filenames in the manual
    # restore endpoint.  Numeric/code files are still strictly checked.
    if stem.isdigit() and row_value != stem:
        raise ValueError(
            f"文件 {filename} 的 {column}={row_value} 与文件名代码 {stem} 不一致"
        )


def _merge_filename(spec: DatasetSpec, filename: str, row: Mapping[str, str]) -> str:
    if spec.dataset_id != "stock_index":
        return filename
    index_code = row[spec.file_key_columns[0]]
    if index_code in {"", ".", ".."} or "/" in index_code or "\\" in index_code:
        raise ValueError(f"文件 {filename} 的 index_code 不是有效文件键: {index_code}")
    return f"{index_code}.csv"


def _iter_source_files(
    spec: DatasetSpec,
    source_name: str,
    source_dir: Optional[Path],
    file_keys: Optional[Sequence[str]] = None,
):
    from views.restore_rows import _should_include_restore_csv

    if not source_dir or not source_dir.exists():
        return
    wanted = {str(Path(key).stem) for key in file_keys} if file_keys is not None else None
    for filename in sorted(os.listdir(source_dir)):
        if not _should_include_restore_csv(filename, spec.table_name):
            continue
        if wanted is not None and spec.dataset_id != "stock_index":
            if Path(filename).stem not in wanted:
                continue
        path = source_dir / filename
        if path.is_file():
            yield filename, path


def _read_file_rows(spec: DatasetSpec, filename: str, path: Path):
    found = False
    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        if not reader.fieldnames:
            raise ValueError(f"文件 {filename} 为空或缺少表头")
        for raw in reader:
            if not raw or not any(str(value or "").strip() for value in raw.values()):
                continue
            row = _normalise_row(spec, raw, filename)
            _validate_file_key(spec, filename, row)
            found = True
            yield row
    if not found:
        raise ValueError(f"文件 {filename} 没有有效数据行")


def _read_group_rows(spec: DatasetSpec, filename: str, sources):
    for source_name, source_filename, path in sources:
        for row in _read_file_rows(spec, source_filename, path):
            if _merge_filename(spec, source_filename, row) == filename:
                yield source_name, row


def _row_hash(row: Mapping[str, str], columns: Sequence[str]) -> str:
    payload = "\x1f".join(row.get(column, "") for column in columns).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _sort_key(spec: DatasetSpec, row: Mapping[str, str]):
    return tuple(row.get(column, "") for column in spec.business_key_columns)


def _write_rows(path: Path, spec: DatasetSpec, rows: Iterable[Mapping[str, str]]) -> Tuple[int, Optional[str], Optional[str]]:
    temp_path = path.with_name(f".{path.name}.tmp")
    count = 0
    min_date = None
    max_date = None
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with temp_path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(spec.columns))
            writer.writeheader()
            for row in rows:
                writer.writerow({column: row.get(column, "") for column in spec.columns})
                count += 1
                if spec.date_column:
                    value = row.get(spec.date_column)
                    if value and (min_date is None or value < min_date):
                        min_date = value
                    if value and (max_date is None or value > max_date):
                        max_date = value
            fh.flush()
            os.fsync(fh.fileno())
        _atomic_replace(temp_path, path)
    finally:
        try:
            temp_path.unlink()
        except OSError:
            pass
    return count, min_date, max_date


def merge_dataset(
    dataset_id: str,
    source_dirs: Mapping[str, Optional[os.PathLike]],
    job_dir: os.PathLike,
    progress_callback=None,
    file_keys: Optional[Sequence[str]] = None,
) -> dict:
    """Merge all source files for one dataset and write an auditable manifest.

    ``source_dirs`` accepts ``formal``, ``clickhouse`` and ``pending``.  Missing
    directories are valid sources; a dataset fails only when no source file exists.
    """
    spec = get_dataset_spec(dataset_id)
    job_path = Path(job_dir)
    staging_dir = job_path / ".staging" / spec.dataset_id
    merged_dir = job_path / "merged" / spec.dataset_id
    files_jsonl = []
    grouped = {}
    source_paths = {
        source_name: Path(path) if path else None
        for source_name, path in source_dirs.items()
    }
    wanted_file_keys = {str(Path(key).stem) for key in file_keys} if file_keys is not None else None

    try:
        for source_name, source_dir in source_paths.items():
            if source_name not in SOURCE_PRIORITY:
                raise ValueError(f"未知 CSV 来源: {source_name}")
            for source_filename, path in _iter_source_files(
                spec, source_name, source_dir, file_keys=file_keys
            ):
                filenames = {source_filename}
                if spec.dataset_id == "stock_index":
                    # Legacy descriptive files can contain multiple indices.
                    filenames = {
                        _merge_filename(spec, source_filename, row)
                        for row in _read_file_rows(spec, source_filename, path)
                    }
                for filename in filenames:
                    if wanted_file_keys is not None and Path(filename).stem not in wanted_file_keys:
                        continue
                    grouped.setdefault(filename, []).append((source_name, source_filename, path))

        if not grouped:
            raise ValueError(f"数据集 {dataset_id} 没有可合并的 CSV 文件")

        dataset_files = {}
        dataset_conflicts = []
        total_input = 0
        total_output = 0
        total_duplicates = 0
        total_conflicts = 0

        grouped_filenames = sorted(grouped)
        for file_index, filename in enumerate(grouped_filenames, start=1):
            winners = {}
            file_source_rows = {name: 0 for name in SOURCE_PRIORITY}
            file_duplicates = 0
            file_conflicts = 0
            file_conflict_details = []
            rows = _read_group_rows(spec, filename, grouped[filename])

            for source_name, row in rows:
                file_source_rows[source_name] += 1
                total_input += 1
                key = tuple(row[column] for column in spec.business_key_columns)
                candidate_hash = _row_hash(row, spec.columns)
                current = winners.get(key)
                if current is None:
                    winners[key] = {
                        "source": source_name,
                        "row": row,
                        "hash": candidate_hash,
                    }
                    continue

                if current["hash"] == candidate_hash:
                    file_duplicates += 1
                    continue

                if SOURCE_PRIORITY[source_name] >= SOURCE_PRIORITY[current["source"]]:
                    winner = {"source": source_name, "row": row, "hash": candidate_hash}
                    loser = current
                else:
                    winner = current
                    loser = {"source": source_name, "row": row, "hash": candidate_hash}

                conflict = {
                    "dataset_id": dataset_id,
                    "file_key": filename,
                    "business_key": list(key),
                    "winner_source": winner["source"],
                    "winner_sha256": winner["hash"],
                    "loser_source": loser["source"],
                    "loser_sha256": loser["hash"],
                }
                file_conflicts += 1
                file_conflict_details.append(conflict)
                dataset_conflicts.append(conflict)
                if winner is not current:
                    winners[key] = winner

            output_rows = [entry["row"] for entry in winners.values()]
            output_rows.sort(key=lambda row: _sort_key(spec, row))
            output_path = staging_dir / filename
            output_count, min_date, max_date = _write_rows(output_path, spec, output_rows)
            output_sha = _sha256_file(output_path)
            file_stats = {
                "file_key": filename,
                "status": "merged",
                "source_rows": file_source_rows,
                "input_rows": sum(file_source_rows.values()),
                "output_rows": output_count,
                "duplicate_rows": file_duplicates,
                "conflict_rows": file_conflicts,
                "min_date": min_date,
                "max_date": max_date,
                "sha256": output_sha,
                "conflicts": file_conflict_details,
            }
            dataset_files[filename] = file_stats
            files_jsonl.append({"dataset_id": dataset_id, **file_stats})
            total_output += output_count
            total_duplicates += file_duplicates
            total_conflicts += file_conflicts
            if progress_callback:
                progress_callback(
                    event="merge_file",
                    dataset_id=dataset_id,
                    current_file=filename,
                    item_index=file_index,
                    item_total=len(grouped_filenames),
                )

        merged_dir.parent.mkdir(parents=True, exist_ok=True)
        if merged_dir.exists():
            shutil.rmtree(merged_dir)
        os.replace(str(staging_dir), str(merged_dir))
        try:
            (job_path / ".staging").rmdir()
        except OSError:
            pass

        dataset_manifest = {
            "dataset_id": dataset_id,
            "table_name": spec.table_name,
            "columns": list(spec.columns),
            "business_key_columns": list(spec.business_key_columns),
            "files": dataset_files,
            "summary": {
                "file_count": len(dataset_files),
                "input_rows": total_input,
                "output_rows": total_output,
                "duplicate_rows": total_duplicates,
                "conflict_rows": total_conflicts,
            },
            "conflicts": dataset_conflicts,
        }
        manifest = {
            "schema_version": 1,
            "job_id": job_path.name,
            "generated_at": datetime.now().isoformat(timespec="seconds"),
            "source_priority": ["pending", "clickhouse", "formal"],
            "datasets": {dataset_id: dataset_manifest},
        }
        _atomic_write_text(
            job_path / "files.jsonl",
            "".join(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n" for event in files_jsonl),
        )
        _atomic_write_text(
            job_path / "manifest.json",
            json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        )
        return manifest
    except Exception:
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
        raise


def snapshot_pending_directory(source_dir: os.PathLike, destination_dir: os.PathLike, progress_callback=None) -> list:
    """Copy CSV inputs to an immutable job snapshot with a stability check."""
    source = Path(source_dir)
    destination = Path(destination_dir)
    if not source.exists():
        return []
    destination.mkdir(parents=True, exist_ok=True)
    snapshots = []
    names = [
        name for name in sorted(os.listdir(source))
        if name.lower().endswith(".csv") and name.lower() != "all.csv"
    ]
    for item_index, name in enumerate(names, start=1):
        source_path = source / name
        if not source_path.is_file():
            continue
        copied = False
        last_error = None
        for _ in range(2):
            before = source_path.stat()
            temp_path = destination / f".{name}.tmp"
            try:
                shutil.copyfile(str(source_path), str(temp_path))
                after = source_path.stat()
                if before.st_size != after.st_size or before.st_mtime_ns != after.st_mtime_ns:
                    last_error = RuntimeError(f"源文件在复制期间发生变化: {name}")
                    continue
                os.replace(str(temp_path), str(destination / name))
                copied = True
                break
            finally:
                try:
                    temp_path.unlink()
                except OSError:
                    pass
        if not copied:
            raise last_error or RuntimeError(f"无法快照文件: {name}")
        target = destination / name
        snapshots.append({
            "name": name,
            "size": target.stat().st_size,
            "mtime_ns": target.stat().st_mtime_ns,
            "sha256": _sha256_file(target),
        })
        if progress_callback:
            progress_callback(
                event="snapshot_file",
                current_file=name,
                item_index=item_index,
                item_total=len(names),
            )
    return snapshots
