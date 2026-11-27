"""ClickHouse-specific operations for the CSV archive pipeline."""

import csv
import io
import os
import re
import time
from pathlib import Path
from typing import Callable, Iterable, Mapping, Optional, Sequence

import requests

from global_config.file_config import FileConfig
from stocks.csv_archive import (
    DatasetSpec,
    _normalise_row,
    _row_hash,
)


IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
JOB_ID_RE = re.compile(r"^[A-Za-z0-9]+$")


def _validate_identifier(value: str, label: str) -> str:
    if not IDENTIFIER_RE.fullmatch(str(value or "")):
        raise ValueError(f"非法的{label}: {value}")
    return str(value)


def build_export_query(
    spec: DatasetSpec,
    database: str = "default",
    file_keys: Optional[Sequence[str]] = None,
) -> str:
    _validate_identifier(database, "数据库名")
    _validate_identifier(spec.table_name, "表名")
    columns = ", ".join(spec.columns)
    order_columns = ", ".join(dict.fromkeys(spec.file_key_columns + spec.business_key_columns))
    where = ""
    if file_keys is not None:
        keys = sorted({str(key) for key in file_keys})
        if not keys:
            raise ValueError("按文件键导出至少需要一个文件键")
        column = spec.file_key_columns[0]
        values = ", ".join("'" + key.replace("'", "''") + "'" for key in keys)
        where = f"WHERE {column} IN ({values}) "
    return (
        f"SELECT {columns} FROM {database}.{spec.table_name} FINAL "
        f"{where}ORDER BY {order_columns} SETTINGS max_threads = 1 FORMAT CSVWithNames"
    )


def shadow_table_name(table_name: str, job_id: str) -> str:
    _validate_identifier(table_name, "表名")
    if not JOB_ID_RE.fullmatch(str(job_id or "")):
        raise ValueError(f"非法的归档任务编号: {job_id}")
    return f"{table_name}__archive_{job_id}"


def build_shadow_ddl(ddl: str, original_table: str, shadow_table: str) -> str:
    _validate_identifier(original_table, "原表名")
    _validate_identifier(shadow_table, "影子表名")
    pattern = re.compile(
        r"(CREATE\s+TABLE(?:\s+IF\s+NOT\s+EXISTS)?\s+)"
        r"(?:`?default`?\.)?`?" + re.escape(original_table) + r"`?",
        re.IGNORECASE,
    )
    replacement = r"\1default." + shadow_table
    rewritten, count = pattern.subn(replacement, ddl, count=1)
    if count != 1:
        raise ValueError(f"SHOW CREATE 未找到原表定义: {original_table}")
    return rewritten


def build_delta_rows(
    spec: DatasetSpec,
    merged_rows: Iterable[Mapping[str, object]],
    current_rows: Iterable[Mapping[str, object]],
) -> list:
    current_by_key = {}
    for raw in current_rows:
        row = _normalise_row(spec, raw, "<clickhouse>")
        key = tuple(row[column] for column in spec.business_key_columns)
        current_by_key[key] = _row_hash(row, spec.columns)

    delta = []
    for raw in merged_rows:
        row = _normalise_row(spec, raw, "<merged>")
        key = tuple(row[column] for column in spec.business_key_columns)
        if current_by_key.get(key) != _row_hash(row, spec.columns):
            delta.append(row)
    return delta


def _write_rows(path: Path, spec: DatasetSpec, rows: Iterable[Mapping[str, str]]) -> int:
    temp = path.with_name(f".{path.name}.tmp")
    count = 0
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with temp.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(spec.columns))
            writer.writeheader()
            for row in rows:
                writer.writerow({column: row.get(column, "") for column in spec.columns})
                count += 1
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(str(temp), str(path))
        return count
    finally:
        try:
            temp.unlink()
        except OSError:
            pass


def write_delta_file(
    spec: DatasetSpec,
    merged_path: os.PathLike,
    current_rows: Iterable[Mapping[str, object]],
    destination: os.PathLike,
) -> dict:
    with Path(merged_path).open("r", encoding="utf-8-sig", newline="") as fh:
        merged_rows = list(csv.DictReader(fh))
    delta_rows = build_delta_rows(spec, merged_rows, current_rows)
    count = _write_rows(Path(destination), spec, delta_rows)
    return {"rows": count, "path": str(destination)}


def build_current_rows_query(spec: DatasetSpec, file_key: str, database: str = "default") -> str:
    _validate_identifier(database, "数据库名")
    _validate_identifier(spec.table_name, "表名")
    column = spec.file_key_columns[0]
    value = str(file_key).replace("'", "''")
    return (
        f"SELECT {', '.join(spec.columns)} FROM {database}.{spec.table_name} FINAL "
        f"WHERE {column} = '{value}' ORDER BY {', '.join(spec.business_key_columns)}"
    )


def build_current_rows_batch_query(
    spec: DatasetSpec,
    file_keys: Sequence[str],
    database: str = "default",
) -> str:
    """Read the current logical rows for several files in one ClickHouse query."""
    _validate_identifier(database, "数据库名")
    _validate_identifier(spec.table_name, "表名")
    if not file_keys:
        raise ValueError("批量查询至少需要一个文件键")
    column = spec.file_key_columns[0]
    values = ", ".join(
        "'" + str(file_key).replace("'", "''") + "'" for file_key in file_keys
    )
    return (
        f"SELECT {', '.join(spec.columns)} FROM {database}.{spec.table_name} FINAL "
        f"WHERE {column} IN ({values}) ORDER BY {', '.join(spec.business_key_columns)}"
    )


def pack_merged_files(spec: DatasetSpec, job_dir: os.PathLike, progress_callback=None) -> dict:
    """Pack per-file merged results into a temporary CSV for the importer."""
    job_path = Path(job_dir)
    source_dir = job_path / "merged" / spec.dataset_id
    destination = job_path / "load" / f"{spec.dataset_id}.csv"
    filenames = sorted(
        name for name in os.listdir(source_dir)
        if name.lower().endswith(".csv") and name.lower() != "all.csv"
    )
    if progress_callback:
        progress_callback(
            event="pack_start",
            dataset_id=spec.dataset_id,
            item_index=0,
            item_total=len(filenames),
        )

    def rows():
        for item_index, filename in enumerate(filenames, start=1):
            with (source_dir / filename).open("r", encoding="utf-8-sig", newline="") as fh:
                yield from csv.DictReader(fh)
            if progress_callback:
                progress_callback(
                    event="pack_file",
                    dataset_id=spec.dataset_id,
                    current_file=filename,
                    item_index=item_index,
                    item_total=len(filenames),
                )

    count = _write_rows(destination, spec, rows())
    return {"path": str(destination), "rows": count, "files": len(filenames)}


def _rows_from_execute(result, spec: DatasetSpec) -> list:
    return [dict(zip(spec.columns, row)) for row in (result or [])]


def load_delta_dataset(
    spec: DatasetSpec,
    manifest: Mapping[str, object],
    job_dir: os.PathLike,
    connection,
    importer: Callable,
    schema: str,
    database: str = "default",
    progress_callback=None,
) -> dict:
    """Compare each merged file with logical ClickHouse rows, then insert deltas."""
    dataset_manifest = manifest["datasets"][spec.dataset_id]
    load_path = Path(job_dir) / "load" / f"{spec.dataset_id}-delta.csv"
    filenames = sorted(dataset_manifest["files"])
    batch_size = 500
    file_key_column = spec.file_key_columns[0]
    if progress_callback:
        progress_callback(
            event="delta_start",
            dataset_id=spec.dataset_id,
            item_index=0,
            item_total=len(filenames),
        )

    def delta_rows():
        for offset in range(0, len(filenames), batch_size):
            batch = filenames[offset:offset + batch_size]
            file_keys = [Path(filename).stem for filename in batch]
            result = connection.execute(
                build_current_rows_batch_query(spec, file_keys, database)
            )
            current_by_file = {}
            for raw in _rows_from_execute(result, spec):
                file_key = str(raw.get(file_key_column, ""))
                current_by_file.setdefault(file_key, []).append(raw)

            for filename, file_key in zip(batch, file_keys):
                merged_path = Path(job_dir) / "merged" / spec.dataset_id / filename
                with merged_path.open("r", encoding="utf-8-sig", newline="") as fh:
                    yield from build_delta_rows(
                        spec,
                        csv.DictReader(fh),
                        current_by_file.get(file_key, []),
                    )
            if progress_callback:
                progress_callback(
                    event="load_batch",
                    dataset_id=spec.dataset_id,
                    current_file=f"batch {offset // batch_size + 1}/{(len(filenames) + batch_size - 1) // batch_size}",
                    item_index=min(offset + len(batch), len(filenames)),
                    item_total=len(filenames),
                    unit="files",
                )

    count = _write_rows(load_path, spec, delta_rows())
    if not count:
        return {"rows": 0, "skipped": True}
    if progress_callback:
        progress_callback(
            event="import_start",
            dataset_id=spec.dataset_id,
            item_index=0,
            item_total=len(filenames),
        )
    success, message, data = importer(
        csv_file_path=str(load_path),
        table_name=spec.table_name,
        schema=schema,
        timestamp_col=spec.date_column or "code",
        partition_by="DAY",
        delimiter=",",
        force_header=True,
        atomic=True,
    )
    if not success:
        raise RuntimeError(message)
    if progress_callback:
        progress_callback(
            event="import_done",
            dataset_id=spec.dataset_id,
            item_index=len(filenames),
            item_total=len(filenames),
        )
    return {"rows": count, "message": message, "data": data, "path": str(load_path)}


def load_shadow_dataset(
    spec: DatasetSpec,
    manifest: Mapping[str, object],
    job_dir: os.PathLike,
    connection,
    importer: Callable,
    schema: str,
    database: str = "default",
    progress_callback=None,
) -> dict:
    """Load all merged rows into a DDL-derived shadow and exchange after count check."""
    shadow = create_shadow_table(connection, spec, manifest.get("job_id", "archive"), database)
    try:
        # Keep packaging inside the cleanup boundary: the shadow table already
        # exists at this point, so a local CSV failure must not leave it behind.
        packed = pack_merged_files(spec, job_dir, progress_callback=progress_callback)
        file_total = len(manifest["datasets"][spec.dataset_id]["files"])
        if progress_callback:
            progress_callback(
                event="import_start",
                dataset_id=spec.dataset_id,
                item_index=0,
                item_total=file_total,
            )
        success, message, data = importer(
            csv_file_path=packed["path"],
            table_name=shadow,
            schema=schema,
            timestamp_col=spec.date_column or "code",
            partition_by="DAY",
            delimiter=",",
            force_header=True,
            atomic=True,
        )
        if not success:
            raise RuntimeError(message)
        rows = connection.execute(
            f"SELECT count() FROM {database}.{shadow}"
        )
        actual = int(rows[0][0]) if rows else 0
        expected = int(manifest["datasets"][spec.dataset_id]["summary"]["output_rows"])
        if actual != expected:
            raise RuntimeError(f"影子表行数校验失败: expected={expected}, actual={actual}")
        exchange_shadow_table(connection, spec.table_name, shadow, database)
        connection.execute(f"DROP TABLE IF EXISTS {database}.{shadow}")
        if progress_callback:
            progress_callback(
                event="import_done",
                dataset_id=spec.dataset_id,
                item_index=file_total,
                item_total=file_total,
            )
        return {"rows": actual, "message": message, "data": data, "shadow_table": shadow}
    except Exception:
        try:
            connection.execute(f"DROP TABLE IF EXISTS {database}.{shadow}")
        except Exception:
            pass
        raise


def export_dataset(
    spec: DatasetSpec,
    destination_dir: os.PathLike,
    request_post: Optional[Callable] = None,
    database_config: Optional[Mapping[str, object]] = None,
    progress_callback=None,
    file_keys: Optional[Sequence[str]] = None,
) -> dict:
    """Stream a ``FINAL`` export and split it into one CSV per file key."""
    config = dict(database_config or FileConfig.get("database", {}) or {})
    host = config.get("host", "localhost")
    http_port = config.get("httpport", 8123)
    url = f"http://{host}:{http_port}/"
    query = build_export_query(
        spec,
        str(config.get("database", "default")),
        file_keys=file_keys,
    )
    post = request_post or requests.post
    response = post(
        url,
        params={
            "query": query,
            "user": config.get("user", "default"),
            "password": config.get("password", ""),
            "database": config.get("database", "default"),
        },
        stream=True,
        timeout=600,
        proxies={"http": None, "https": None},
    )
    destination = Path(destination_dir)
    handle = temp = path = writer = current_key = None
    file_count = 0
    row_count = 0
    last_callback_at = time.monotonic()
    try:
        if response.status_code != 200:
            raise RuntimeError(f"ClickHouse 导出失败 HTTP {response.status_code}: {response.text[:500]}")
        destination.mkdir(parents=True, exist_ok=True)
        raw_stream = getattr(response, "raw", None)
        if raw_stream is None:
            raw_stream = io.BytesIO(response.content)
        else:
            # requests exposes urllib3's raw stream without automatic content
            # decoding; ClickHouse may gzip the CSV response.
            raw_stream.decode_content = True
            # Keep the wrapper readable after the HTTP body reaches EOF;
            # TextIOWrapper still needs to drain its decoded buffer.
            raw_stream.auto_close = False
        with io.TextIOWrapper(raw_stream, encoding="utf-8-sig", newline="") as text_stream:
            reader = csv.DictReader(text_stream)
            if tuple(reader.fieldnames or ()) != spec.columns:
                raise ValueError(f"ClickHouse 导出表头与合同不一致: {reader.fieldnames}")
            for raw in reader:
                row = _normalise_row(spec, raw, "<clickhouse>")
                key = row[spec.file_key_columns[0]]
                if key != current_key:
                    # The query groups file keys, so only one output is open.
                    if handle is not None:
                        handle.flush()
                        os.fsync(handle.fileno())
                        handle.close()
                        os.replace(str(temp), str(path))
                    path = destination / f"{key}.csv"
                    temp = path.with_name(f".{path.name}.tmp")
                    handle = temp.open("w", encoding="utf-8", newline="")
                    writer = csv.DictWriter(handle, fieldnames=list(spec.columns))
                    writer.writeheader()
                    current_key = key
                    file_count += 1
                    if progress_callback:
                        progress_callback(
                            event="export_file",
                            dataset_id=spec.dataset_id,
                            current_file=f"{key}.csv",
                            item_index=file_count,
                            item_total=0,
                            unit="files",
                        )
                writer.writerow(row)
                row_count += 1
                now = time.monotonic()
                if progress_callback and (row_count % 2000 == 0 or now - last_callback_at >= 2):
                    progress_callback(
                        event="export_rows",
                        dataset_id=spec.dataset_id,
                        current_file=f"{current_key}.csv" if current_key else "",
                        item_index=row_count,
                        item_total=0,
                        unit="rows",
                    )
                    last_callback_at = now
        if handle is not None:
            handle.flush()
            os.fsync(handle.fileno())
            handle.close()
            os.replace(str(temp), str(path))
    finally:
        if handle is not None and not handle.closed:
            handle.close()
        if temp is not None:
            try:
                temp.unlink()
            except OSError:
                pass
        close = getattr(response, "close", None)
        if close:
            close()
    return {"dataset_id": spec.dataset_id, "rows": row_count, "files": file_count}


def create_shadow_table(conn, spec: DatasetSpec, job_id: str, database: str = "default") -> str:
    _validate_identifier(database, "数据库名")
    shadow = shadow_table_name(spec.table_name, job_id)
    rows = conn.execute(
        "SELECT engine FROM system.databases WHERE name = %(database)s",
        {"database": database},
    )
    if not rows or str(rows[0][0]) != "Atomic":
        raise RuntimeError(f"数据库 {database} 不是 Atomic，不能执行影子表交换")
    created = conn.execute(f"SHOW CREATE TABLE {database}.{spec.table_name}")
    if not created:
        raise RuntimeError(f"无法读取表结构: {spec.table_name}")
    ddl = build_shadow_ddl(str(created[0][0]), spec.table_name, shadow)
    conn.execute(f"DROP TABLE IF EXISTS {database}.{shadow}")
    conn.execute(ddl)
    return shadow


def exchange_shadow_table(conn, original_table: str, shadow_table: str, database: str = "default") -> None:
    _validate_identifier(database, "数据库名")
    _validate_identifier(original_table, "原表名")
    _validate_identifier(shadow_table, "影子表名")
    conn.execute(
        f"EXCHANGE TABLES {database}.{original_table} AND {database}.{shadow_table}"
    )
