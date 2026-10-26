"""数据库备份：SQLite 元数据 + ClickHouse 表结构。

## 备份什么

行情数据本身有几十 GB，整库备份既慢又占空间，日常也不现实。这里备份的是
「把服务重建起来所需的最小集」：

- ``db.sqlite3``：调度定义、任务队列、执行记录、巡检结果、数据集版本等应用元数据；
- ``clickhouse_schema.sql``：``default`` 库全部表与视图的建表语句（``SHOW CREATE``），
  用于在新实例上重建结构；
- ``meta.json``：备份时间、大小、表数量、ClickHouse 是否可用。

产物是一个 zip，放在 ``backend/data/backups/``，只保留最近 ``KEEP_BACKUPS`` 份。

ClickHouse 不可用时仍会产出只含 SQLite 的备份，但状态标为 ``partial``，避免把
「半份备份」当成完整备份。
"""

import json
import logging
import os
import re
import sqlite3
import tempfile
import zipfile
from datetime import datetime
from pathlib import Path

from django.conf import settings

logger = logging.getLogger(__name__)

BACKUP_NAME_RE = re.compile(r'^stockdata-backup-\d{8}-\d{6}(?:-\d+)?\.zip$')
KEEP_BACKUPS = 10


def backup_dir() -> Path:
    """备份目录；测试可通过 settings.STOCKDATA_BACKUP_DIR 覆盖。"""
    configured = getattr(settings, 'STOCKDATA_BACKUP_DIR', None)
    root = Path(configured) if configured else Path(settings.BASE_DIR) / 'data' / 'backups'
    root.mkdir(parents=True, exist_ok=True)
    return root


def _copy_sqlite(dest: Path) -> int:
    """用 sqlite3 的在线备份 API 复制库文件（WAL 模式下也安全）。"""
    from django.db import connections

    db_path = connections['default'].settings_dict.get('NAME')
    if not db_path or not os.path.exists(str(db_path)):
        raise RuntimeError(f'SQLite 数据库不存在: {db_path}')
    src = sqlite3.connect(str(db_path))
    dst = sqlite3.connect(str(dest))
    try:
        src.backup(dst)
    finally:
        dst.close()
        src.close()
    return dest.stat().st_size


def _dump_clickhouse_schema(dest: Path) -> int:
    """导出 default 库全部表/视图的 DDL，返回对象数量。"""
    from db.db_pool import get_conn, put_conn

    conn = get_conn()
    try:
        rows = conn.execute(
            "SELECT name FROM system.tables WHERE database = 'default' ORDER BY name"
        )
        statements = []
        for row in rows or []:
            name = str(row[0])
            # 标识符来自 system.tables，仍按 ClickHouse 规则转义反引号
            safe = name.replace('`', '``')
            created = conn.execute(f"SHOW CREATE TABLE default.`{safe}`")
            if created:
                statements.append(str(created[0][0]).rstrip(';') + ';')
        dest.write_text('\n\n'.join(statements) + '\n', encoding='utf-8')
        return len(statements)
    finally:
        put_conn(conn)


def _prune_old() -> None:
    files = sorted(backup_dir().glob('stockdata-backup-*.zip'))
    for old in files[:-KEEP_BACKUPS]:
        try:
            old.unlink()
        except OSError:
            logger.warning('[备份] 清理旧备份失败: %s', old)


def create_backup() -> dict:
    """创建一份备份，返回元数据。"""
    root = backup_dir()
    stamp = datetime.now().strftime('%Y%m%d-%H%M%S')
    name = f'stockdata-backup-{stamp}.zip'
    target = root / name
    # 同一秒内重复触发：加序号，避免覆盖上一份
    seq = 1
    while target.exists():
        name = f'stockdata-backup-{stamp}-{seq}.zip'
        target = root / name
        seq += 1

    meta = {
        'name': name,
        'created_at': datetime.now().isoformat(timespec='seconds'),
        'status': 'ok',
        'sqlite_bytes': 0,
        'clickhouse_tables': 0,
        'clickhouse_error': None,
    }

    with tempfile.TemporaryDirectory(prefix='stockdata-backup-') as tmp:
        tmp_path = Path(tmp)
        sqlite_file = tmp_path / 'db.sqlite3'
        schema_file = tmp_path / 'clickhouse_schema.sql'

        meta['sqlite_bytes'] = _copy_sqlite(sqlite_file)
        try:
            meta['clickhouse_tables'] = _dump_clickhouse_schema(schema_file)
        except Exception as exc:
            logger.warning('[备份] ClickHouse 表结构导出失败: %s', exc)
            meta['status'] = 'partial'
            meta['clickhouse_error'] = str(exc)
            schema_file.write_text(
                f'-- ClickHouse 表结构导出失败: {exc}\n', encoding='utf-8'
            )

        (tmp_path / 'meta.json').write_text(
            json.dumps(meta, ensure_ascii=False, indent=2), encoding='utf-8'
        )

        with zipfile.ZipFile(target, 'w', zipfile.ZIP_DEFLATED) as zf:
            for item in (sqlite_file, schema_file, tmp_path / 'meta.json'):
                zf.write(item, arcname=item.name)

    _prune_old()
    return describe_backup(target)


def describe_backup(path: Path) -> dict:
    """把一个备份文件描述成前端表格需要的一行。"""
    stat = path.stat()
    status = 'ok'
    error = None
    try:
        with zipfile.ZipFile(path) as zf:
            meta = json.loads(zf.read('meta.json').decode('utf-8'))
            status = meta.get('status', 'ok')
            error = meta.get('clickhouse_error')
    except Exception as exc:
        logger.warning('[备份] 读取备份元数据失败: %s', exc)
        status = 'unknown'
    return {
        'name': path.name,
        'created_at': datetime.fromtimestamp(stat.st_mtime).isoformat(timespec='seconds'),
        'size': stat.st_size,
        'status': status,
        'error': error,
    }


def list_backups() -> list:
    files = sorted(backup_dir().glob('stockdata-backup-*.zip'),
                   key=lambda p: p.stat().st_mtime, reverse=True)
    return [describe_backup(path) for path in files]


def backup_path(name: str) -> Path:
    """校验并返回备份文件路径；非法名称或不存在时抛 ValueError。"""
    if not BACKUP_NAME_RE.match(str(name or '')):
        raise ValueError('非法的备份文件名')
    path = backup_dir() / name
    if not path.exists():
        raise ValueError('备份不存在')
    return path


def delete_backup(name: str) -> None:
    backup_path(name).unlink()
