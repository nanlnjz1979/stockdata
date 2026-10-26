"""数据库备份：打包内容、状态与文件名校验。"""

import json
import tempfile
import zipfile
from pathlib import Path
from unittest.mock import patch

from django.test import SimpleTestCase, override_settings

from stocks import backup


class BackupTests(SimpleTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='backup-test-')
        self.addCleanup(self.tmp.cleanup)
        self.override = override_settings(STOCKDATA_BACKUP_DIR=self.tmp.name)
        self.override.enable()
        self.addCleanup(self.override.disable)

    def _fake_copy(self, dest):
        Path(dest).write_bytes(b'sqlite-bytes')
        return 12

    def _fake_schema(self, dest):
        Path(dest).write_text('CREATE TABLE x (a Int8);\n', encoding='utf-8')
        return 1

    def test_create_backup_contains_three_files(self):
        with patch.object(backup, '_copy_sqlite', side_effect=self._fake_copy), \
             patch.object(backup, '_dump_clickhouse_schema', side_effect=self._fake_schema):
            item = backup.create_backup()

        self.assertEqual(item['status'], 'ok')
        path = Path(self.tmp.name) / item['name']
        with zipfile.ZipFile(path) as zf:
            self.assertEqual(sorted(zf.namelist()),
                             ['clickhouse_schema.sql', 'db.sqlite3', 'meta.json'])
            meta = json.loads(zf.read('meta.json').decode('utf-8'))
        self.assertEqual(meta['sqlite_bytes'], 12)
        self.assertEqual(meta['clickhouse_tables'], 1)

    def test_clickhouse_failure_marks_partial(self):
        with patch.object(backup, '_copy_sqlite', side_effect=self._fake_copy), \
             patch.object(backup, '_dump_clickhouse_schema',
                          side_effect=RuntimeError('CH down')):
            item = backup.create_backup()

        self.assertEqual(item['status'], 'partial')
        self.assertIn('CH down', item['error'])
        with zipfile.ZipFile(Path(self.tmp.name) / item['name']) as zf:
            self.assertIn('-- ClickHouse 表结构导出失败', zf.read('clickhouse_schema.sql').decode('utf-8'))

    def test_list_and_delete(self):
        with patch.object(backup, '_copy_sqlite', side_effect=self._fake_copy), \
             patch.object(backup, '_dump_clickhouse_schema', side_effect=self._fake_schema):
            item = backup.create_backup()

        items = backup.list_backups()
        self.assertEqual([i['name'] for i in items], [item['name']])
        backup.delete_backup(item['name'])
        self.assertEqual(backup.list_backups(), [])

    def test_rejects_path_traversal_and_unknown_name(self):
        for name in ('../db.sqlite3', 'foo.zip', 'stockdata-backup-20260101-000000.zip'):
            with self.assertRaises(ValueError):
                backup.backup_path(name)

    def test_retention_keeps_latest(self):
        with patch.object(backup, '_copy_sqlite', side_effect=self._fake_copy), \
             patch.object(backup, '_dump_clickhouse_schema', side_effect=self._fake_schema), \
             patch.object(backup, 'KEEP_BACKUPS', 2):
            for _ in range(3):
                backup.create_backup()

        self.assertEqual(len(backup.list_backups()), 2)
