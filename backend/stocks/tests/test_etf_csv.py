"""ETF 日线落 CSV：写入、按日期覆盖、目录拆分、队列收尾装载。

ETF 从「逐只直写 ClickHouse」改成「先落 CSV 再统一导入」后，最容易坏的几处：
表头列序与 INSERT 不一致、同一天重写产生重复行、收尾没触发装载。
"""

import os
import tempfile
from datetime import date
from unittest.mock import patch

from django.conf import settings
from django.test import SimpleTestCase

from stocks.tasks.etf_update import (
    DAILY_COLUMNS,
    EtfUpdateTask,
    write_etf_daily_csv,
)


def _row(code='510300', day=date(2026, 10, 20), close=2.0):
    # 10 列：code, date, open, close, high, low, volume, amount, amplitude, pct_change
    return (code, day, 1.0, close, 2.1, 0.9, 1000, 2000.0, 3.0, 1.5)


class WriteEtfCsvTests(SimpleTestCase):
    def test_writes_header_and_rows(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            written = write_etf_daily_csv([_row()])

            path = os.path.join(root, 'data', 'etf_daily_append', '510300.csv')
            self.assertEqual(written, 1)
            with open(path, encoding='utf-8') as f:
                lines = f.read().splitlines()
            self.assertEqual(lines[0], ','.join(DAILY_COLUMNS))
            self.assertEqual(len(lines), 2)
            self.assertIn('2026-10-20', lines[1])

    def test_same_date_is_overwritten(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            write_etf_daily_csv([_row(close=2.0)])
            write_etf_daily_csv([_row(close=3.0)])

            path = os.path.join(root, 'data', 'etf_daily_append', '510300.csv')
            with open(path, encoding='utf-8') as f:
                lines = f.read().splitlines()
            self.assertEqual(len(lines), 2)          # 表头 + 一行，不重复
            self.assertIn('3.0', lines[1])           # 以最后一次为准

    def test_multiple_codes_go_to_separate_files(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            write_etf_daily_csv([_row('510300'), _row('159915')])

            append_dir = os.path.join(root, 'data', 'etf_daily_append')
            self.assertEqual(sorted(os.listdir(append_dir)), ['159915.csv', '510300.csv'])

    def test_rows_are_sorted_by_date(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root):
            write_etf_daily_csv([
                _row(day=date(2026, 10, 21)),
                _row(day=date(2026, 10, 20)),
            ])
            path = os.path.join(root, 'data', 'etf_daily_append', '510300.csv')
            with open(path, encoding='utf-8') as f:
                dates = [line.split(',')[1] for line in f.read().splitlines()[1:]]
            self.assertEqual(dates, ['2026-10-20', '2026-10-21'])


class ExportCommandTests(SimpleTestCase):
    """历史导出：把库里已有的 ETF 日线写回 CSV，供切换后的完整目录使用。"""

    class Conn:
        def __init__(self):
            self.rows = {
                '510300': [('510300', date(2026, 10, 20), 1, 2, 3, 4, 5, 6, 7, 8)],
                '159915': [('159915', date(2026, 10, 20), 1, 2, 3, 4, 5, 6, 7, 8)],
            }

        def execute(self, sql, params=None):
            if 'DISTINCT code' in sql:
                return [(code,) for code in self.rows]
            code = (params or {}).get('code')
            return self.rows.get(code, [])

    def _run(self, root, **options):
        from io import StringIO
        from django.core.management import call_command

        out = StringIO()
        with patch('stocks.management.commands.export_etf_daily_csv.get_conn',
                   return_value=self.Conn()), \
             patch('stocks.management.commands.export_etf_daily_csv.put_conn'), \
             patch.object(settings, 'BASE_DIR', root):
            call_command('export_etf_daily_csv', stdout=out, **options)
        return out.getvalue()

    def test_dry_run_does_not_write_files(self):
        with tempfile.TemporaryDirectory() as root:
            output = self._run(root, dry_run=True)
            self.assertIn('2 只 ETF', output)
            self.assertFalse(os.path.isdir(os.path.join(root, 'data', 'etf_daily')))

    def test_exports_one_file_per_code(self):
        with tempfile.TemporaryDirectory() as root:
            self._run(root)
            target = os.path.join(root, 'data', 'etf_daily')
            self.assertEqual(sorted(os.listdir(target)), ['159915.csv', '510300.csv'])
            with open(os.path.join(target, '510300.csv'), encoding='utf-8') as f:
                lines = f.read().splitlines()
            self.assertEqual(lines[0], ','.join(DAILY_COLUMNS))
            self.assertEqual(len(lines), 2)

    def test_refuses_when_pending_files_exist(self):
        from django.core.management.base import CommandError

        with tempfile.TemporaryDirectory() as root:
            append_dir = os.path.join(root, 'data', 'etf_daily_append')
            os.makedirs(append_dir)
            open(os.path.join(append_dir, '510300.csv'), 'w').close()
            with self.assertRaises(CommandError):
                self._run(root)


class EtfLoadTriggerTests(SimpleTestCase):
    """命令行路径的同步装载：结果要如实回传，失败不能被「完成」掩盖。"""

    def test_sync_failure_is_reported(self):
        from stocks.tasks.etf_update import _trigger_etf_load

        stats = {}
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch('views.restore_backup.run_load_pipeline_sync',
                   return_value={'status': 'failed', 'error': '导入失败: 连接被拒绝'}):
            _trigger_etf_load(stats, sync=True)

        self.assertEqual(stats['load_status'], 'failed')
        self.assertIn('装载失败', stats['load_message'])

    def test_busy_load_is_reported(self):
        from stocks.tasks.etf_update import _trigger_etf_load
        from views.restore_backup import PipelineBusy

        stats = {}
        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch('views.restore_backup.run_load_pipeline_sync',
                   side_effect=PipelineBusy('busy')):
            _trigger_etf_load(stats, sync=True)

        self.assertEqual(stats['load_status'], 'busy')
        self.assertIn('已有装载任务', stats['load_message'])


class EtfFinalizeTests(SimpleTestCase):
    def test_finalize_triggers_load(self):
        calls = {}

        def fake_load(response_data, main_path, append_path, table_name, **kwargs):
            calls['args'] = (main_path, append_path, table_name)
            response_data['load_message'] = '已自动启动装载（etf_daily）'
            return response_data

        with tempfile.TemporaryDirectory() as root, \
             patch.object(settings, 'BASE_DIR', root), \
             patch('views.restore_backup.trigger_load_after_download', side_effect=fake_load):
            message = EtfUpdateTask.finalize()
            # 收尾时两个目录都要存在，否则装载链路会因路径校验失败
            dirs_exist = (
                os.path.isdir(os.path.join(root, 'data', 'etf_daily')),
                os.path.isdir(os.path.join(root, 'data', 'etf_daily_append')),
            )

        self.assertIn('已自动启动装载', message)
        self.assertEqual(calls['args'], ('data/etf_daily', 'data/etf_daily_append', 'etf_daily'))
        self.assertTrue(all(dirs_exist))
