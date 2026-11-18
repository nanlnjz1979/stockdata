"""backup_exports 工作目录自动清理的回归测试。

覆盖：终态+超保留期才删、活跃/待恢复/未知状态一律保留、孤儿目录按 mtime
兜底、dry-run 不删、单目录失败不中断、以及与两张任务表的真实集成。
"""

import os
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase

from stocks.models import DataArchiveJob, LoadJob


# USE_TZ=False，ORM 不接受 aware datetime；清理模块内部会统一补 UTC 再比较。
NOW = datetime(2026, 11, 18, 12, 0)


def _job(status, *, ended_days=None, updated_days=None, created_days=30):
    return SimpleNamespace(
        status=status,
        ended_at=NOW - timedelta(days=ended_days) if ended_days is not None else None,
        updated_at=NOW - timedelta(days=updated_days) if updated_days is not None else None,
        created_at=NOW - timedelta(days=created_days),
    )


class CleanupPlanTests(SimpleTestCase):
    """纯函数：给定时点/任务状态/目录，算出每个目录的处置决定。"""

    def setUp(self):
        self.tmp = tempdir = Path(self._tmpdir())
        self.addCleanup(lambda: self._rmtree(tempdir))
        self.root = tempdir / 'backup_exports'
        self.root.mkdir()

    def _tmpdir(self):
        import tempfile
        return tempfile.mkdtemp(prefix='cleanup-plan-')

    def _rmtree(self, path):
        import shutil
        shutil.rmtree(path, ignore_errors=True)

    def _mkdir(self, name, mtime_days=None):
        path = self.root / name
        path.mkdir()
        (path / 'manifest.json').write_text('{}', encoding='utf-8')
        if mtime_days is not None:
            ts = (NOW - timedelta(days=mtime_days)).replace(tzinfo=timezone.utc).timestamp()
            os.utime(path, (ts, ts))
        return path

    def _plan(self, load_jobs=None, archive_jobs=None, **kwargs):
        from stocks.archive_workspace_cleanup import build_cleanup_plan

        names = {p.name for p in self.root.iterdir() if p.is_dir()}
        return build_cleanup_plan(
            root=self.root,
            now=NOW,
            dirs=sorted(names),
            load_jobs=load_jobs or {},
            archive_jobs=archive_jobs or {},
            **kwargs,
        )

    def test_completed_load_job_past_retention_is_deleted(self):
        self._mkdir('a' * 32)
        plan = self._plan(load_jobs={'a' * 32: _job('completed', ended_days=10)})

        self.assertEqual(plan[0]['action'], 'delete')
        self.assertEqual(plan[0]['reason'], 'completed_expired')

    def test_completed_load_job_within_retention_is_kept(self):
        self._mkdir('b' * 32)
        plan = self._plan(load_jobs={'b' * 32: _job('completed', ended_days=1)})

        self.assertEqual(plan[0]['action'], 'keep')
        self.assertEqual(plan[0]['reason'], 'recent')

    def test_failed_load_job_uses_longer_retention(self):
        self._mkdir('c' * 32)
        # 5 天：超过成功保留期(3)，但仍在失败保留期(14)内
        plan = self._plan(load_jobs={'c' * 32: _job('failed', ended_days=5)})

        self.assertEqual(plan[0]['action'], 'keep')
        self.assertEqual(plan[0]['reason'], 'recent')

    def test_failed_load_job_past_failure_retention_is_deleted(self):
        self._mkdir('d' * 32)
        plan = self._plan(load_jobs={'d' * 32: _job('failed', ended_days=20)})

        self.assertEqual(plan[0]['action'], 'delete')
        self.assertEqual(plan[0]['reason'], 'failed_expired')

    def test_active_load_jobs_are_never_deleted(self):
        self._mkdir('e' * 32)
        self._mkdir('f' * 32)
        plan = self._plan(load_jobs={
            'e' * 32: _job('running', ended_days=99),
            'f' * 32: _job('queued', ended_days=99),
        })
        by_id = {item['job_id']: item for item in plan}

        self.assertEqual(by_id['e' * 32]['action'], 'keep')
        self.assertEqual(by_id['e' * 32]['reason'], 'active')
        self.assertEqual(by_id['f' * 32]['reason'], 'active')

    def test_needs_recovery_archive_job_is_kept_even_when_old(self):
        self._mkdir('1' * 32)
        plan = self._plan(archive_jobs={'1' * 32: _job('needs_recovery', ended_days=99)})

        self.assertEqual(plan[0]['action'], 'keep')
        self.assertEqual(plan[0]['reason'], 'needs_recovery')

    def test_unknown_archive_status_is_kept_conservatively(self):
        self._mkdir('2' * 32)
        plan = self._plan(archive_jobs={'2' * 32: _job('validating', ended_days=99)})

        self.assertEqual(plan[0]['action'], 'keep')
        self.assertEqual(plan[0]['reason'], 'active')

    def test_completed_archive_job_past_retention_is_deleted(self):
        self._mkdir('3' * 32)
        plan = self._plan(archive_jobs={'3' * 32: _job('completed', ended_days=10)})

        self.assertEqual(plan[0]['action'], 'delete')
        self.assertEqual(plan[0]['reason'], 'completed_expired')

    def test_orphan_directory_past_grace_is_deleted_by_mtime(self):
        self._mkdir('4' * 32, mtime_days=10)
        plan = self._plan()

        self.assertEqual(plan[0]['action'], 'delete')
        self.assertEqual(plan[0]['reason'], 'orphan_expired')

    def test_recent_orphan_directory_is_kept(self):
        self._mkdir('5' * 32, mtime_days=0)
        plan = self._plan()

        self.assertEqual(plan[0]['action'], 'keep')
        self.assertEqual(plan[0]['reason'], 'orphan_recent')

    def test_terminal_time_falls_back_to_updated_then_created(self):
        self._mkdir('6' * 32)
        plan = self._plan(load_jobs={'6' * 32: _job('completed', updated_days=9)})
        self.assertEqual({x['job_id']: x for x in plan}['6' * 32]['action'], 'delete')

        self._mkdir('7' * 32)
        plan = self._plan(load_jobs={'7' * 32: _job('completed', created_days=9)})
        self.assertEqual({x['job_id']: x for x in plan}['7' * 32]['action'], 'delete')

    def test_retention_days_are_configurable(self):
        self._mkdir('8' * 32)
        plan = self._plan(
            load_jobs={'8' * 32: _job('completed', ended_days=5)},
            success_retention_days=10,
        )
        self.assertEqual(plan[0]['action'], 'keep')

    def test_load_job_wins_over_archive_job_for_same_id(self):
        self._mkdir('9' * 32)
        plan = self._plan(
            load_jobs={'9' * 32: _job('running', ended_days=99)},
            archive_jobs={'9' * 32: _job('completed', ended_days=10)},
        )
        self.assertEqual(plan[0]['reason'], 'active')


class ApplyCleanupPlanTests(SimpleTestCase):
    def setUp(self):
        import shutil
        import tempfile

        self.root = Path(tempfile.mkdtemp(prefix='cleanup-apply-'))
        self.addCleanup(shutil.rmtree, self.root, True)

    def _dir(self, name, size=100):
        path = self.root / name
        path.mkdir()
        (path / 'payload.bin').write_bytes(b'x' * size)
        return path

    def test_dry_run_reports_without_removing(self):
        path = self._dir('a' * 32)
        plan = [{'job_id': 'a' * 32, 'path': path, 'action': 'delete',
                 'reason': 'completed_expired', 'age_days': 10, 'retention_days': 3}]
        from stocks.archive_workspace_cleanup import apply_cleanup_plan

        stats = apply_cleanup_plan(plan, dry_run=True)

        self.assertTrue(path.is_dir())
        self.assertEqual(stats['would_remove'], 1)
        self.assertEqual(stats['removed'], 0)

    def test_apply_removes_directory_and_reports_freed_bytes(self):
        path = self._dir('b' * 32, size=4096)
        plan = [{'job_id': 'b' * 32, 'path': path, 'action': 'delete',
                 'reason': 'failed_expired', 'age_days': 20, 'retention_days': 14}]
        from stocks.archive_workspace_cleanup import apply_cleanup_plan

        stats = apply_cleanup_plan(plan, dry_run=False)

        self.assertFalse(path.exists())
        self.assertEqual(stats['removed'], 1)
        self.assertGreaterEqual(stats['freed_bytes'], 4096)

    def test_single_failure_does_not_abort_the_batch(self):
        good = self._dir('c' * 32)
        bad = self._dir('d' * 32)
        plan = [
            {'job_id': 'c' * 32, 'path': good, 'action': 'delete',
             'reason': 'completed_expired', 'age_days': 10, 'retention_days': 3},
            {'job_id': 'd' * 32, 'path': bad, 'action': 'delete',
             'reason': 'completed_expired', 'age_days': 10, 'retention_days': 3},
        ]
        from stocks.archive_workspace_cleanup import apply_cleanup_plan

        real_rmtree = shutil.rmtree

        def rmtree_only_bad(path, *a, **kw):
            if Path(path) == bad:
                raise OSError('denied')
            return real_rmtree(path, *a, **kw)

        with patch('stocks.archive_workspace_cleanup.shutil.rmtree', side_effect=rmtree_only_bad):
            stats = apply_cleanup_plan(plan, dry_run=False)

        self.assertEqual(stats['errors'], 1)
        self.assertEqual(stats['removed'], 1)
        self.assertFalse(good.is_dir())
        self.assertTrue(bad.is_dir())

    def test_keep_decisions_are_counted_not_removed(self):
        path = self._dir('e' * 32)
        plan = [{'job_id': 'e' * 32, 'path': path, 'action': 'keep',
                 'reason': 'active', 'age_days': 99, 'retention_days': None}]
        from stocks.archive_workspace_cleanup import apply_cleanup_plan

        stats = apply_cleanup_plan(plan, dry_run=False)

        self.assertEqual(stats['removed'], 0)
        self.assertEqual(stats['kept'], 1)
        self.assertTrue(path.is_dir())


class CleanupIntegrationTests(TestCase):
    def setUp(self):
        import shutil
        import tempfile

        self.root = Path(tempfile.mkdtemp(prefix='cleanup-integration-'))
        self.addCleanup(shutil.rmtree, self.root, True)

    def test_cleanup_workspaces_reads_both_job_tables_and_deletes_only_expired(self):
        from stocks.archive_workspace_cleanup import cleanup_workspaces

        for name in ('a' * 32, 'b' * 32, 'c' * 32):
            path = self.root / name
            path.mkdir()
            (path / 'manifest.json').write_text('{}', encoding='utf-8')
        LoadJob.objects.create(job_id='a' * 32, dataset_id='stock_daily',
                               table_name='stock_daily_all', status=LoadJob.STATUS_COMPLETED,
                               ended_at=NOW - timedelta(days=10))
        LoadJob.objects.create(job_id='b' * 32, dataset_id='stock_daily',
                               table_name='stock_daily_all', status=LoadJob.STATUS_RUNNING,
                               ended_at=None)
        DataArchiveJob.objects.create(job_id='c' * 32, status=DataArchiveJob.STATUS_COMPLETED,
                                      ended_at=NOW - timedelta(days=10))

        stats = cleanup_workspaces(root=self.root, now=NOW, dry_run=False)

        self.assertEqual(stats['removed'], 2)
        self.assertFalse((self.root / ('a' * 32)).exists())
        self.assertTrue((self.root / ('b' * 32)).is_dir())
        self.assertFalse((self.root / ('c' * 32)).exists())

    def test_dry_run_never_touches_the_filesystem(self):
        from stocks.archive_workspace_cleanup import cleanup_workspaces

        name = 'f' * 32
        path = self.root / name
        path.mkdir()
        LoadJob.objects.create(job_id=name, dataset_id='stock_daily',
                               table_name='stock_daily_all', status=LoadJob.STATUS_COMPLETED,
                               ended_at=NOW - timedelta(days=30))

        stats = cleanup_workspaces(root=self.root, now=NOW, dry_run=True)

        self.assertTrue(path.is_dir())
        self.assertEqual(stats['would_remove'], 1)


class CleanupViewTests(TestCase):
    def test_get_previews_without_deleting(self):
        name = 'a' * 32
        with patch('stocks.archive_workspace_cleanup.cleanup_workspaces') as clean:
            clean.return_value = {'scanned': 5, 'would_remove': 2, 'removed': 0}
            response = self.client.get('/api/data-archives/workspaces/cleanup')

        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertTrue(body['success'])
        self.assertTrue(body['dry_run'])
        clean.assert_called_once_with(dry_run=True)

    def test_post_runs_real_cleanup(self):
        with patch('stocks.archive_workspace_cleanup.cleanup_workspaces') as clean:
            clean.return_value = {'scanned': 5, 'removed': 2, 'errors': 0}
            response = self.client.post('/api/data-archives/workspaces/cleanup')

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json()['success'])
        clean.assert_called_once_with(dry_run=False)

    def test_post_reports_failure_when_any_directory_fails(self):
        with patch('stocks.archive_workspace_cleanup.cleanup_workspaces') as clean:
            clean.return_value = {'scanned': 5, 'removed': 1, 'errors': 1}
            response = self.client.post('/api/data-archives/workspaces/cleanup')

        self.assertFalse(response.json()['success'])


class CleanupScheduleTests(SimpleTestCase):
    def test_prune_job_is_registered(self):
        from stocks.tasks.scheduler import BUILTIN_SCHEDULES

        names = [name for name, _, _ in BUILTIN_SCHEDULES]
        self.assertIn('ARCHIVE_WORKSPACE_PRUNE', names)
